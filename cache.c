#include "cachelab.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <sched.h>

static pthread_mutex_t output_lock = PTHREAD_MUTEX_INITIALIZER;

/* ---------- Provided thread-safe event output ---------- */

void output_event(event_context_t *ev, const char *fmt, ...) {
    (void)ev;
    pthread_mutex_lock(&output_lock);
    va_list ap;
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    putchar('\n');
    fflush(stdout);
    pthread_mutex_unlock(&output_lock);
}

/* ---------- Provided eviction and insertion helpers (caller holds cache lock) ---------- */

cache_entry_t *evict_fifo_select(cache_t *cache) {
    return cache->policy_head;
}

cache_entry_t *evict_clock_select(cache_t *cache) {
    if (!cache->clock_hand)
        return NULL;

    for (;;) {
        cache_entry_t *candidate = cache->clock_hand;
        cache_entry_t *succ = policy_successor(cache, candidate);

        if (candidate->reference_bit == 1) {
            candidate->reference_bit = 0;
            cache->clock_hand = succ;
            continue;
        }

        cache->clock_hand = succ;
        return candidate;
    }
}

static void evict_one(cache_t *cache, cache_entry_t *victim, event_context_t *ev) {
    output_event(ev, "EVICT req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, victim->key,
                 pool_offset(&cache->pool, victim->payload),
                 victim->requested_size);

    index_remove(cache, victim);
    policy_remove(cache, victim);
    cache->occupancy -= victim->requested_size;
    cache->evictions++;
    pool_free(&cache->pool, victim->payload, ev);
}

/* Allocate space in pool (evicting victims as needed) and insert entry.
 * Caller must hold the cache lock and ensure size <= pool.size - HEADER_SIZE. */
static int allocate_and_insert(cache_t *cache, request_t *req, size_t size,
                               event_context_t *ev) {
    void *payload = pool_try_alloc(&cache->pool, size);
    while (!payload) {
        cache_entry_t *victim = (cache->eviction_policy == EVICT_FIFO)
                                    ? evict_fifo_select(cache)
                                    : evict_clock_select(cache);
        if (!victim)
            break;
        evict_one(cache, victim, ev);
        payload = pool_try_alloc(&cache->pool, size);
    }

    if (!payload)
        return -1;

    cache_entry_t *entry = &req->entry_storage;
    memcpy(entry->key, req->key, KEY_MAX);
    entry->key[KEY_MAX] = '\0';
    entry->requested_size = size;
    entry->payload = payload;
    entry->reference_bit = 1;
    entry->active = 0;

    index_insert(cache, entry);
    policy_append(cache, entry);
    cache->occupancy += size;

    output_event(ev, "ALLOC req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, req->key,
                 pool_offset(&cache->pool, payload), size);
    return 0;
}

/* ---------- Student work: synchronization and in-flight state ----------
 *
 * Design summary
 *
 * One mutex (sync->lock) protects everything shared: the pool, hash index,
 * policy list, statistics, reference bits, the in-flight table, the
 * active-fetch counter and the shutdown flag. Cache operations are short
 * in-memory transitions, so a single lock keeps the invariants simple and
 * rules out lock-ordering deadlocks. The only slow operation,
 * backing_fetch(), always runs with that lock released.
 *
 * Throttle (at most K fetches): a counter plus a condition variable
 * (throttle_cv) under the same mutex, rather than a semaphore, so the
 * "slot available" predicate and the shutdown flag are checked together
 * atomically and shutdown can wake throttled threads with a broadcast.
 * Releasing one slot frees room for exactly one waiter, and every throttle
 * waiter has the same predicate, so a slot release uses signal; shutdown
 * uses broadcast because every waiter must leave.
 *
 * In-flight records (single-flight per key): the fetcher registers a
 * record for its key *before* it can release the lock (including before
 * waiting for a throttle slot), so a later GET or PUT for that key always
 * finds it and waits instead of starting a second fetch. Each record has
 * its own condition variable so completing one key wakes only that key's
 * waiters; completion broadcasts because all of them must observe the
 * outcome. Only ACTIVE records are linked in the table: the fetcher unlinks
 * its record when the fetch ends, so later requests can start a fresh
 * fetch (e.g. retry after a failure) while old waiters still read the old
 * record's saved outcome.
 *
 * Record lifetime: records are reference counted. The fetcher holds one
 * reference, and every GET/PUT that waits on a record takes another before
 * sleeping. Whoever drops the last reference destroys the condition
 * variable and frees the record. Since the record is already unlinked by
 * then, nobody can find it again.
 *
 * Shutdown: sets the flag under the lock and broadcasts throttle_cv and
 * every active record's done_cv. All waits loop on "predicate && !shutdown",
 * and every path checks shutdown after reacquiring the lock, so no thread
 * starts a fetch or mutates the cache after observing it; each emits ABORT
 * instead. A fetcher still inside backing_fetch() returns its slot and
 * releases its record on the way out.
 */

typedef enum {
    FETCH_ACTIVE,
    FETCH_SUCCESS,
    FETCH_FAILED,
    FETCH_REJECTED,
    FETCH_ABORTED
} fetch_state_t;

typedef struct inflight {
    char key[KEY_BUF];
    fetch_state_t state;
    int refs;
    pthread_cond_t done_cv;
    struct inflight *next;
} inflight_t;

struct cache_sync {
    pthread_mutex_t lock;
    pthread_cond_t throttle_cv;
    inflight_t *inflight;           /* ACTIVE records only */
    size_t active_fetches;
    int shutdown;
};

/* All helpers below require sync->lock to be held. */

static inflight_t *inflight_find(cache_sync_t *s, const char *key) {
    for (inflight_t *r = s->inflight; r; r = r->next) {
        if (strcmp(r->key, key) == 0)
            return r;
    }
    return NULL;
}

static void inflight_unlink(cache_sync_t *s, inflight_t *rec) {
    for (inflight_t **pp = &s->inflight; *pp; pp = &(*pp)->next) {
        if (*pp == rec) {
            *pp = rec->next;
            rec->next = NULL;
            return;
        }
    }
}

static void inflight_release(inflight_t *rec) {
    if (--rec->refs == 0) {
        pthread_cond_destroy(&rec->done_cv);
        free(rec);
    }
}

/* Unlink, record the terminal outcome, and wake every waiter. */
static void inflight_finish(cache_sync_t *s, inflight_t *rec, fetch_state_t st) {
    inflight_unlink(s, rec);
    rec->state = st;
    pthread_cond_broadcast(&rec->done_cv);
}

/* Wait (holding a reference) until rec is no longer active or shutdown. */
static void inflight_wait(cache_sync_t *s, inflight_t *rec) {
    while (rec->state == FETCH_ACTIVE && !s->shutdown)
        pthread_cond_wait(&rec->done_cv, &s->lock);
}

/* ---------- Student work: cache lifecycle ---------- */

int cache_init(cache_t *cache, size_t pool_size, size_t max_fetches,
               alloc_policy_t alloc_pol, eviction_policy_t evict_pol) {
    memset(cache, 0, sizeof(*cache));

    if (pool_init(&cache->pool, pool_size, alloc_pol) != 0)
        return -1;

    cache->hash_buckets = calloc(BUCKET_COUNT, sizeof(cache_entry_t *));
    if (!cache->hash_buckets)
        goto fail_pool;
    cache->bucket_count = BUCKET_COUNT;
    cache->allocation_policy = alloc_pol;
    cache->eviction_policy = evict_pol;
    cache->max_fetches = max_fetches > 0 ? max_fetches : 1;

    cache_sync_t *s = calloc(1, sizeof(*s));
    if (!s)
        goto fail_buckets;
    if (pthread_mutex_init(&s->lock, NULL) != 0)
        goto fail_sync;
    if (pthread_cond_init(&s->throttle_cv, NULL) != 0)
        goto fail_mutex;
    cache->sync = s;
    return 0;

fail_mutex:
    pthread_mutex_destroy(&s->lock);
fail_sync:
    free(s);
fail_buckets:
    free(cache->hash_buckets);
    cache->hash_buckets = NULL;
fail_pool:
    pool_destroy(&cache->pool);
    return -1;
}

void cache_shutdown(cache_t *cache, event_context_t *ev) {
    cache_sync_t *s = cache->sync;
    pthread_mutex_lock(&s->lock);
    s->shutdown = 1;
    output_event(ev, "SHUTDOWN req=%zu client=%d", ev->req_seq, ev->client_id);
    pthread_cond_broadcast(&s->throttle_cv);
    for (inflight_t *r = s->inflight; r; r = r->next)
        pthread_cond_broadcast(&r->done_cv);
    pthread_mutex_unlock(&s->lock);
}

void cache_destroy(cache_t *cache) {
    cache_sync_t *s = cache->sync;
    if (s) {
        /* Workers are joined before this runs, so nothing references these. */
        inflight_t *r = s->inflight;
        while (r) {
            inflight_t *next = r->next;
            pthread_cond_destroy(&r->done_cv);
            free(r);
            r = next;
        }
        pthread_cond_destroy(&s->throttle_cv);
        pthread_mutex_destroy(&s->lock);
        free(s);
        cache->sync = NULL;
    }
    pool_destroy(&cache->pool);
    free(cache->hash_buckets);
    cache->hash_buckets = NULL;
}

/* ---------- Student work: GET request handler ---------- */

void handle_get(cache_t *cache, request_t *req, event_context_t *ev) {
    cache_sync_t *s = cache->sync;
    pthread_mutex_lock(&s->lock);

    if (s->shutdown) {
        output_event(ev, "ABORT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&s->lock);
        return;
    }

    /* 1. Fast path: cached. */
    cache_entry_t *e = index_find(cache, req->key);
    if (e) {
        e->reference_bit = 1;
        cache->hits++;
        output_event(ev, "HIT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&s->lock);
        /* glibc mutexes are not fair: a thread doing back-to-back hits can
         * re-lock before a blocked thread wakes. Yielding here lets threads
         * waiting for the lock (e.g. a miss about to start its fetch) run. */
        sched_yield();
        return;
    }

    /* 2. Coalesced path: someone is already fetching this key. */
    inflight_t *rec = inflight_find(s, req->key);
    if (rec) {
        output_event(ev, "COALESCED_WAIT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        rec->refs++;
        inflight_wait(s, rec);

        if (s->shutdown) {
            output_event(ev, "ABORT req=%zu client=%d key=%s",
                         ev->req_seq, ev->client_id, req->key);
        } else if (rec->state == FETCH_SUCCESS) {
            cache->coalesced_hits++;
            e = index_find(cache, req->key);    /* may have been evicted */
            if (e)
                e->reference_bit = 1;
            output_event(ev, "COALESCED_HIT req=%zu client=%d key=%s",
                         ev->req_seq, ev->client_id, req->key);
        } else {
            output_event(ev, "COALESCED_FAIL req=%zu client=%d key=%s",
                         ev->req_seq, ev->client_id, req->key);
        }
        inflight_release(rec);
        pthread_mutex_unlock(&s->lock);
        return;
    }

    /* 3. Fetcher path: register in flight before the lock is ever released. */
    cache->misses++;
    output_event(ev, "MISS req=%zu client=%d key=%s",
                 ev->req_seq, ev->client_id, req->key);

    rec = calloc(1, sizeof(*rec));
    if (!rec || pthread_cond_init(&rec->done_cv, NULL) != 0) {
        /* Could not publish a usable record: give up without fetching. */
        free(rec);
        output_event(ev, "ABORT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&s->lock);
        return;
    }
    memcpy(rec->key, req->key, KEY_BUF);
    rec->state = FETCH_ACTIVE;
    rec->refs = 1;
    rec->next = s->inflight;
    s->inflight = rec;

    /* Wait for a fetch slot. cond_wait drops the lock, so fetchers that
     * hold slots can come back in and release them (no hold-and-wait). */
    while (s->active_fetches >= cache->max_fetches && !s->shutdown)
        pthread_cond_wait(&s->throttle_cv, &s->lock);

    if (s->shutdown) {
        inflight_finish(s, rec, FETCH_ABORTED);
        output_event(ev, "ABORT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        inflight_release(rec);
        pthread_mutex_unlock(&s->lock);
        return;
    }

    s->active_fetches++;
    cache->fetches++;
    if (s->active_fetches > cache->peak_fetches)
        cache->peak_fetches = s->active_fetches;
    output_event(ev, "FETCH_START req=%zu client=%d key=%s active=%zu/%zu",
                 ev->req_seq, ev->client_id, req->key,
                 s->active_fetches, cache->max_fetches);
    pthread_mutex_unlock(&s->lock);

    size_t fetched_size = 0;
    int rc = backing_fetch(req->key, &fetched_size);   /* lock NOT held */

    pthread_mutex_lock(&s->lock);
    s->active_fetches--;
    pthread_cond_signal(&s->throttle_cv);

    fetch_state_t outcome;
    if (s->shutdown) {
        outcome = FETCH_ABORTED;
        output_event(ev, "ABORT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
    } else if (rc != 0) {
        cache->fetch_fails++;
        outcome = FETCH_FAILED;
        output_event(ev, "FETCH_FAIL req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
    } else {
        output_event(ev, "FETCH_DONE req=%zu client=%d key=%s size=%zu",
                     ev->req_seq, ev->client_id, req->key, fetched_size);
        if (fetched_size == 0 || fetched_size > cache->pool.size - HEADER_SIZE) {
            cache->rejects++;
            outcome = FETCH_REJECTED;
            output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu",
                         ev->req_seq, ev->client_id, req->key, fetched_size);
        } else if (allocate_and_insert(cache, req, fetched_size, ev) == 0) {
            outcome = FETCH_SUCCESS;
        } else {
            outcome = FETCH_FAILED;     /* unreachable for a size that fits */
        }
    }

    inflight_finish(s, rec, outcome);
    inflight_release(rec);
    pthread_mutex_unlock(&s->lock);
}

/* ---------- Student work: PUT request handler ---------- */

void handle_put(cache_t *cache, request_t *req, event_context_t *ev) {
    cache_sync_t *s = cache->sync;
    pthread_mutex_lock(&s->lock);

    /* Wait out any active fetch for this key. Recheck after each wait:
     * a new fetch for the same key may have started meanwhile. */
    for (;;) {
        if (s->shutdown) {
            output_event(ev, "ABORT req=%zu client=%d key=%s",
                         ev->req_seq, ev->client_id, req->key);
            pthread_mutex_unlock(&s->lock);
            return;
        }
        inflight_t *rec = inflight_find(s, req->key);
        if (!rec)
            break;
        rec->refs++;
        inflight_wait(s, rec);
        inflight_release(rec);          /* never touch rec after this */
    }

    output_event(ev, "PUT req=%zu client=%d key=%s size=%zu",
                 ev->req_seq, ev->client_id, req->key, req->size);

    if (req->size > cache->pool.size - HEADER_SIZE) {
        cache->rejects++;
        output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu",
                     ev->req_seq, ev->client_id, req->key, req->size);
        pthread_mutex_unlock(&s->lock);
        return;
    }

    cache_entry_t *old = index_find(cache, req->key);
    if (old) {
        output_event(ev, "UPDATE req=%zu client=%d key=%s old_size=%zu new_size=%zu",
                     ev->req_seq, ev->client_id, req->key,
                     old->requested_size, req->size);
        index_remove(cache, old);
        policy_remove(cache, old);
        cache->occupancy -= old->requested_size;
        pool_free(&cache->pool, old->payload, ev);
    }

    allocate_and_insert(cache, req, req->size, ev);
    pthread_mutex_unlock(&s->lock);
}
