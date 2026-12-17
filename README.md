# Concurrent Fetch-On-Miss Cache

A multithreaded cache service in C. On a `GET` miss, the cache fetches the object from a slow simulated backing store, makes room in a fixed memory pool (evicting with FIFO or clock if needed), and inserts it. Up to 16 client threads share the cache. The concurrency design does four things:

- **Hits stay fast:** no lock is held during slow I/O.
- **Duplicate misses coalesce:** when several clients miss on the same key at once, only one fetch runs.
- **Fetches are throttled:** at most K threads are inside the backing store at a time.
- **Shutdown is clean:** every waiting thread wakes and exits, with no hangs and no leaks.

Built for CSC 139 (Operating Systems) at Sacramento State, Fall 2026.

## What I built vs. what was provided

**Provided by the course:** the memory pool allocator (`pool.c`), the hash index and policy list (`index.c`), the instrumented backing store (`backing.c`), the trace parser, the CLI and worker dispatch (`trace.c`, `main.c`), the header, the `Makefile`, the test oracle (`tests/check_p3.py`), and the traces. In `cache.c`, the event output, FIFO/clock victim selection, `evict_one`, and `allocate_and_insert` were also provided.

**Written by me (all in `cache.c`):** the entire synchronization design:
- `struct cache_sync`
- reference-counted in-flight records
- `cache_init`, `cache_shutdown`, `cache_destroy`
- `handle_get` (hit, coalesced-wait, and fetcher paths)
- `handle_put`

The design rationale is written out as a comment block at the top of that section of `cache.c`.

## Build and run

Requires Linux with `gcc`, `make`, and `python3`. Valgrind is needed for the Helgrind and Memcheck targets.

```sh
make
./cachelab <pool_size> <trace_file> <num_clients> -a first|best -e fifo|clock [-f max_fetches] [--jitter] [--barrier-start] [--sync-fetches N]
./cachelab 1024 test_tr/stampede.trace 4 -f 2 -a first -e clock --barrier-start
```

## Sample output

**Stampede:** four clients ask for `A` at the same moment. Only one of them fetches it, and the other three wait on that fetch and share its result (`fetches=2` covers `A` once and `B` once):

```
MISS req=0 client=1 key=A
FETCH_START req=0 client=1 key=A active=1/2
COALESCED_WAIT req=2 client=2 key=A
COALESCED_WAIT req=3 client=3 key=A
COALESCED_WAIT req=1 client=0 key=A
FETCH_DONE req=0 client=1 key=A size=200
ALLOC req=0 client=1 key=A addr=24 size=200
COALESCED_HIT req=3 client=3 key=A
...
STATS hits=1 coalesced_hits=3 misses=2 fetches=2 fetch_fails=0 peak_fetches=1/2 evictions=0 rejects=0 final_occupancy=300/1024
```

**Failure and oversized fetches:** threads waiting on a failed fetch or a rejected (too-large) fetch wake up and report failure instead of hanging:

```
FETCH_FAIL req=0 client=3 key=broken_key
COALESCED_FAIL req=2 client=1 key=broken_key
FETCH_DONE req=3 client=2 key=huge_key size=2000
REJECT req=3 client=2 key=huge_key size=2000
COALESCED_FAIL req=4 client=1 key=huge_key
```

**Shutdown with work in flight:** shutdown arrives while `S3` is mid-fetch, one client is a coalesced waiter on `S1`, and `S2` is waiting for a throttle slot (K=2 is full). Every one of them wakes and aborts:

```
FETCH_START req=0 client=3 key=S1 active=1/2
COALESCED_WAIT req=1 client=1 key=S1
FETCH_START req=3 client=2 key=S3 active=2/2
MISS req=2 client=0 key=S2                    <- waiting for a slot
FETCH_DONE req=0 client=3 key=S1 size=150
ALLOC req=0 client=3 key=S1 addr=24 size=150
SHUTDOWN req=4 client=3
ABORT req=1 client=1 key=S1
ABORT req=2 client=0 key=S2
ABORT req=3 client=2 key=S3
```

## Design

- **One mutex for all shared state:** the pool, index, policy list, stats, in-flight table, fetch counter, and shutdown flag. Cache operations are short in-memory changes, so a single lock keeps the invariants simple and rules out lock-ordering deadlocks. The only slow operation, `backing_fetch()`, always runs with the lock released.
- **Splitting the transaction.** A missing thread registers an in-flight record for its key *before* it first releases the lock, and that includes before it waits for a throttle slot. Any later `GET` or `PUT` for that key finds the record and waits instead of starting a second fetch. After the fetch, the fetcher re-locks and checks shutdown again before touching the cache.
- **Throttle with a condition variable, not a semaphore.** A counter plus `throttle_cv` under the same mutex means the "slot free" check and the shutdown check happen together atomically, and shutdown can wake every throttled thread with one broadcast. Waiting with `pthread_cond_wait` releases the lock, so threads holding a slot can always come back in and give it up (no hold-and-wait). Releasing a slot uses `signal`, because one slot frees exactly one waiter. Shutdown uses `broadcast`.
- **Per-key condition variables.** Each in-flight record has its own `done_cv`, so finishing key A doesn't wake threads waiting on key B. Completion broadcasts, because every waiter on that key needs to see the outcome.
- **Reference-counted record lifetime.** A woken waiter still reads its record after the fetcher has moved on, so freeing the record right after the broadcast would be a use-after-free. The fetcher holds one reference, and each waiter takes another before sleeping. Whoever drops the last reference frees the record. Records are unlinked when the fetch finishes, so a later request can retry a failed key while old waiters still read the saved outcome.
- **Fairness fix on the hit path.** glibc mutexes aren't fair, so a thread doing back-to-back hits could keep re-locking before a blocked fetcher woke up. A `sched_yield()` after releasing the lock on a hit gives waiting threads a chance to run.

## Verification

All of the following pass:

- **`make test`:** the property-based oracle checks every event stream for:
  - no more than K concurrent fetches
  - no duplicate in-flight fetches for the same key
  - every request reaching a terminal event
  - STATS matching the replayed events
  - FIFO vs. clock victims, stampede coalescing, throttling with `--sync-fetches 2` (this proves the lock is released during I/O), hits completing while a slow fetch is in flight, failure wakeups, and shutdown
- **`make test-stress`:** 20 repeated runs of the stress trace with jitter, across 2, 4, and 8 clients and K = 1, 2, 4
- **`make test-helgrind`:** 0 data-race or lock-order errors
- **`make test-valgrind`:** no leaks and no memory errors, including the shutdown trace

```
$ make test-valgrind
...
==1770== All heap blocks were freed -- no leaks are possible
==1770== ERROR SUMMARY: 0 errors from 0 contexts (suppressed: 0 from 0)
```

The backing store also checks for violations at runtime: it exits with status 2 on any throttle or stampede violation. None occurred.
