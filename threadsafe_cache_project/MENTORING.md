# Mentoring breakdown: TTL + LRU cache and sliding-window rate limiter

## What we built

The cache stores key/value pairs with two rules: **TTL** removes data after a
fixed lifetime, while **LRU** removes the least recently used item when the
cache is full. A single lock protects its dictionary, recency order, and expiry
heap, so two threads cannot partially update those structures at the same time.

The rate limiter keeps a timestamp queue for each user. A request is accepted
only when fewer than `limit` accepted requests remain in the preceding
`window_seconds`. Denied requests are not added to the queue, so repeatedly
trying while blocked does not push the user's reset time further into the
future.

## Complexity

Let `n` be the number of cached entries, `k` the number of entries expiring
during a cleanup, and `r` the number of active requests for one user.

| Operation | Expected time | Why |
|---|---:|---|
| Cache `get` | O(1) average, plus O(k log n) cleanup | Hash lookup and LRU move are constant-time; expiry heap removes due entries. |
| Cache `set` | O(log n) plus possible O(n) compaction | Heap insertion costs log n; LRU eviction is O(1). Rare heap compaction rebuilds the heap. |
| Cache `delete` | O(1) average, plus cleanup | Hash-table removal; stale heap records are ignored by version. |
| Rate limiter `allow` | O(r) worst case for pruning | Each timestamp is appended once and removed once, so pruning is amortized O(1) per accepted request. |
| Rate limiter `remaining` | O(r) worst case for pruning | Same queue-pruning rule. |

Cache space is O(n) live entries plus a bounded number of heap records. The
heap is periodically compacted because updating one key many times can leave
obsolete expiry records behind. Rate-limiter space is O(u + q), where `u` is
the number of tracked users (bounded by `max_users`) and `q` is their active
timestamps (at most `limit` per user).

## Why monotonic time matters

Do not use wall-clock time (`time.time`) for TTLs or rate limits. NTP updates,
manual clock changes, and daylight-saving adjustments can move wall time
backwards or forwards. `time.monotonic()` is intended for elapsed-time
measurement. The implementation also clamps an injected clock to its greatest
observed value, making rollback behavior testable and defensive.

## Beginner-friendly memory-leak debugging

1. **Reproduce it:** run the same workload repeatedly and watch memory over
   time. A one-time startup increase is not automatically a leak.
2. **Measure Python allocations:** use `tracemalloc` snapshots before and
   after the workload. Compare snapshots by line number to find where retained
   allocations grow.
3. **Check object counts:** inspect cache length, user count, and queued
   timestamps. Ask whether these counts should be bounded by configuration.
4. **Look for references:** a Python object cannot be freed while something
   still references it. Common causes include global lists/dicts, callbacks,
   caches without limits, and tasks that never finish.
5. **Check this implementation:** repeated cache updates can leave stale heap
   entries, so `_compact_heap_if_needed` bounds that structure. Old user
   windows are pruned, and `max_users` caps user-state growth. Remember that
   evicting a user's state means that user's rate-limit history is reset.
6. **Fix one cause, then retest:** take another snapshot after the same
   workload. Confirm memory stabilizes rather than merely dropping once.

Useful commands:

```python
import tracemalloc

tracemalloc.start()
before = tracemalloc.take_snapshot()

# Run the workload you suspect is leaking here.

after = tracemalloc.take_snapshot()
for stat in after.compare_to(before, "lineno")[:10]:
    print(stat)
```

For production systems with multiple processes or servers, an in-process
limiter is not globally consistent. Use a shared atomic store such as Redis,
and decide explicitly how user-state eviction and distributed clock behavior
should work.
