"""Thread-safe TTL/LRU cache and per-user sliding-window rate limiter.

All timing uses an injected monotonic clock. The clock is clamped to its
largest observed value so even a faulty test clock cannot move time backwards.
"""
from __future__ import annotations

from collections import OrderedDict, deque
from dataclasses import dataclass
import heapq
import threading
import time
from typing import Callable, Deque, Generic, Hashable, Optional, TypeVar

K = TypeVar("K", bound=Hashable)
V = TypeVar("V")


class TTLRUCache(Generic[K, V]):
    """A bounded, thread-safe TTL + LRU cache.

    get/set/delete/clear are protected by one lock. Expiration is tracked in
    a min-heap; version numbers make old heap entries harmless after updates.
    """
    def __init__(
        self,
        maxsize: int,
        default_ttl: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if maxsize <= 0:
            raise ValueError("maxsize must be > 0")
        if default_ttl < 0:
            raise ValueError("default_ttl must be >= 0")
        self.maxsize = maxsize
        self.default_ttl = default_ttl
        self._clock = clock
        self._last_now = float("-inf")
        self._items: OrderedDict[K, tuple[V, float, int]] = OrderedDict()
        self._expiry_heap: list[tuple[float, int, K, int]] = []
        self._version = 0
        self._lock = threading.RLock()

    def _now(self) -> float:
        raw = self._clock()
        self._last_now = max(self._last_now, raw)
        return self._last_now

    def _purge_expired(self, now: float) -> None:
        while self._expiry_heap and self._expiry_heap[0][0] <= now:
            expiry, _, key, version = heapq.heappop(self._expiry_heap)
            current = self._items.get(key)
            if current is not None and current[2] == version and current[1] == expiry:
                del self._items[key]

    def _compact_heap_if_needed(self) -> None:
        # Updates/deletes can leave obsolete heap records. Bound their growth.
        if len(self._expiry_heap) > max(64, 2 * len(self._items) + 16):
            self._expiry_heap = [
                (expiry, version, key, version)
                for key, (_, expiry, version) in self._items.items()
            ]
            heapq.heapify(self._expiry_heap)

    def set(self, key: K, value: V, ttl: Optional[float] = None) -> None:
        lifetime = self.default_ttl if ttl is None else ttl
        if lifetime < 0:
            raise ValueError("ttl must be >= 0")
        with self._lock:
            now = self._now()
            self._purge_expired(now)
            if lifetime == 0:
                self._items.pop(key, None)
                self._compact_heap_if_needed()
                return
            self._version += 1
            version = self._version
            expires_at = now + lifetime
            self._items[key] = (value, expires_at, version)
            self._items.move_to_end(key)
            heapq.heappush(self._expiry_heap, (expires_at, version, key, version))
            while len(self._items) > self.maxsize:
                self._items.popitem(last=False)
            self._compact_heap_if_needed()

    def get(self, key: K, default: Optional[V] = None) -> Optional[V]:
        with self._lock:
            now = self._now()
            self._purge_expired(now)
            item = self._items.get(key)
            if item is None:
                return default
            self._items.move_to_end(key)
            return item[0]

    def delete(self, key: K) -> bool:
        with self._lock:
            self._purge_expired(self._now())
            existed = self._items.pop(key, None) is not None
            self._compact_heap_if_needed()
            return existed

    def clear(self) -> None:
        with self._lock:
            self._items.clear()
            self._expiry_heap.clear()

    def __len__(self) -> int:
        with self._lock:
            self._purge_expired(self._now())
            return len(self._items)

    def keys_lru_to_mru(self) -> list[K]:
        """Return a snapshot, least-recently-used first (useful for tests/debug)."""
        with self._lock:
            self._purge_expired(self._now())
            return list(self._items.keys())


@dataclass
class _UserWindow:
    events: Deque[float]
    last_seen: float


class SlidingWindowRateLimiter:
    """Per-user sliding-window limiter.

    allow(user_id) records accepted requests only. max_users bounds memory;
    when full, the least-recently-seen user's history is evicted. Applications
    requiring strict limits under hostile identity churn should use a shared
    external store (e.g. Redis), not an in-process bounded map.
    """
    def __init__(
        self,
        limit: int,
        window_seconds: float,
        max_users: int = 100_000,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if limit <= 0 or window_seconds <= 0 or max_users <= 0:
            raise ValueError("limit, window_seconds and max_users must be > 0")
        self.limit = limit
        self.window_seconds = window_seconds
        self.max_users = max_users
        self._clock = clock
        self._last_now = float("-inf")
        self._users: OrderedDict[Hashable, _UserWindow] = OrderedDict()
        self._lock = threading.RLock()

    def _now(self) -> float:
        raw = self._clock()
        self._last_now = max(self._last_now, raw)
        return self._last_now

    def allow(self, user_id: Hashable) -> bool:
        with self._lock:
            now = self._now()
            cutoff = now - self.window_seconds

            # Ordered by last_seen, so old idle users can be removed from front.
            while self._users:
                first_id, first = next(iter(self._users.items()))
                if first.last_seen > cutoff:
                    break
                self._users.pop(first_id)

            state = self._users.get(user_id)
            if state is None:
                if len(self._users) >= self.max_users:
                    self._users.popitem(last=False)
                state = _UserWindow(deque(), now)
                self._users[user_id] = state

            while state.events and state.events[0] <= cutoff:
                state.events.popleft()

            state.last_seen = now
            self._users.move_to_end(user_id)
            if len(state.events) >= self.limit:
                return False
            state.events.append(now)
            return True

    def remaining(self, user_id: Hashable) -> int:
        with self._lock:
            now = self._now()
            state = self._users.get(user_id)
            if state is None:
                return self.limit
            cutoff = now - self.window_seconds
            while state.events and state.events[0] <= cutoff:
                state.events.popleft()
            state.last_seen = now
            self._users.move_to_end(user_id)
            return self.limit - len(state.events)

    def retry_after(self, user_id: Hashable) -> float:
        """Seconds until the oldest active request leaves the window; 0 if allowed."""
        with self._lock:
            now = self._now()
            state = self._users.get(user_id)
            if state is None:
                return 0.0
            cutoff = now - self.window_seconds
            while state.events and state.events[0] <= cutoff:
                state.events.popleft()
            if len(state.events) < self.limit:
                return 0.0
            return max(0.0, state.events[0] + self.window_seconds - now)
