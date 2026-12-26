import threading
import unittest

from cache_rate_limiter import TTLRUCache, SlidingWindowRateLimiter


class FakeClock:
    def __init__(self, value=100.0):
        self.value = value

    def __call__(self):
        return self.value

    def advance(self, seconds):
        self.value += seconds


class CacheTests(unittest.TestCase):
    def test_ttl_expiry_and_exact_boundary(self):
        clock = FakeClock()
        cache = TTLRUCache(3, 5, clock)
        cache.set("a", 1)
        clock.advance(4.999)
        self.assertEqual(cache.get("a"), 1)
        clock.advance(0.001)
        self.assertIsNone(cache.get("a"))

    def test_lru_eviction_and_read_refreshes_recency(self):
        cache = TTLRUCache(2, 100, FakeClock())
        cache.set("a", 1)
        cache.set("b", 2)
        self.assertEqual(cache.get("a"), 1)  # a becomes most recently used
        cache.set("c", 3)
        self.assertIsNone(cache.get("b"))
        self.assertEqual(cache.keys_lru_to_mru(), ["a", "c"])

    def test_update_existing_key_does_not_create_duplicate(self):
        clock = FakeClock()
        cache = TTLRUCache(2, 20, clock)
        cache.set("x", "old", ttl=3)
        cache.set("x", "new", ttl=10)
        clock.advance(4)
        self.assertEqual(cache.get("x"), "new")
        self.assertEqual(len(cache), 1)

    def test_expired_lru_entry_is_removed_before_capacity_eviction(self):
        clock = FakeClock()
        cache = TTLRUCache(2, 10, clock)
        cache.set("old", 1, ttl=1)
        cache.set("live", 2, ttl=20)
        clock.advance(2)
        cache.set("new", 3)
        self.assertIsNone(cache.get("old"))
        self.assertEqual(cache.get("live"), 2)
        self.assertEqual(cache.get("new"), 3)

    def test_zero_ttl_deletes_and_negative_ttl_rejected(self):
        cache = TTLRUCache(2, 10, FakeClock())
        cache.set("x", 1)
        cache.set("x", 2, ttl=0)
        self.assertIsNone(cache.get("x"))
        with self.assertRaises(ValueError):
            cache.set("y", 1, ttl=-1)

    def test_clock_moving_backwards_never_revives_expired_data(self):
        clock = FakeClock(10)
        cache = TTLRUCache(2, 5, clock)
        cache.set("x", 1)
        clock.advance(5)
        self.assertIsNone(cache.get("x"))
        clock.value = 1  # simulated wall-clock rollback / broken clock
        cache.set("y", 2)
        clock.advance(4)
        self.assertEqual(cache.get("y"), 2)  # effective time stayed monotonic

    def test_concurrent_set_get_and_eviction(self):
        cache = TTLRUCache(50, 1000, FakeClock())
        errors = []

        def worker(worker_id):
            try:
                for i in range(1000):
                    key = (worker_id, i % 80)
                    cache.set(key, i)
                    cache.get(key)
                    if i % 7 == 0:
                        cache.delete((worker_id, (i + 1) % 80))
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for thread in threads: thread.start()
        for thread in threads: thread.join()
        self.assertEqual(errors, [])
        self.assertLessEqual(len(cache), 50)


class RateLimiterTests(unittest.TestCase):
    def test_per_user_isolation(self):
        clock = FakeClock()
        limiter = SlidingWindowRateLimiter(2, 10, clock=clock)
        self.assertTrue(limiter.allow("alice"))
        self.assertTrue(limiter.allow("alice"))
        self.assertFalse(limiter.allow("alice"))
        self.assertTrue(limiter.allow("bob"))

    def test_sliding_window_boundary(self):
        clock = FakeClock()
        limiter = SlidingWindowRateLimiter(2, 10, clock=clock)
        self.assertTrue(limiter.allow("u"))
        clock.advance(5)
        self.assertTrue(limiter.allow("u"))
        clock.advance(5)
        self.assertTrue(limiter.allow("u"))  # event at t=0 is now outside window

    def test_denied_request_does_not_extend_window(self):
        clock = FakeClock()
        limiter = SlidingWindowRateLimiter(1, 10, clock=clock)
        self.assertTrue(limiter.allow("u"))
        clock.advance(2)
        self.assertFalse(limiter.allow("u"))
        clock.advance(8)
        self.assertTrue(limiter.allow("u"))

    def test_clock_rollback_is_clamped(self):
        clock = FakeClock(20)
        limiter = SlidingWindowRateLimiter(1, 5, clock=clock)
        self.assertTrue(limiter.allow("u"))
        clock.advance(5)
        self.assertTrue(limiter.allow("u"))
        clock.value = 0
        self.assertFalse(limiter.allow("u"))

    def test_user_capacity_evicts_least_recently_seen(self):
        clock = FakeClock()
        limiter = SlidingWindowRateLimiter(1, 100, max_users=2, clock=clock)
        self.assertTrue(limiter.allow("a"))
        clock.advance(1)
        self.assertTrue(limiter.allow("b"))
        clock.advance(1)
        self.assertFalse(limiter.allow("a"))  # denied attempt still refreshes user-state recency
        clock.advance(1)
        self.assertTrue(limiter.allow("c"))  # evicts b
        self.assertTrue(limiter.allow("b"))  # b starts a fresh state

    def test_idle_user_state_cleanup(self):
        clock = FakeClock()
        limiter = SlidingWindowRateLimiter(2, 5, clock=clock)
        limiter.allow("idle")
        clock.advance(5)
        limiter.allow("active")
        self.assertNotIn("idle", limiter._users)

    def test_concurrent_limit_is_atomic(self):
        limiter = SlidingWindowRateLimiter(25, 60, clock=FakeClock())
        accepted = []
        lock = threading.Lock()

        def worker():
            local = sum(1 for _ in range(20) if limiter.allow("same-user"))
            with lock:
                accepted.append(local)

        threads = [threading.Thread(target=worker) for _ in range(10)]
        for thread in threads: thread.start()
        for thread in threads: thread.join()
        self.assertEqual(sum(accepted), 25)


if __name__ == "__main__":
    unittest.main()
