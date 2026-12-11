import unittest

from crd_conversion_validator.bounded import BoundedLRU, BoundedMap, BoundedQueue, BoundedRing
from crd_conversion_validator.clock import LogicalClock
from crd_conversion_validator.errors import CapacityExceededError


class BoundedContainerTests(unittest.TestCase):
    def test_map_entry_cap_evicts_oldest(self):
        store = BoundedMap(max_entries=2, name="test-map")
        store.put("a", 1)
        store.put("b", 2)
        store.put("c", 3)
        self.assertEqual(list(store.keys()), ["b", "c"])
        self.assertEqual(store["b"], 2)
        self.assertEqual(store.evicted, 1)
        self.assertEqual(len(store), 2)

    def test_pop_accepts_explicit_none_default(self):
        store = BoundedMap(max_entries=2)
        self.assertIsNone(store.pop("missing", None))
        store.put("present", None)
        self.assertIsNone(store.pop("present", None))
        with self.assertRaises(KeyError):
            store.pop("missing")

    def test_lru_access_moves_entry_and_evicts_lru(self):
        store = BoundedLRU(max_entries=2)
        store.put("a", 1)
        store.put("b", 2)
        self.assertEqual(store["a"], 1)
        store.put("c", 3)
        self.assertEqual(list(store.keys()), ["a", "c"])
        self.assertNotIn("b", store)

    def test_byte_budget_rejects_oversized_entry(self):
        store = BoundedMap(max_entries=10, max_bytes=128)
        with self.assertRaises(CapacityExceededError):
            store.put("big", "x" * 1000)

    def test_ring_evicts_by_entry_and_bytes(self):
        ring = BoundedRing(max_entries=2, max_bytes=10_000)
        ring.append({"n": 1})
        ring.append({"n": 2})
        ring.append({"n": 3})
        self.assertEqual(len(ring), 2)
        self.assertEqual([item["n"] for item in ring], [2, 3])
        self.assertEqual(ring.evicted, 1)

    def test_queue_rejects_when_full(self):
        queue = BoundedQueue(max_events=2, max_bytes=10_000)
        self.assertTrue(queue.append("a"))
        self.assertTrue(queue.append("b"))
        self.assertFalse(queue.append("c"))
        self.assertEqual(queue.dropped, 1)
        self.assertEqual(queue.popleft(), "a")
        queue.clear()
        self.assertEqual(len(queue), 0)
        self.assertEqual(queue.used_bytes, 0)


class LogicalClockTests(unittest.TestCase):
    def test_monotonic_advance(self):
        clock = LogicalClock()
        self.assertEqual(clock.advance(250), 250)
        self.assertEqual(clock.advance(250), 500)
        with self.assertRaises(ValueError):
            clock.advance(-1)


if __name__ == "__main__":
    unittest.main()
