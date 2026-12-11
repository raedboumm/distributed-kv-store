"""Run: python -m unittest -v"""
import unittest

from kvstore import ConsistentHashRing, DistributedKVStore, LRUTTLCache
DATA = {f"user:{101 + i}": {"name": n} for i, n in enumerate(["Alice", "Bob", "Charlie", "Diana", "Eve", "Frank"])}


def new_store():
    store = DistributedKVStore(["node-A", "node-B", "node-C"], replicas=2)
    for k, v in DATA.items():
        store.put(k, v)
    return store


class TestRing(unittest.TestCase):
    def test_join_moves_keys_only_to_new_node(self):
        ring = ConsistentHashRing()
        for n in ["a", "b", "c"]:
            ring.add_node(n)
        keys = [f"k{i}" for i in range(2000)]
        before = {k: ring.nodes_for(k, 1)[0] for k in keys}
        ring.add_node("d")
        after = {k: ring.nodes_for(k, 1)[0] for k in keys}
        moved = [k for k in keys if before[k] != after[k]]
        self.assertTrue(all(after[k] == "d" for k in moved))  # keys only move to the newcomer
        self.assertLess(len(moved) / len(keys), 0.35)  # about 1/4 of keys, not most of them

    def test_replicas_are_distinct(self):
        ring = ConsistentHashRing()
        for n in ["a", "b", "c"]:
            ring.add_node(n)
        self.assertEqual(len(set(ring.nodes_for("x", 2))), 2)


class TestCache(unittest.TestCase):
    def test_lru_eviction(self):
        c = LRUTTLCache(capacity=2)
        c.put("a", 1); c.put("b", 2); c.get("a"); c.put("c", 3)
        self.assertIsNone(c.get("b"))  # b was least recently used
        self.assertEqual(c.get("a"), 1)

    def test_ttl_expiry(self):
        now = [0]
        c = LRUTTLCache(ttl=10, clock=lambda: now[0])
        c.put("a", 1)
        now[0] = 11
        self.assertIsNone(c.get("a"))


class TestStore(unittest.TestCase):
    def test_get_returns_all_values(self):
        store = new_store()
        for k, v in DATA.items():
            self.assertEqual(store.get(k), v)

    def test_join_and_leave_keep_all_data(self):
        store = new_store()
        store.add_node("node-D")
        store.remove_node("node-B")
        store.cache = LRUTTLCache()
        for k, v in DATA.items():
            self.assertEqual(store.get(k), v)
            holders = [n for n, node in store.nodes.items() if k in node.data]
            self.assertEqual(sorted(holders), sorted(store.ring.nodes_for(k, 2)))

    def test_single_failure_is_invisible(self):
        store = new_store()
        store.cache = LRUTTLCache()
        store.fail_node("node-A")
        for k, v in DATA.items():
            self.assertEqual(store.get(k), v)

    def test_all_replicas_down_raises(self):
        store = new_store()
        store.cache = LRUTTLCache()
        key = "user:101"
        for n in store.ring.nodes_for(key, 2):
            store.fail_node(n)
        with self.assertRaises(ConnectionError):
            store.get(key)

    def test_delete(self):
        store = new_store()
        store.delete("user:101")
        self.assertIsNone(store.get("user:101"))


if __name__ == "__main__":
    unittest.main()
