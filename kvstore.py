"""A simulated distributed key-value store.

- ConsistentHashRing: places nodes and keys on a hash ring (with virtual nodes).
- StorageNode:        one storage server; can fail and recover.
- LRUTTLCache:        client-side cache with Least-Recently-Used eviction and Time-To-Live expiry.
- DistributedKVStore: the only class users touch. It hides nodes, replication,
                      rebalancing and failures behind put / get / delete (transparency).
"""
import bisect
import hashlib
import time
from collections import OrderedDict


def hash_key(value):
    """Map any string to a point on the ring (0 .. 2^32 - 1). MD5 is used for spread, not security."""
    return int(hashlib.md5(value.encode()).hexdigest()[:8], 16)


class ConsistentHashRing:
    """Hash ring: a key belongs to the first node clockwise from the key's hash."""

    def __init__(self, virtual_nodes=100):
        self.virtual_nodes = virtual_nodes  # several points per node give an even key spread
        self._points = []  # sorted hashes of all virtual nodes
        self._owner = {}  # virtual-node hash -> physical node id

    def add_node(self, node_id):
        for i in range(self.virtual_nodes):
            point = hash_key(f"{node_id}#{i}")
            self._owner[point] = node_id
            bisect.insort(self._points, point)

    def remove_node(self, node_id):
        self._points = [p for p in self._points if self._owner[p] != node_id]
        self._owner = {p: n for p, n in self._owner.items() if n != node_id}

    def nodes_for(self, key, count):
        """The `count` distinct physical nodes met walking clockwise from the key (primary first)."""
        if not self._points:
            return []
        wanted = min(count, len(set(self._owner.values())))
        start = bisect.bisect(self._points, hash_key(key)) % len(self._points)
        result = []
        for i in range(len(self._points)):
            node = self._owner[self._points[(start + i) % len(self._points)]]
            if node not in result:
                result.append(node)
                if len(result) == wanted:
                    break
        return result


class StorageNode:
    """One storage server holding part of the data."""

    def __init__(self, node_id):
        self.node_id = node_id
        self.data = {}
        self.alive = True

    def _check(self):
        if not self.alive:
            raise ConnectionError(f"{self.node_id} is down")

    def put(self, key, value):
        self._check()
        self.data[key] = value

    def get(self, key):
        self._check()
        return self.data.get(key)

    def delete(self, key):
        self._check()
        self.data.pop(key, None)


class LRUTTLCache:
    """Keeps at most `capacity` entries; drops the least recently used one when full,
    and treats an entry older than `ttl` seconds as expired."""

    def __init__(self, capacity=3, ttl=30.0, clock=time.monotonic):
        self.capacity, self.ttl, self.clock = capacity, ttl, clock
        self._items = OrderedDict()  # key -> (value, time stored), oldest use first
        self.hits = self.misses = 0

    def get(self, key):
        item = self._items.get(key)
        if item is None or self.clock() - item[1] > self.ttl:
            self._items.pop(key, None)  # drop it if it had expired
            self.misses += 1
            return None
        self._items.move_to_end(key)  # mark as most recently used
        self.hits += 1
        return item[0]

    def put(self, key, value):
        self._items[key] = (value, self.clock())
        self._items.move_to_end(key)
        if len(self._items) > self.capacity:
            self._items.popitem(last=False)  # evict the least recently used entry

    def invalidate(self, key):
        self._items.pop(key, None)

    def keys(self):
        return list(self._items)


class DistributedKVStore:
    """What the user sees: a single key-value store. Node placement, replication,
    caching, rebalancing and failover all happen behind this interface."""

    def __init__(self, node_ids, replicas=2, virtual_nodes=100, cache=None):
        self.replicas = replicas  # each key is stored on this many distinct nodes
        self.ring = ConsistentHashRing(virtual_nodes)
        self.nodes = {}
        self.cache = cache or LRUTTLCache()
        for node_id in node_ids:
            self.nodes[node_id] = StorageNode(node_id)
            self.ring.add_node(node_id)

    # ---------------- public API (transparent to the user) ----------------

    def put(self, key, value):
        stored = 0
        for node_id in self.ring.nodes_for(key, self.replicas):
            try:
                self.nodes[node_id].put(key, value)
                stored += 1
            except ConnectionError:
                pass  # a down replica is skipped; the others still take the write
        if stored == 0:
            raise ConnectionError(f"no replica of {key!r} is reachable")
        self.cache.put(key, value)

    def get(self, key):
        cached = self.cache.get(key)
        if cached is not None:
            return cached
        for node_id in self.ring.nodes_for(key, self.replicas):  # try primary, then replicas
            try:
                value = self.nodes[node_id].get(key)
            except ConnectionError:
                continue  # failover to the next replica
            if value is not None:
                self.cache.put(key, value)
                return value
        if any(not self.nodes[n].alive for n in self.ring.nodes_for(key, self.replicas)):
            raise ConnectionError(f"{key!r} is unavailable: all its replicas are down")
        return None  # key does not exist

    def delete(self, key):
        self.cache.invalidate(key)
        for node_id in self.ring.nodes_for(key, self.replicas):
            try:
                self.nodes[node_id].delete(key)
            except ConnectionError:
                pass

    # ---------------- cluster administration ----------------

    def add_node(self, node_id):
        """A node joins: only the keys whose replica set now includes it are copied over."""
        self.nodes[node_id] = StorageNode(node_id)
        self.ring.add_node(node_id)
        return self._rebalance()

    def remove_node(self, node_id):
        """A node leaves gracefully: its keys are handed to their new owners first."""
        leaving = self.nodes[node_id]
        self.ring.remove_node(node_id)
        del self.nodes[node_id]
        moved = 0
        for key, value in leaving.data.items():
            for target in self.ring.nodes_for(key, self.replicas):
                if self.nodes[target].alive and key not in self.nodes[target].data:
                    self.nodes[target].data[key] = value
                    moved += 1
        return moved + self._rebalance()

    def fail_node(self, node_id):
        self.nodes[node_id].alive = False  # crash: data stays on disk but is unreachable

    def recover_node(self, node_id):
        self.nodes[node_id].alive = True

    def placement(self):
        """Which node(s) hold each key (for the demo; users never need this)."""
        keys = sorted({k for n in self.nodes.values() for k in n.data})
        return {k: self.ring.nodes_for(k, self.replicas) for k in keys}

    def _rebalance(self):
        """Move each key to the nodes that should now hold it; return how many copies moved."""
        everything = {}
        for node in self.nodes.values():
            everything.update(node.data)
        moved = 0
        for key, value in everything.items():
            owners = self.ring.nodes_for(key, self.replicas)
            for node_id, node in self.nodes.items():
                if not node.alive:
                    continue
                if node_id in owners and key not in node.data:
                    node.data[key] = value
                    moved += 1
                elif node_id not in owners and key in node.data:
                    del node.data[key]  # no longer responsible for this key
        return moved
