"""Walks through every requirement of the project. Run: python demo.py"""
from kvstore import ConsistentHashRing, DistributedKVStore, LRUTTLCache, hash_key

DATA = {
    "user:101": {"name": "Alice"},
    "user:102": {"name": "Bob"},
    "user:103": {"name": "Charlie"},
    "user:104": {"name": "Diana"},
    "user:105": {"name": "Eve"},
    "user:106": {"name": "Frank"},
}


def title(text):
    print(f"\n{'=' * 64}\n{text}\n{'=' * 64}")


def show_placement(store):
    for key, owners in store.placement().items():
        print(f"  {key:<9} -> primary {owners[0]:<7} replica {owners[1:] or '-'}")


# 1. Consistent hashing: keys are spread across nodes automatically
title("1. Consistent hashing: 3 nodes, replication factor 2")
store = DistributedKVStore(["node-A", "node-B", "node-C"], replicas=2)
for key, value in DATA.items():
    store.put(key, value)  # the user never says which node
show_placement(store)
print("  keys per node:", {n: len(node.data) for n, node in store.nodes.items()})

# 2. Transparency: the user only calls put / get, like a single database
title("2. Transparency: the user just calls get()")
print("  store.get('user:103') ->", store.get("user:103"))
print("  (which node answered, replicas, failover and caching are hidden)")

# 3. Caching: LRU eviction + TTL expiry
title("3. Cache layer (LRU, capacity 3, TTL 30 s)")
fake_now = [0.0]
store.cache = LRUTTLCache(capacity=3, ttl=30, clock=lambda: fake_now[0])
for key in ["user:101", "user:102", "user:101", "user:103", "user:104"]:
    hit = key in store.cache.keys()
    store.get(key)
    print(f"  get({key}) -> {'cache HIT ' if hit else 'cache MISS (read from node)'}  cache = {store.cache.keys()}")
print("  user:102 was evicted: it was the least recently used when user:104 arrived")
fake_now[0] = 31  # move the clock past the TTL
store.get("user:104")
print(f"  after 31 s, get(user:104) -> MISS (expired), reloaded from its node. hits={store.cache.hits} misses={store.cache.misses}")

# 4. Node join: only a few keys move
title("4. Node join: node-D joins the cluster")
before = store.placement()
moved = store.add_node("node-D")
after = store.placement()
new_primary = [k for k in DATA if before[k][0] != after[k][0]]
show_placement(store)
print(f"  primary owner changed for {len(new_primary)} of {len(DATA)} keys: {new_primary}")
print(f"  copies moved: {moved} of {len(DATA) * store.replicas}, all of them onto node-D;"
      " no copy moved between the old nodes")

title("4b. Why it matters: 10,000 keys, 4 -> 5 nodes")
keys = [f"key:{i}" for i in range(10_000)]
ring = ConsistentHashRing()
for n in ["n1", "n2", "n3", "n4"]:
    ring.add_node(n)
owner_before = {k: ring.nodes_for(k, 1)[0] for k in keys}
ring.add_node("n5")
moved_ring = sum(owner_before[k] != ring.nodes_for(k, 1)[0] for k in keys)
moved_mod = sum(hash_key(k) % 4 != hash_key(k) % 5 for k in keys)
print(f"  consistent hashing: {moved_ring:>5} keys moved ({moved_ring / 100:.1f}%)  ~ ideal 1/5 = 20%")
print(f"  naive hash % N    : {moved_mod:>5} keys moved ({moved_mod / 100:.1f}%)")

# 5. Node leave: its keys are handed over, nothing is lost
title("5. Node leave: node-B leaves gracefully")
moved = store.remove_node("node-B")
show_placement(store)
print(f"  copies moved: {moved}; all keys still readable:",
      all(store.get(k) == v for k, v in DATA.items()))

# 6. Failures: the system keeps answering (limited availability)
title("6. Failure: node-A crashes")
store.cache = LRUTTLCache(capacity=3)  # empty cache so reads really go to the nodes
store.fail_node("node-A")
for key in DATA:
    print(f"  get({key}) -> {store.get(key)}")
print("  every key had a replica on a live node, so the failure is invisible to the user")

title("6b. Second failure: node-C crashes too (only node-D is up)")
store.cache = LRUTTLCache(capacity=3)
store.fail_node("node-C")
for key in DATA:
    try:
        print(f"  get({key}) -> {store.get(key)}")
    except ConnectionError as err:
        print(f"  get({key}) -> UNAVAILABLE ({err})")
print("  limited availability: keys with a replica on node-D are still served, the rest wait for recovery")

title("6c. Recovery: node-A and node-C come back")
store.recover_node("node-A")
store.recover_node("node-C")
print("  all keys readable again:", all(store.get(k) == v for k, v in DATA.items()))
