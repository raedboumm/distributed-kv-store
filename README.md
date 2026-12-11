# Distributed Key-Value Store (simulation)

A simulated distributed key-value store in Python (standard library only). It demonstrates:

- **Consistent hashing:** keys are assigned to nodes on a hash ring with virtual nodes.
- **Node join and leave:** only a small share of the data moves.
- **Caching:** an LRU cache with a TTL sits in front of the nodes.
- **Failure handling:** every key is stored on 2 nodes, so the system keeps answering when a node is down, with limited availability when too many are down.
- **Transparency:** the user only calls `put` / `get` / `delete`. Nodes, replicas, failover and caching stay hidden.

## Files

| File | Content |
|---|---|
| [`kvstore.py`](kvstore.py) | `ConsistentHashRing`, `StorageNode`, `LRUTTLCache`, `DistributedKVStore` |
| [`demo.py`](demo.py) | Walks through every requirement with the example data |
| [`demo_output.txt`](demo_output.txt) | Output of `python demo.py` |
| [`test_kvstore.py`](test_kvstore.py) | 9 unit tests |

## Run

```bash
python demo.py
python -m unittest -v
```

Requires Python 3.8+. No packages to install.

## Example data

```
user:101 {"name": "Alice"}    user:104 {"name": "Diana"}
user:102 {"name": "Bob"}      user:105 {"name": "Eve"}
user:103 {"name": "Charlie"}  user:106 {"name": "Frank"}
```

## Design

```
            user code:  store.put(key, value) / store.get(key)
                                   │
                    ┌──────────────▼──────────────┐
                    │      DistributedKVStore      │  ← the only class users touch
                    │  ┌────────────────────────┐  │
                    │  │  LRU + TTL cache        │  │  hit → answer immediately
                    │  └───────────┬────────────┘  │
                    │              │ miss           │
                    │  ┌───────────▼────────────┐  │
                    │  │  Consistent hash ring   │  │  key → [primary, replica]
                    │  └───────────┬────────────┘  │
                    └──────────────┼───────────────┘
                 ┌─────────────────┼─────────────────┐
             node-A             node-B             node-C   ...
```

### 1. Consistent hashing
- Each node is placed on a ring (0 to 2³²−1) at **100 virtual points**. Many points per node give an even spread of keys.
- A key is hashed onto the same ring. Its **primary** is the first node clockwise from it, and its **replica** is the next *different* node.

### 2. Node join and leave: minimal data movement
- **Join:** the new node takes over only the ring segments just before its points. Keys move *only to the new node*, and no key moves between existing nodes.
- **Leave:** the leaving node hands its keys to the next nodes clockwise.
- **Result from `demo.py`:** with 10,000 keys going from 4 to 5 nodes, **21.9 % of keys move with consistent hashing, against 79.6 % with naive `hash % N`**. The ideal is 1/5 = 20 %.

### 3. Cache layer (LRU + TTL)
- The cache holds at most `capacity` entries.
  - **LRU:** when the cache is full, the least recently used entry is evicted.
  - **TTL:** an entry older than `ttl` seconds counts as expired and is reloaded from a node.
- Writes update the cache, and deletes invalidate it, so the cache never serves a deleted value.

### 4. Failures and limited availability
- **Replication factor 2:** every key lives on 2 distinct nodes.
- **One node down:** reads fail over to the replica, so every key is still served.
- **Both replicas of a key down:** that key is reported **unavailable**, while keys with a live replica keep working. That is limited availability.
- **Writes** succeed as long as at least one replica is up.
- **Recovery:** once the nodes come back, all keys are readable again.

### 5. Transparency
The user code never names a node:

```python
store = DistributedKVStore(["node-A", "node-B", "node-C"])
store.put("user:101", {"name": "Alice"})
store.get("user:101")   # {'name': 'Alice'}, served by the cache or by whichever replica is alive
```

Adding or removing nodes, failures and rebalancing don't change this code at all.

## Demo highlights (from `demo_output.txt`)

```
4. Node join: node-D joins the cluster
  primary owner changed for 2 of 6 keys: ['user:103', 'user:104']
  copies moved: 5 of 12, all of them onto node-D; no copy moved between the old nodes

4b. Why it matters: 10,000 keys, 4 -> 5 nodes
  consistent hashing:  2186 keys moved (21.9%)  ~ ideal 1/5 = 20%
  naive hash % N    :  7963 keys moved (79.6%)

6b. Second failure: node-C crashes too (only node-D is up)
  get(user:105) -> {'name': 'Eve'}
  get(user:106) -> UNAVAILABLE ('user:106' is unavailable: all its replicas are down)
```

## Limits of the simulation
- Nodes are in-memory objects in a single process. There is no real network.
- There is no automatic failure detection: `fail_node()` simulates a crash.
- Writes made while a replica is down are not replayed to it when it recovers. A real system would use hinted handoff or anti-entropy repair.
