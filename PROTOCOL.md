# Shared Cluster Protocol

This project has two interoperable implementations: Python and Java. Both use the same HTTP JSON protocol so nodes can run together in one cluster.

## Cluster Model

- Node IDs are short strings such as `A`, `B`, and `C`.
- Every node is started with the same peer map: `A=http://host:8001,B=http://host:8002,C=http://host:8003`.
- Node IDs are sorted lexicographically for partitioning and election.
- Partition rule: `primary = sorted_node_ids[sha256(key) % node_count]`.
- Replication defaults to all three nodes. The primary is first in the replica set, followed by the next nodes in sorted order with wraparound.
- Versions are compared as `(counter, node)`. Higher counter wins; ties are resolved by higher node ID.
- The highest currently alive node ID is the leader, matching a Bully-style election for this demo.

## Public API

### `PUT /kv/{key}`

Request:

```json
{ "value": "hello" }
```

Response includes the stored record, primary, coordinator, replicas, acknowledgments, and current leader.

### `GET /kv/{key}`

Returns `200` with a record or `404` when the key is missing or tombstoned.

### `DELETE /kv/{key}`

Creates a versioned tombstone and replicates it.

### `GET /status`

Returns node ID, implementation language, role, leader, peer health, node IDs, replication factor, and store stats.

### `GET /keys`

Returns visible non-deleted keys known by that node.

### `GET /partition/{key}`

Returns the primary, replica set, selected coordinator, and partition rule for the key.

## Internal API

- `POST /internal/replicate`: apply a versioned record from a coordinator.
- `GET /internal/heartbeat`: peer liveness and leader state.
- `POST /internal/election`: election compatibility endpoint; returns this node's current leader.
- `POST /internal/leader`: leader announcement.
- `GET /internal/ops?since=<seq>`: returns operation-log records with local sequence greater than `since`.
- `POST /internal/sync`: applies a list of operation records.

## Record Shape

```json
{
  "key": "alpha",
  "value": "one",
  "deleted": false,
  "version": { "counter": 1, "node": "A" },
  "origin": "A",
  "timestamp": 1780822498.123
}
```

Recovery works by pulling peer operation logs and applying the newest valid version for each key.
