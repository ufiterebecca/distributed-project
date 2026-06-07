# Two-Language Distributed Key-Value Store Demo

This repository implements the report in `4_Chikunkhuzeni_Madalo.pdf`: a three-node distributed key-value store with partitioning, replication, versioned writes, heartbeat failure detection, Bully-style leader election, persistence, and recovery.

The default demo is mixed-language:

- Node A: Python on port `8001`
- Node B: Python on port `8002`
- Node C: Java on port `8003`

No third-party dependencies are required.

## Local Demo

Start the mixed cluster:

```sh
bash scripts/run_local_cluster.sh
```

In another terminal, run the demo sequence:

```sh
bash scripts/demo_sequence.sh
```

Or run individual client commands:

```sh
PYTHONPATH=python python3 -m kvstore.client --node http://127.0.0.1:8001 put alpha one
PYTHONPATH=python python3 -m kvstore.client --node http://127.0.0.1:8003 get alpha
PYTHONPATH=python python3 -m kvstore.client --node http://127.0.0.1:8002 partition alpha
PYTHONPATH=python python3 -m kvstore.client --node http://127.0.0.1:8001 status
```

Stop the cluster with `Ctrl-C` in the terminal running `run_local_cluster.sh`.

## Manual Node Startup

Compile Java:

```sh
javac -d java/build java/src/kvstore/KvNode.java
```

Use the same peer map on every node:

```sh
PEERS='A=http://127.0.0.1:8001,B=http://127.0.0.1:8002,C=http://127.0.0.1:8003'
```

Start Python nodes:

```sh
PYTHONPATH=python python3 -m kvstore.node --node-id A --bind 127.0.0.1 --port 8001 --peers "$PEERS" --data-dir data/A
PYTHONPATH=python python3 -m kvstore.node --node-id B --bind 127.0.0.1 --port 8002 --peers "$PEERS" --data-dir data/B
```

Start the Java node:

```sh
java -cp java/build kvstore.KvNode --node-id C --bind 127.0.0.1 --port 8003 --peers "$PEERS" --data-dir data/C
```

## LAN Setup

On two computers plus one VM, replace the hostnames in `PEERS` with each machine's LAN IP:

```sh
PEERS='A=http://192.168.1.10:8001,B=http://192.168.1.11:8002,C=http://192.168.1.12:8003'
```

Run exactly one node on each host using its matching `--node-id`, `--bind 0.0.0.0`, and matching port. Keep the peer map identical on all nodes.

## Required Demo Checklist

1. Normal read/write behavior:
   `put alpha one`, then `get alpha` from a different node.
2. Partitioning:
   `partition alpha` shows the deterministic primary and replica set.
3. Replication:
   `keys` or `get alpha` from all three nodes shows convergence.
4. Leader failure:
   stop the current leader shown by `/status`; remaining nodes elect the highest alive node.
5. Follower disconnection:
   stop one follower, continue writes, restart it, and watch recovery sync missed updates.
6. Node restart:
   stop a node and restart with the same `--data-dir`; it reloads local state and syncs from peers.

## Tests

Run Python core tests:

```sh
PYTHONPYCACHEPREFIX=/private/tmp/kv_pycache PYTHONPATH=python python3 -m unittest tests.test_python_core
```

Run mixed Python/Java integration tests:

```sh
PYTHONPYCACHEPREFIX=/private/tmp/kv_pycache PYTHONPATH=python python3 -m unittest tests.test_mixed_cluster
```

The integration test starts two Python nodes and one Java node on temporary ports, verifies cross-language operations, checks delete replication, restarts the Java node, and verifies recovery.
