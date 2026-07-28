# MIT 6.5840 — Distributed Systems

Go solutions for all five labs in [MIT 6.5840](https://pdos.csail.mit.edu/6.5840/) ([Spring 2026 archive](http://nil.csail.mit.edu/6.5840/2026/)).

| Lab | Implementation |
| --- | --- |
| [1. MapReduce](src/mr/) | A coordinator assigns map and reduce tasks to workers over RPC and reassigns tasks that time out. |
| [2. Key/Value Server](src/kvsrv1/) | `Put` checks the version returned by `Get`. Clients use this check to prevent duplicate writes on retries and implement a [distributed lock](src/kvsrv1/lock/). |
| [3. Raft](src/raft1/) | Peers elect a leader, replicate log entries, persist state across restarts, and compact the log with snapshots. |
| [4. Fault-Tolerant Key/Value Service](src/kvraft1/) | A [replicated state machine](src/kvraft1/rsm/) applies reads and writes in Raft log order and restores values and versions from snapshots. |
| [5. Sharded Key/Value Service](src/shardkv1/) | When Raft groups join or leave, the controller redistributes shards. A new controller can resume interrupted transfers. |

The [Lab 5D extension](extension.md) replicates both the current and pending shard configurations in a dedicated Raft group.
