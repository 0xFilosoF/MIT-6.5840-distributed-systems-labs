# Lab 5D — Replicated shard configurations

`MakeReplicatedShardCtrler` stores the published and pending configurations in a
dedicated three-server KV Raft group. The controller uses versioned writes to
choose one proposal per configuration number and publishes its routes only after
the shards have moved. In `TestReplicatedConfig5D`, a fresh controller reads the
routes and adds a shard group while the configuration leader is down. The test
then restarts that peer and stops the current leader just before the return
move is published. A replacement controller finishes the pending change, and a
fresh client verifies that the key still has its updated value and version.

```sh
make -C src RUN='-count=1 -run 5D' shardkv
```
