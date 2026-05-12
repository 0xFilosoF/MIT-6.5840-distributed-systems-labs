package shardgrp

import (
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
)

func TestShardOwnershipAndVersions(t *testing.T) {
	first := newKVServer(shardcfg.Gid1)
	other := newKVServer(shardcfg.Gid1 + 1)
	get := rpc.GetArgs{Key: "key"}
	put := rpc.PutArgs{Key: get.Key, Value: "value"}
	if got := other.DoOp(get).(rpc.GetReply); got.Err != rpc.ErrWrongGroup {
		t.Fatalf("read at unassigned group: %+v", got)
	}
	if got := other.DoOp(put).(rpc.PutReply); got.Err != rpc.ErrWrongGroup {
		t.Fatalf("write at unassigned group: %+v", got)
	}
	if got := first.DoOp(get).(rpc.GetReply); got.Err != rpc.ErrNoKey {
		t.Fatalf("read of missing key: %+v", got)
	}
	put.Version = 1
	if got := first.DoOp(put).(rpc.PutReply); got.Err != rpc.ErrNoKey {
		t.Fatalf("update of missing key: %+v", got)
	}
	put.Version = 0
	if got := first.DoOp(put).(rpc.PutReply); got.Err != rpc.OK {
		t.Fatalf("initial write: %+v", got)
	}

	restored := newKVServer(shardcfg.Gid1)
	restored.Restore(first.Snapshot())
	if got := restored.DoOp(put).(rpc.PutReply); got.Err != rpc.ErrVersion {
		t.Fatalf("duplicate write: %+v", got)
	}
	if got := restored.DoOp(get).(rpc.GetReply); got.Err != rpc.OK || got.Value != put.Value || got.Version != 1 {
		t.Fatalf("restored key: %+v", got)
	}
	// Even an empty shard must still accept writes after a restart.
	put.Key = "another"
	if got := restored.DoOp(put).(rpc.PutReply); got.Err != rpc.OK {
		t.Fatalf("write to empty shard: %+v", got)
	}
}
