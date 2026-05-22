package shardgrp

import (
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
)

func TestTransferRetriesAcrossSnapshots(t *testing.T) {
	src, dst := newKVServer(shardcfg.Gid1), newKVServer(shardcfg.Gid1+1)
	key := "k"
	id := shardcfg.Key2Shard(key)
	get := rpc.GetArgs{Key: key}
	put := rpc.PutArgs{Key: key, Value: "before"}
	freeze := shardrpc.FreezeShardArgs{Shard: id, Num: 2}
	remove := shardrpc.DeleteShardArgs{Shard: id, Num: 2}
	src.DoOp(put)
	src.DoOp(freeze)

	// Lose the freeze reply and restart the source before retrying.
	restarted := newKVServer(shardcfg.Gid1)
	restarted.Restore(src.Snapshot())
	src = restarted
	put.Value, put.Version = "after", 1
	if got := src.DoOp(put).(rpc.PutReply); got.Err != rpc.ErrWrongGroup {
		t.Fatalf("write to frozen shard: %+v", got)
	}
	if got := src.DoOp(get).(rpc.GetReply); got.Err != rpc.ErrWrongGroup {
		t.Fatalf("read from frozen shard: %+v", got)
	}
	frozen := src.DoOp(freeze).(shardrpc.FreezeShardReply)
	if frozen.Err != rpc.OK || frozen.Num != freeze.Num {
		t.Fatalf("retried freeze: %+v", frozen)
	}
	install := shardrpc.InstallShardArgs{Shard: id, Num: 2, State: frozen.State}
	dst.DoOp(install)
	if got := dst.DoOp(put).(rpc.PutReply); got.Err != rpc.OK {
		t.Fatalf("write after install: %+v", got)
	}
	dst.DoOp(install)
	src.DoOp(remove)
	src.DoOp(remove)
	if got := dst.DoOp(get).(rpc.GetReply); got.Value != "after" || got.Version != 2 {
		t.Fatalf("duplicate install lost a write: %+v", got)
	}

	// A deleted shard stays absent even on the initial owner after restart.
	restarted = newKVServer(shardcfg.Gid1)
	restarted.Restore(src.Snapshot())
	src = restarted
	if got := src.DoOp(freeze).(shardrpc.FreezeShardReply); got.Err != rpc.ErrVersion || got.State != nil {
		t.Fatalf("late freeze after delete: %+v", got)
	}
	if src.shards[id].Data != nil {
		t.Fatal("snapshot retained deleted shard")
	}

	// Move back. Old control messages must not affect the new owner.
	back := dst.DoOp(shardrpc.FreezeShardArgs{Shard: id, Num: 3}).(shardrpc.FreezeShardReply)
	src.DoOp(shardrpc.InstallShardArgs{Shard: id, Num: 3, State: back.State})
	src.DoOp(freeze)
	src.DoOp(remove)
	src.DoOp(install)
	if got := src.DoOp(get).(rpc.GetReply); got.Err != rpc.OK || got.Value != "after" || got.Version != 2 {
		t.Fatalf("late transfer changed the returning shard: %+v", got)
	}
}
