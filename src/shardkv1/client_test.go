package shardkv

import (
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardgrp"
	"6.5840/tester1"
)

func TestPutAfterOwnerExits(t *testing.T) {
	ts := MakeTest(t, "Test (5A): cached route to a departed group", true)
	defer ts.Cleanup()
	first := ts.setupKVService()
	sck := ts.ShardCtrler()
	ck := MakeClerk(ts.Config.MakeClient(), ts.makeShardCtrler()).(*Clerk)
	const key = "moving"
	if err := ck.Put(key, "first", 0); err != rpc.OK {
		t.Fatalf("initial write: %v", err)
	}

	// Keep the clerk idle until its cached group is no longer reachable.
	second := ts.newGid()
	if !ts.joinGroups(sck, []tester.Tgid{second}) || !ts.leaveGroups(sck, []tester.Tgid{first}) {
		t.Fatal("could not replace initial group")
	}
	if err := ck.Put(key, "second", 1); err != rpc.OK {
		t.Fatalf("write through stale route: %v", err)
	}
	if _, ok := ck.GetClerk(first); ok {
		t.Fatal("clerk retained departed group")
	}
	if err := ck.Put(key, "stale", 1); err != rpc.ErrVersion {
		t.Fatalf("stale write at new owner: %v", err)
	}
	ts.CheckGet(ck, key, "second", 2)
}

type losePutReply struct {
	*tester.Clnt
	afterCommit func()
}

func (c *losePutReply) Call(server, method string, args, reply any) bool {
	ok := c.Clnt.Call(server, method, args, reply)
	if ok && method == "KVServer.Put" && reply.(*rpc.PutReply).Err == rpc.OK {
		c.afterCommit()
		*reply.(*rpc.PutReply) = rpc.PutReply{}
		return false
	}
	return ok
}

func TestLostPutReplyDuringMove(t *testing.T) {
	ts := MakeTest(t, "Test (5C): move a shard after losing a Put reply", true)
	defer ts.Cleanup()
	first := ts.setupKVService()
	ck := MakeClerk(ts.Config.MakeClient(), ts.makeShardCtrler()).(*Clerk)
	ck.refresh()

	// Deliver the write to the real group. Move the shard before letting
	// the clerk learn that the reply was lost.
	transport := &losePutReply{Clnt: ck.clnt, afterCommit: func() {
		if !ts.joinGroups(ts.ShardCtrler(), []tester.Tgid{ts.newGid()}) {
			t.Fatal("join failed")
		}
	}}
	ck.rcks[first] = shardgrp.MakeClerk(transport, ts.Group(first).SrvNames())
	if err := ck.Put("moved", "value", 0); err != rpc.ErrMaybe {
		t.Fatalf("ambiguous write returned %v", err)
	}
	ts.CheckGet(ck, "moved", "value", 1)
}
