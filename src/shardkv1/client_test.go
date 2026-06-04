package shardkv

import (
	"testing"

	"6.5840/kvsrv1/rpc"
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
