package shardkv

import (
	"testing"

	"6.5840/kvraft1"
	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardctrler"
	"6.5840/tester1"
)

func TestReplicatedConfig5D(t *testing.T) {
	cfg := tester.MakeConfig(t, NSRV, true, "kvraft1d", nil)
	defer cfg.Cleanup()
	tester.AnnotateTest(t.Name(), NSRV)
	cfg.Begin("Test (5D): move shards with the configuration leader down")
	defer cfg.End()

	store := cfg.Group(tester.GRP0)
	controller := func() *shardctrler.ShardCtrler {
		return shardctrler.MakeReplicatedShardCtrler(cfg.MakeClient(), store.SrvNames())
	}
	client := func() kvtest.IKVClerk {
		clnt := cfg.MakeClient()
		return &kvtest.TestClerk{IKVClerk: MakeClerk(clnt, controller()), Clnt: clnt, Cfg: cfg}
	}
	first, second := shardcfg.Gid1, shardcfg.Gid1+1
	cfg.MakeGroupStart("shardgrp1d", nil, first, NSRV)
	cfg.MakeGroupStart("shardgrp1d", nil, second, NSRV)
	initial := shardcfg.MakeShardConfig()
	initial.JoinBalance(map[tester.Tgid][]string{first: cfg.Group(first).SrvNames()})
	admin := controller()
	admin.InitConfig(initial)

	const key = "moved"
	ck := client()
	if err := ck.Put(key, "before", 0); err != rpc.OK {
		t.Fatal(err)
	}
	// Shut down the peer that acknowledged initialization. A fresh
	// controller must read and update the routes with just a majority.
	leader := admin.IKVClerk.(*kvraft.Clerk).Leader()
	store.ShutdownServer(leader)
	replacement := controller()
	next := replacement.Query()
	if next.String() != initial.String() {
		t.Fatalf("lost initial configuration after leader failure: %v", next)
	}
	next.JoinBalance(map[tester.Tgid][]string{second: cfg.Group(second).SrvNames()})
	replacement.ChangeConfigTo(next)
	got := controller().Query()
	if got.String() != next.String() || got.Shards[shardcfg.Key2Shard(key)] != second {
		t.Fatalf("configuration update failed with leader down: %v", got)
	}
	if value, version, err := ck.Get(key); err != rpc.OK || value != "before" || version != 1 {
		t.Fatalf("key after transfer: %q, %d, %v", value, version, err)
	}
	if err := ck.Put(key, "after", 1); err != rpc.OK {
		t.Fatal(err)
	}

	// Bring back the old peer. On the way back to the first group, lose
	// the current configuration leader between the two versioned Puts.
	if err := store.StartServer(leader); err != nil {
		t.Fatal(err)
	}
	store.ConnectOne(leader)
	back := next.Copy()
	back.LeaveBalance([]tester.Tgid{second})
	writer := replacement.IKVClerk.(*kvraft.Clerk)
	pause := &pauseBeforePublish{IKVClerk: writer, resume: func() {
		store.ShutdownServer(writer.Leader())
		recovering := controller()
		recovering.InitController()
		if got := recovering.Query(); got.String() != back.String() {
			t.Fatalf("lost pending configuration on failover: %v", got)
		}
	}}
	replacement.IKVClerk = pause
	replacement.ChangeConfigTo(back)
	if pause.writes != 2 {
		t.Fatalf("expected a proposal and publication, got %d writes", pause.writes)
	}
	if value, version, err := client().Get(key); err != rpc.OK || value != "after" || version != 2 {
		t.Fatalf("key after recovery: %q, %d, %v", value, version, err)
	}
}
