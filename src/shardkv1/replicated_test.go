package shardkv

import (
	"testing"

	"6.5840/kvraft1"
	"6.5840/kvsrv1/rpc"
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
	first, second := shardcfg.Gid1, shardcfg.Gid1+1
	cfg.MakeGroupStart("shardgrp1d", nil, first, NSRV)
	cfg.MakeGroupStart("shardgrp1d", nil, second, NSRV)
	initial := shardcfg.MakeShardConfig()
	initial.JoinBalance(map[tester.Tgid][]string{first: cfg.Group(first).SrvNames()})
	admin := controller()
	admin.InitConfig(initial)

	const key = "moved"
	ck := MakeClerk(cfg.MakeClient(), controller())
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
}
