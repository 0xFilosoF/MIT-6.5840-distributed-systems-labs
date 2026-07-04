package shardkv

import (
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/tester1"
)

// Stop between the two controller writes, after all source deletions
// but before the new routes become visible. No timing assumptions needed.
type pauseBeforePublish struct {
	kvtest.IKVClerk
	writes int
	resume func()
}

func (p *pauseBeforePublish) Put(key, value string, version rpc.Tversion) rpc.Err {
	p.writes++
	if p.writes == 2 {
		p.resume()
	}
	return p.IKVClerk.Put(key, value, version)
}

func TestRecoveryBeforePublication(t *testing.T) {
	ts := MakeTest(t, "Test (5B): recover after source deletion", true)
	defer ts.Cleanup()
	first := ts.setupKVService()
	second := ts.newGid()
	ts.Config.MakeGroupStart("shardgrp1d", nil, second, NSRV)

	ck := ts.MakeClerk()
	const key = "moved"
	if err := ck.Put(key, "before", 0); err != rpc.OK {
		t.Fatal(err)
	}
	old := ts.makeShardCtrler()
	old.IKVClerk = &pauseBeforePublish{IKVClerk: old.IKVClerk, resume: func() {
		replacement := ts.makeShardCtrler()
		if cfg := replacement.Query(); cfg.IsMember(second) {
			t.Fatal("unpublished configuration visible to clients")
		}
		replacement.InitController()
		if cfg := replacement.Query(); cfg.Shards[shardcfg.Key2Shard(key)] != second {
			t.Fatalf("recovery failed to publish the transfer: %v", cfg)
		}
		ts.CheckGet(ck, key, "before", 1)
		if err := ck.Put(key, "after", 1); err != rpc.OK {
			t.Fatal(err)
		}
		// Complete another change before the old controller wakes up.
		ts.leave(replacement, second)
	}}
	ts.join(old, second, ts.Group(second).SrvNames())
	if cfg := old.Query(); cfg.Num != 3 || cfg.Shards[shardcfg.Key2Shard(key)] != first {
		t.Fatalf("delayed publication changed the current configuration: %v", cfg)
	}
	// A controller that lost its own publication must stop its old
	// join/leave loop, even if it reads a fresh configuration.
	ts.join(old, second, ts.Group(second).SrvNames())
	if cfg := old.Query(); cfg.Num != 3 {
		t.Fatalf("superseded controller started a new change: %v", cfg)
	}
	ts.CheckGet(ck, key, "after", 2)

	old.InitController()
	ts.join(old, second, ts.Group(second).SrvNames())
	if cfg := old.Query(); cfg.Num != 4 || !cfg.IsMember(second) {
		t.Fatalf("reinitialized controller could not join: %v", cfg)
	}
	ts.CheckGet(ck, key, "after", 2)
}

// Model the two outcomes of a lost proposal reply. The store has either
// accepted our proposal or accepted a different one at the same version.
type lostProposalReply struct {
	kvtest.IKVClerk
	winner *shardcfg.ShardConfig
}

func (s *lostProposalReply) Put(key, value string, version rpc.Tversion) rpc.Err {
	if s.winner == nil {
		return s.IKVClerk.Put(key, value, version)
	}
	winner := s.winner
	s.winner = nil
	if err := s.IKVClerk.Put(key, winner.String(), version); err != rpc.OK {
		return err
	}
	return rpc.ErrMaybe
}

func TestAmbiguousProposal(t *testing.T) {
	ts := MakeTest(t, "Test (5C): lost proposal reply", true)
	defer ts.Cleanup()
	ts.setupKVService()
	ck := ts.MakeClerk()
	if err := ck.Put("moved", "value", 0); err != rpc.OK {
		t.Fatal(err)
	}
	sck := ts.makeShardCtrler()
	base := sck.Query()
	proposal := func(gid tester.Tgid) *shardcfg.ShardConfig {
		ts.Config.MakeGroupStart("shardgrp1d", nil, gid, NSRV)
		cfg := base.Copy()
		cfg.JoinBalance(map[tester.Tgid][]string{gid: ts.Group(gid).SrvNames()})
		return cfg
	}
	ours := proposal(ts.newGid())
	otherGID := ts.newGid()
	other := proposal(otherGID)
	store := &lostProposalReply{IKVClerk: sck.IKVClerk, winner: other}
	sck.IKVClerk = store
	sck.ChangeConfigTo(ours)
	if cfg := sck.Query(); cfg.Num != base.Num {
		t.Fatalf("losing controller published routes: %v", cfg)
	}
	replacement := ts.makeShardCtrler()
	replacement.InitController()
	if cfg := replacement.Query(); cfg.String() != other.String() {
		t.Fatalf("recovered the wrong proposal: %v", cfg)
	}
	ts.CheckGet(ck, "moved", "value", 1)

	// This time our proposal won. It must finish without another recovery.
	next := other.Copy()
	next.LeaveBalance([]tester.Tgid{otherGID})
	store.winner = next
	sck.ChangeConfigTo(next)
	if cfg := sck.Query(); cfg.String() != next.String() {
		t.Fatalf("winning controller failed to publish routes: %v", cfg)
	}
	ts.CheckGet(ck, "moved", "value", 1)
}
