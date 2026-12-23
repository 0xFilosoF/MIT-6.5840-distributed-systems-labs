package shardctrler

import (
	"sync/atomic"
	"time"

	"6.5840/kvraft1"
	"6.5840/kvsrv1"
	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"
	"6.5840/tester1"
)

const (
	configKey = "config"
	nextKey   = "next"
)

type ShardCtrler struct {
	clnt *tester.Clnt
	kvtest.IKVClerk
	superseded atomic.Bool
}

func MakeShardCtrler(clnt *tester.Clnt) *ShardCtrler {
	srv := tester.ServerName(tester.GRP0, 0)
	return &ShardCtrler{clnt: clnt, IKVClerk: kvsrv.MakeClerk(clnt, srv)}
}

// MakeReplicatedShardCtrler stores both configurations in a dedicated
// KV Raft group. All controllers and clerks must use the same group.
func MakeReplicatedShardCtrler(clnt *tester.Clnt, servers []string) *ShardCtrler {
	return &ShardCtrler{clnt: clnt, IKVClerk: kvraft.MakeClerk(clnt, servers)}
}

// Complete an interrupted change before accepting a new proposal.
func (sck *ShardCtrler) InitController() {
	sck.superseded.Store(false)
	// Read the proposal first. If another controller has since published
	// it (or a later one), there is no work left for this recovery.
	next := sck.readConfig(nextKey)
	if next == nil {
		return
	}
	current := sck.Query()
	if current != nil && next.Num == current.Num+1 {
		sck.finish(current, next)
	}
}

// Both keys start at version one and advance once per configuration.
// Publish the first route only after the next key is initialized.
func (sck *ShardCtrler) InitConfig(cfg *shardcfg.ShardConfig) {
	sck.Put(nextKey, cfg.String(), 0)
	sck.Put(configKey, cfg.String(), 0)
}

func (sck *ShardCtrler) ChangeConfigTo(next *shardcfg.ShardConfig) {
	if sck.superseded.Load() {
		return
	}
	current := sck.Query()
	if current == nil || next.Num != current.Num+1 {
		return
	}
	// Only the winning proposal can start moving shards.
	if !sck.advance(nextKey, next) {
		return
	}
	if !sck.finish(current, next) {
		// Another controller took over our change. Stop this controller's
		// join/leave loop until it is explicitly initialized again.
		sck.superseded.Store(true)
	}
}

// Each configuration number gets one successful Put per key. A lost
// reply requires checking which of the competing proposals actually won.
func (sck *ShardCtrler) advance(key string, next *shardcfg.ShardConfig) bool {
	value := next.String()
	err := sck.Put(key, value, rpc.Tversion(next.Num-1))
	if err == rpc.ErrMaybe {
		stored, _, err := sck.Get(key)
		return err == rpc.OK && stored == value
	}
	return err == rpc.OK
}

func (sck *ShardCtrler) finish(current, next *shardcfg.ShardConfig) bool {
	for i, src := range current.Shards {
		dst := next.Shards[i]
		if src == dst {
			continue
		}
		from := shardgrp.MakeClerk(sck.clnt, current.Groups[src])
		to := shardgrp.MakeClerk(sck.clnt, next.Groups[dst])
		if !sck.move(shardcfg.Tshid(i), next.Num, from, to) {
			return false
		}
	}
	// Until every shard is installed the old configuration still routes
	// all the keys that aren't moving.
	return sck.advance(configKey, next)
}

func (sck *ShardCtrler) move(id shardcfg.Tshid, num shardcfg.Tnum, from, to *shardgrp.Clerk) bool {
	var state []byte
	err := sck.retry(num, func() rpc.Err {
		var err rpc.Err
		state, err = from.FreezeShard(id, num)
		return err
	})
	if err == rpc.ErrVersion {
		// Deletion follows installation. A previous controller already
		// finished this shard. Continue only while the change is pending.
		return sck.Query().Num < num
	}
	if err != rpc.OK {
		return false
	}
	err = sck.retry(num, func() rpc.Err {
		return to.InstallShard(id, state, num)
	})
	if err != rpc.OK {
		return false
	}
	return sck.retry(num, func() rpc.Err {
		return from.DeleteShard(id, num)
	}) == rpc.OK
}

func (sck *ShardCtrler) retry(num shardcfg.Tnum, call func() rpc.Err) rpc.Err {
	for {
		err := call()
		if err != rpc.ErrWrongLeader || sck.Query().Num >= num {
			return err
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// Query returns an independent copy of the last published configuration.
func (sck *ShardCtrler) Query() *shardcfg.ShardConfig {
	return sck.readConfig(configKey)
}

func (sck *ShardCtrler) readConfig(key string) *shardcfg.ShardConfig {
	value, _, err := sck.Get(key)
	if err == rpc.ErrNoKey {
		return nil
	}
	return shardcfg.FromString(value)
}
