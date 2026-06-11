package shardctrler

import (
	"time"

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
}

func MakeShardCtrler(clnt *tester.Clnt) *ShardCtrler {
	srv := tester.ServerName(tester.GRP0, 0)
	return &ShardCtrler{clnt: clnt, IKVClerk: kvsrv.MakeClerk(clnt, srv)}
}

// Complete an interrupted change before accepting a new proposal.
func (sck *ShardCtrler) InitController() {
	current := sck.Query()
	if current == nil {
		return
	}
	next := sck.readConfig(nextKey)
	if next.Num == current.Num+1 {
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
	current := sck.Query()
	if current == nil || next.Num != current.Num+1 {
		return
	}
	// Record the destination before freezing any shard. A replacement
	// controller can now repeat the transfers from the beginning.
	err := sck.Put(nextKey, next.String(), rpc.Tversion(current.Num))
	if err != rpc.OK {
		if err != rpc.ErrMaybe || sck.readConfig(nextKey).String() != next.String() {
			return
		}
	}
	sck.finish(current, next)
}

func (sck *ShardCtrler) finish(current, next *shardcfg.ShardConfig) {
	for i, src := range current.Shards {
		dst := next.Shards[i]
		if src == dst {
			continue
		}
		from := shardgrp.MakeClerk(sck.clnt, current.Groups[src])
		to := shardgrp.MakeClerk(sck.clnt, next.Groups[dst])
		if !sck.move(shardcfg.Tshid(i), next.Num, from, to) {
			return
		}
	}
	// Until every shard is installed the old configuration still routes
	// all the keys that aren't moving.
	sck.Put(configKey, next.String(), rpc.Tversion(current.Num))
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
		// finished this shard, so there is no state left to copy.
		return true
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
		if err := call(); err != rpc.ErrWrongLeader {
			return err
		}
		// A group may have left while its servers were unreachable.
		time.Sleep(25 * time.Millisecond)
		if sck.Query().Num >= num {
			return rpc.ErrVersion
		}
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
