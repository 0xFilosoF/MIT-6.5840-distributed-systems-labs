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

const configKey = "config"

type ShardCtrler struct {
	clnt *tester.Clnt
	kvtest.IKVClerk
}

func MakeShardCtrler(clnt *tester.Clnt) *ShardCtrler {
	srv := tester.ServerName(tester.GRP0, 0)
	return &ShardCtrler{clnt: clnt, IKVClerk: kvsrv.MakeClerk(clnt, srv)}
}

// The tester calls InitController() before starting a new
// controller. In part A, this method doesn't need to do anything. In
// B and C, this method implements recovery.
func (sck *ShardCtrler) InitController() {
}

// Version zero makes a repeated initialization harmless.
func (sck *ShardCtrler) InitConfig(cfg *shardcfg.ShardConfig) {
	sck.Put(configKey, cfg.String(), 0)
}

func (sck *ShardCtrler) ChangeConfigTo(next *shardcfg.ShardConfig) {
	current := sck.Query()
	if current == nil || next.Num != current.Num+1 {
		return
	}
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
	value, _, err := sck.Get(configKey)
	if err == rpc.ErrNoKey {
		return nil
	}
	return shardcfg.FromString(value)
}
