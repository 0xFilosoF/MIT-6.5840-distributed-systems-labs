package shardkv

import (
	"slices"
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardctrler"
	"6.5840/shardkv1/shardgrp"
	"6.5840/tester1"
)

type Clerk struct {
	clnt *tester.Clnt
	sck  *shardctrler.ShardCtrler

	mu   sync.Mutex
	cfg  *shardcfg.ShardConfig
	rcks map[tester.Tgid]*shardgrp.Clerk
}

func MakeClerk(clnt *tester.Clnt, sck *shardctrler.ShardCtrler) kvtest.IKVClerk {
	return &Clerk{
		clnt: clnt,
		sck:  sck,
		cfg:  shardcfg.MakeShardConfig(),
		rcks: make(map[tester.Tgid]*shardgrp.Clerk),
	}
}

func (ck *Clerk) GetClerk(gid tester.Tgid) (*shardgrp.Clerk, bool) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	rck, ok := ck.rcks[gid]
	return rck, ok
}

// Don't hold the cache lock while waiting for a controller or a group.
func (ck *Clerk) refresh() {
	cfg := ck.sck.Query()
	ck.mu.Lock()
	if cfg == nil || cfg.Num <= ck.cfg.Num {
		ck.mu.Unlock()
		// A shard can be frozen before its new route is published.
		time.Sleep(20 * time.Millisecond)
		return
	}
	for gid := range ck.rcks {
		if !slices.Equal(ck.cfg.Groups[gid], cfg.Groups[gid]) {
			delete(ck.rcks, gid)
		}
	}
	ck.cfg = cfg
	ck.mu.Unlock()
}

func (ck *Clerk) group(shard shardcfg.Tshid) *shardgrp.Clerk {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	gid, servers, ok := ck.cfg.GidServers(shard)
	if !ok {
		return nil
	}
	if ck.rcks[gid] == nil {
		ck.rcks[gid] = shardgrp.MakeClerk(ck.clnt, servers)
	}
	return ck.rcks[gid]
}

func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	shard := shardcfg.Key2Shard(key)
	for ; ; ck.refresh() {
		group := ck.group(shard)
		if group == nil {
			continue
		}
		value, version, err := group.Get(key)
		if err != rpc.ErrWrongLeader && err != rpc.ErrWrongGroup {
			return value, version, err
		}
	}
}

func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	shard := shardcfg.Key2Shard(key)
	uncertain := false
	for ; ; ck.refresh() {
		group := ck.group(shard)
		if group == nil {
			continue
		}
		err := group.Put(key, value, version)
		switch err {
		case rpc.ErrWrongGroup:
			// The old group rejected the write before applying it.
		case rpc.ErrWrongLeader, rpc.ErrMaybe:
			// A successful write can move to a new group with its reply lost.
			uncertain = true
		default:
			if uncertain && err == rpc.ErrVersion {
				return rpc.ErrMaybe
			}
			return err
		}
	}
}
