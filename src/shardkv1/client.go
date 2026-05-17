package shardkv

import (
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
	rcks map[tester.Tgid]*shardgrp.Clerk
}

func MakeClerk(clnt *tester.Clnt, sck *shardctrler.ShardCtrler) kvtest.IKVClerk {
	return &Clerk{clnt: clnt, sck: sck, rcks: make(map[tester.Tgid]*shardgrp.Clerk)}
}

func (ck *Clerk) GetClerk(gid tester.Tgid) (*shardgrp.Clerk, bool) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	rck, ok := ck.rcks[gid]
	return rck, ok
}

func (ck *Clerk) group(key string) *shardgrp.Clerk {
	cfg := ck.sck.Query()
	gid, servers, _ := cfg.GidServers(shardcfg.Key2Shard(key))
	ck.mu.Lock()
	defer ck.mu.Unlock()
	if ck.rcks[gid] == nil {
		ck.rcks[gid] = shardgrp.MakeClerk(ck.clnt, servers)
	}
	return ck.rcks[gid]
}

func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	for {
		value, version, err := ck.group(key).Get(key)
		if err != rpc.ErrWrongLeader && err != rpc.ErrWrongGroup {
			return value, version, err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	uncertain := false
	for {
		err := ck.group(key).Put(key, value, version)
		switch err {
		case rpc.ErrWrongGroup:
			// The old group rejected the write before applying it.
		case rpc.ErrWrongLeader, rpc.ErrMaybe:
			uncertain = true
		default:
			if uncertain && err == rpc.ErrVersion {
				return rpc.ErrMaybe
			}
			return err
		}
		time.Sleep(20 * time.Millisecond)
	}
}
