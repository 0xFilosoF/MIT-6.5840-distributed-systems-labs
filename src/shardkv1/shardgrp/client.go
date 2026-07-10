package shardgrp

import (
	"sync/atomic"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
)

// Caller sends an RPC and reports whether a reply was delivered.
type Caller interface {
	Call(server, method string, args, reply any) bool
}

type Clerk struct {
	clnt    Caller
	servers []string
	leader  atomic.Int32
}

func MakeClerk(clnt Caller, servers []string) *Clerk {
	return &Clerk{clnt: clnt, servers: servers}
}

func (ck *Clerk) Leader() int {
	return int(ck.leader.Load())
}

// Try each replica once. The caller must be able to look up a new owner
// even if every server in the old group has already shut down.
func (ck *Clerk) call(method string, args, reply any, err *rpc.Err) (retried bool) {
	first := ck.Leader()
	for i := range ck.servers {
		server := (first + i) % len(ck.servers)
		*err = ""
		if ck.clnt.Call(ck.servers[server], "KVServer."+method, args, reply) && *err != rpc.ErrWrongLeader {
			ck.leader.Store(int32(server))
			return i > 0
		}
	}
	*err = rpc.ErrWrongLeader
	return true
}

func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	args := rpc.GetArgs{Key: key}
	var reply rpc.GetReply
	ck.call("Get", &args, &reply, &reply.Err)
	return reply.Value, reply.Version, reply.Err
}

func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	args := rpc.PutArgs{Key: key, Value: value, Version: version}
	var reply rpc.PutReply
	retried := ck.call("Put", &args, &reply, &reply.Err)
	if retried && (reply.Err == rpc.ErrVersion || reply.Err == rpc.ErrWrongGroup) {
		// The first attempt may have committed before its reply was lost.
		return rpc.ErrMaybe
	}
	return reply.Err
}

func (ck *Clerk) FreezeShard(s shardcfg.Tshid, num shardcfg.Tnum) ([]byte, rpc.Err) {
	args := shardrpc.FreezeShardArgs{Shard: s, Num: num}
	var reply shardrpc.FreezeShardReply
	ck.call("FreezeShard", &args, &reply, &reply.Err)
	return reply.State, reply.Err
}

func (ck *Clerk) InstallShard(s shardcfg.Tshid, state []byte, num shardcfg.Tnum) rpc.Err {
	args := shardrpc.InstallShardArgs{Shard: s, State: state, Num: num}
	var reply shardrpc.InstallShardReply
	ck.call("InstallShard", &args, &reply, &reply.Err)
	return reply.Err
}

func (ck *Clerk) DeleteShard(s shardcfg.Tshid, num shardcfg.Tnum) rpc.Err {
	args := shardrpc.DeleteShardArgs{Shard: s, Num: num}
	var reply shardrpc.DeleteShardReply
	ck.call("DeleteShard", &args, &reply, &reply.Err)
	return reply.Err
}
