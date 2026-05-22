package shardgrp

import (
	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	"6.5840/tester1"
)

type entry struct {
	Value   string
	Version rpc.Tversion
}

type shard struct {
	Num    shardcfg.Tnum // last transfer, retained even after deletion
	Frozen bool
	Data   map[string]entry // nil if this group doesn't own the shard
}

type KVServer struct {
	rsm    *rsm.RSM
	shards [shardcfg.NShards]shard
}

func newKVServer(gid tester.Tgid) *KVServer {
	kv := &KVServer{}
	if gid == shardcfg.Gid1 {
		for i := range kv.shards {
			kv.shards[i] = shard{Num: shardcfg.NumFirst, Data: make(map[string]entry)}
		}
	}
	return kv
}

func (kv *KVServer) dataFor(key string) map[string]entry {
	s := &kv.shards[shardcfg.Key2Shard(key)]
	if s.Frozen {
		return nil
	}
	return s.Data
}

// Only the RSM reader touches the shards. Check ownership when the
// command commits, since a shard can move while a request is in flight.
func (kv *KVServer) DoOp(req any) any {
	switch args := req.(type) {
	case rpc.GetArgs:
		data := kv.dataFor(args.Key)
		if data == nil {
			return rpc.GetReply{Err: rpc.ErrWrongGroup}
		}
		v, ok := data[args.Key]
		if !ok {
			return rpc.GetReply{Err: rpc.ErrNoKey}
		}
		return rpc.GetReply{Value: v.Value, Version: v.Version, Err: rpc.OK}

	case rpc.PutArgs:
		data := kv.dataFor(args.Key)
		if data == nil {
			return rpc.PutReply{Err: rpc.ErrWrongGroup}
		}
		v, ok := data[args.Key]
		if !ok && args.Version != 0 {
			return rpc.PutReply{Err: rpc.ErrNoKey}
		}
		if v.Version != args.Version {
			return rpc.PutReply{Err: rpc.ErrVersion}
		}
		data[args.Key] = entry{Value: args.Value, Version: v.Version + 1}
		return rpc.PutReply{Err: rpc.OK}

	case shardrpc.FreezeShardArgs:
		return kv.shards[args.Shard].freeze(args.Num)
	case shardrpc.InstallShardArgs:
		return shardrpc.InstallShardReply{Err: kv.shards[args.Shard].install(args.Num, args.State)}
	case shardrpc.DeleteShardArgs:
		return shardrpc.DeleteShardReply{Err: kv.shards[args.Shard].delete(args.Num)}

	default:
		panic("shardgrp: unknown operation")
	}
}

func (kv *KVServer) Snapshot() []byte {
	return labrpc.Marshall(kv.shards)
}

func (kv *KVServer) Restore(data []byte) {
	// Decode into fresh maps so a restart also drops former shards.
	var shards [shardcfg.NShards]shard
	labrpc.Unmarshall(data, &shards)
	kv.shards = shards
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = result.(rpc.GetReply)
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = result.(rpc.PutReply)
}

// Freeze the specified shard (i.e., reject future Get/Puts for this
// shard) and return the key/values stored in that shard.
func (kv *KVServer) FreezeShard(args *shardrpc.FreezeShardArgs, reply *shardrpc.FreezeShardReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = result.(shardrpc.FreezeShardReply)
}

// Install the supplied state for the specified shard.
func (kv *KVServer) InstallShard(args *shardrpc.InstallShardArgs, reply *shardrpc.InstallShardReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = result.(shardrpc.InstallShardReply)
}

// Delete the specified shard.
func (kv *KVServer) DeleteShard(args *shardrpc.DeleteShardArgs, reply *shardrpc.DeleteShardReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = result.(shardrpc.DeleteShardReply)
}

// StartShardServerGrp starts a server for shardgrp `gid`.
//
// StartShardServerGrp() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartServerShardGrp(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []any {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})
	labgob.Register(shardrpc.FreezeShardArgs{})
	labgob.Register(shardrpc.InstallShardArgs{})
	labgob.Register(shardrpc.DeleteShardArgs{})
	labgob.Register(rsm.Op{})

	kv := newKVServer(gid)
	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	return []any{kv, kv.rsm.Raft()}
}

func NewServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, grp tester.Tgid, srv int, persister *tester.Persister) []any {
	return StartServerShardGrp(ends, grp, srv, persister, tester.MaxRaftState)
}
