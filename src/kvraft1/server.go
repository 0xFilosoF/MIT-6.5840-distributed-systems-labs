package kvraft

import (
	"bytes"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/tester1"
)

type data struct {
	Value   string
	Version rpc.Tversion
}

type KVServer struct {
	rsm *rsm.RSM
	kv  map[string]data
}

// Only the RSM reader accesses the database, in Raft log order.
func (kv *KVServer) DoOp(req any) any {
	switch args := req.(type) {
	case rpc.GetArgs:
		v, ok := kv.kv[args.Key]
		if !ok {
			return rpc.GetReply{Err: rpc.ErrNoKey}
		}
		return rpc.GetReply{Value: v.Value, Version: v.Version, Err: rpc.OK}

	case rpc.PutArgs:
		v, ok := kv.kv[args.Key]
		if !ok && args.Version != 0 {
			return rpc.PutReply{Err: rpc.ErrNoKey}
		}
		if v.Version != args.Version {
			return rpc.PutReply{Err: rpc.ErrVersion}
		}
		kv.kv[args.Key] = data{Value: args.Value, Version: v.Version + 1}
		return rpc.PutReply{Err: rpc.OK}

	default:
		panic("kvraft: unknown operation")
	}
}

func (kv *KVServer) Snapshot() []byte {
	var buf bytes.Buffer
	if err := labgob.NewEncoder(&buf).Encode(kv.kv); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (kv *KVServer) Restore(snapshot []byte) {
	// Decoding into the old map would retain keys absent from the snapshot.
	var state map[string]data
	if err := labgob.NewDecoder(bytes.NewReader(snapshot)).Decode(&state); err != nil {
		panic(err)
	}
	kv.kv = state
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	err, rep := kv.rsm.Submit(*args)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = rep.(rpc.GetReply)
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	err, rep := kv.rsm.Submit(*args)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = rep.(rpc.PutReply)
}

// StartKVServer() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []any {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rsm.Op{})
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})

	kv := &KVServer{kv: make(map[string]data)}
	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	return []any{kv, kv.rsm.Raft()}
}

func NewServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, grp tester.Tgid, srv int, persister *tester.Persister) []any {
	return StartKVServer(ends, Gid, srv, persister, tester.MaxRaftState)
}
