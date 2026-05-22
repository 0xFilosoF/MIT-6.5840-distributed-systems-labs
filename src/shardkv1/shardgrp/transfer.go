package shardgrp

import (
	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
)

func (s *shard) freeze(num shardcfg.Tnum) shardrpc.FreezeShardReply {
	if num < s.Num || (num == s.Num && !s.Frozen) {
		// A repeated freeze after deletion must never send an empty shard.
		return shardrpc.FreezeShardReply{Num: s.Num, Err: rpc.ErrVersion}
	}
	if s.Data == nil || (s.Frozen && num != s.Num) {
		return shardrpc.FreezeShardReply{Num: s.Num, Err: rpc.ErrWrongGroup}
	}
	s.Num, s.Frozen = num, true
	// Serialize in log order, before a later command can delete the data.
	return shardrpc.FreezeShardReply{Num: num, State: labrpc.Marshall(s.Data), Err: rpc.OK}
}

func (s *shard) install(num shardcfg.Tnum, state []byte) rpc.Err {
	if num == s.Num && s.Data != nil && !s.Frozen {
		// The first installation may already have accepted new writes.
		return rpc.OK
	}
	if num <= s.Num {
		return rpc.ErrVersion
	}
	if s.Data != nil {
		return rpc.ErrWrongGroup
	}
	var data map[string]entry
	labrpc.Unmarshall(state, &data)
	*s = shard{Num: num, Data: data}
	return rpc.OK
}

func (s *shard) delete(num shardcfg.Tnum) rpc.Err {
	if num != s.Num {
		return rpc.ErrVersion
	}
	if s.Data != nil && !s.Frozen {
		return rpc.ErrWrongGroup
	}
	*s = shard{Num: num}
	return rpc.OK
}
