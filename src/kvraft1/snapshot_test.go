package kvraft

import (
	"testing"

	"6.5840/kvsrv1/rpc"
)

func TestSnapshotPreservesVersion(t *testing.T) {
	kv := &KVServer{kv: make(map[string]data)}
	put := rpc.PutArgs{Key: "k", Value: "first"}
	kv.DoOp(put)
	put.Value, put.Version = "second", 1
	kv.DoOp(put)

	restored := &KVServer{}
	restored.Restore(kv.Snapshot())

	// The second Put succeeded, but its reply was lost before the restart.
	if reply := restored.DoOp(put).(rpc.PutReply); reply.Err != rpc.ErrVersion {
		t.Fatalf("replayed Put returned %v", reply.Err)
	}
	got := restored.DoOp(rpc.GetArgs{Key: "k"}).(rpc.GetReply)
	if got.Err != rpc.OK || got.Value != "second" || got.Version != 2 {
		t.Fatalf("unexpected value after restore and retry: %+v", got)
	}
}
