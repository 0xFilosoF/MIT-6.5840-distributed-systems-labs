package rsm

import (
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	"6.5840/raft1"
	"6.5840/raftapi"
	"6.5840/tester1"
)

type Op struct {
	ID  string
	Req any
}

// A server (i.e., ../server.go) that wants to replicate itself calls
// MakeRSM and must implement the StateMachine interface.  This
// interface allows the rsm package to interact with the server for
// server-specific operations: the server must implement DoOp to
// execute an operation (e.g., a Get or Put request), and
// Snapshot/Restore to snapshot and restore the server's state.
type StateMachine interface {
	DoOp(any) any
	Snapshot() []byte
	Restore([]byte)
}

type RSM struct {
	mu           sync.Mutex
	pending      map[string]chan any
	rf           raftapi.Raft
	applyCh      chan raftapi.ApplyMsg
	done         chan struct{}
	maxraftstate int // snapshot if log grows this big
	sm           StateMachine
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
//
// me is the index of the current server in servers[].
//
// Raft saves the snapshot and the remaining log together.
// The RSM should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
//
// MakeRSM() must return quickly, so it should start goroutines for
// any long-running work.
func MakeRSM(servers []*labrpc.ClientEnd, me int, persister *tester.Persister, maxraftstate int, sm StateMachine) *RSM {
	rsm := &RSM{
		pending:      make(map[string]chan any),
		maxraftstate: maxraftstate,
		applyCh:      make(chan raftapi.ApplyMsg),
		done:         make(chan struct{}),
		sm:           sm,
	}
	if snapshot := persister.ReadSnapshot(); len(snapshot) > 0 {
		sm.Restore(snapshot)
	}
	if !tester.UseRaftStateMachine {
		rsm.rf = raft.Make(servers, me, persister, rsm.applyCh)
	}
	go rsm.reader()
	return rsm
}

func (rsm *RSM) Raft() raftapi.Raft {
	return rsm.rf
}

func (rsm *RSM) reader() {
	defer close(rsm.done)
	for msg := range rsm.applyCh {
		if msg.SnapshotValid {
			rsm.sm.Restore(msg.Snapshot)
			continue
		}
		if !msg.CommandValid {
			continue
		}

		op := msg.Command.(Op)
		reply := rsm.sm.DoOp(op.Req)

		rsm.mu.Lock()
		ch := rsm.pending[op.ID]
		rsm.mu.Unlock()
		if ch != nil {
			ch <- reply
		}

		// Take the snapshot before applying the next command so its
		// contents correspond exactly to CommandIndex.
		if rsm.maxraftstate >= 0 && rsm.rf.PersistBytes() >= rsm.maxraftstate {
			if snapshot := rsm.sm.Snapshot(); len(snapshot) > 0 {
				rsm.rf.Snapshot(msg.CommandIndex, snapshot)
			}
		}
	}
}

// Submit a command to Raft, and wait for it to be committed.  It
// should return ErrWrongLeader if client should find new leader and
// try again.
func (rsm *RSM) Submit(req any) (rpc.Err, any) {
	op := Op{ID: tester.Randstring(16), Req: req}
	ch := make(chan any, 1)

	// A fast commit can reach the reader before Start returns.
	rsm.mu.Lock()
	rsm.pending[op.ID] = ch
	rsm.mu.Unlock()
	defer func() {
		rsm.mu.Lock()
		delete(rsm.pending, op.ID)
		rsm.mu.Unlock()
	}()

	_, term, leader := rsm.rf.Start(op)
	if !leader {
		return rpc.ErrWrongLeader, nil
	}

	// A new leader may overwrite this entry. While partitioned we
	// have to wait until Raft learns of the new term.
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case reply := <-ch:
			return rpc.OK, reply
		case <-rsm.done:
			return rpc.ErrWrongLeader, nil
		case <-ticker.C:
			if current, leader := rsm.rf.GetState(); !leader || current != term {
				return rpc.ErrWrongLeader, nil
			}
		}
	}
}
