package raft

import (
	"testing"

	"6.5840/raftapi"
	"6.5840/tester1"
)

func TestDelayedSnapshot(t *testing.T) {
	// A follower caught up via AppendEntries while the snapshot was in flight.
	rf := &Raft{
		persister: tester.MakePersister(),
		applyCh:   make(chan raftapi.ApplyMsg, 1),
		logs: []Entry{
			{},
			{CommandIndex: 1, CommandTerm: 1},
			{CommandIndex: 2, CommandTerm: 1},
		},
		currentTerm: 1,
		commitIndex: 2,
		lastApplied: 2,
	}
	args := InstallSnapshotArgs{Term: 1, LastIncludedIndex: 1, LastIncludedTerm: 1, Done: true}
	rf.InstallSnapshot(&args, &InstallSnapshotReply{})

	if rf.commitIndex != 2 || rf.lastApplied != 2 || len(rf.applyCh) != 0 {
		t.Fatalf("delayed snapshot moved commit to %d, applied to %d, queued %d messages",
			rf.commitIndex, rf.lastApplied, len(rf.applyCh))
	}
}

func TestAppendAfterCompaction(t *testing.T) {
	rf := &Raft{
		currentTerm:       2,
		logs:              []Entry{{CommandIndex: 5, CommandTerm: 1}},
		lastIncludedIndex: 5,
		lastIncludedTerm:  1,
		commitIndex:       5,
		lastApplied:       5,
	}
	// A stale nextIndex points into the prefix this follower discarded.
	args := AppendEntriesArgs{Term: 2, PrevLogIndex: 3, PrevLogTerm: 1}
	var reply AppendEntriesReply
	rf.AppendEntries(&args, &reply)
	if reply.Success || reply.ConflictEntryIndex != 6 {
		t.Fatalf("expected the next append at index 6, got %+v", reply)
	}
}
