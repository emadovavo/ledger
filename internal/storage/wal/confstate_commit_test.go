package wal

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/proto/walmembershippb"
	etcdwal "github.com/formancehq/ledger/v3/internal/storage/wal/etcdwal"
)

func TestMembershipAndCommitShareOneWALRecord(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		torn   bool
		commit uint64
		voters []uint64
	}{
		{name: "complete", commit: 1, voters: []uint64{1}},
		{name: "torn", torn: true, voters: []uint64{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			w := newTestWALAt(t, dir)
			require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
			remove := membershipLogEntry(t, 1, raftpb.ConfChangeRemoveNode, 2)
			require.NoError(t, w.Append(hs(1, 1, 0), []*raftpb.Entry{remove}))
			require.Zero(t, w.MembershipIndex(), "appending an uncommitted entry cannot advance coverage")
			require.NoError(t, w.Append(hs(1, 1, 1), nil))
			require.NoError(t, w.Close())

			path := filepath.Join(dir, etcdWalDir, "0000000000000000-0000000000000000.wal")
			start, end := committedMembershipRecordOffsets(t, path)
			if tc.torn {
				require.NoError(t, os.Truncate(path, start+(end-start)/2))
			}

			reopened := newTestWALAt(t, dir)
			state, cs, err := reopened.InitialState()
			require.NoError(t, err)
			require.Equal(t, tc.commit, state.GetCommit())
			require.Equal(t, tc.commit, reopened.MembershipIndex())
			require.Equal(t, tc.voters, cs.GetVoters())
			entries, err := reopened.Entries(1, 2, 0)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			require.True(t, proto.Equal(remove, entries[0]), "the entry itself was written before the combined commit record")
		})
	}
}

func committedMembershipRecordOffsets(t *testing.T, path string) (int64, int64) {
	t.Helper()
	file, err := os.Open(path)
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()
	decoder := etcdwal.NewDecoder(fileutil.NewFileReader(file))
	for {
		start := decoder.LastOffset()
		var record walpb.Record
		require.NoError(t, decoder.Decode(&record))
		if record.GetType() != etcdwal.MembershipStateType {
			continue
		}
		var stateRecord walmembershippb.RaftStateRecord
		require.NoError(t, proto.Unmarshal(record.GetData(), &stateRecord))
		var state raftpb.HardState
		require.NoError(t, proto.Unmarshal(stateRecord.GetHardState(), &state))
		require.Equal(t, uint64(1), state.GetCommit())
		require.Equal(t, uint64(1), stateRecord.GetMembershipIndex())
		var cs raftpb.ConfState
		require.NoError(t, proto.Unmarshal(stateRecord.GetConfState(), &cs))
		require.Equal(t, []uint64{1}, cs.GetVoters())

		return start, decoder.LastOffset()
	}
}

func TestReplacementSnapshotPersistsCommittedMembershipSuffix(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	base := &raftpb.Snapshot{Metadata: snapshotMeta(5, 1, &raftpb.ConfState{Voters: []uint64{1, 2}})}
	removed := membershipLogEntry(t, 6, raftpb.ConfChangeRemoveNode, 2)
	later := membershipLogEntry(t, 7, raftpb.ConfChangeAddLearnerNode, 3)
	require.NoError(t, w.ApplySnapshot(base, hs(1, 1, 6), []*raftpb.Entry{removed, later}))
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	state, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(6), state.GetCommit())
	require.Equal(t, uint64(6), reopened.MembershipIndex())
	require.Equal(t, []uint64{1}, cs.GetVoters())
	require.Empty(t, cs.GetLearners(), "the replacement Ready's uncommitted suffix cannot change membership")
	entries, err := reopened.Entries(6, 8, ^uint64(0))
	require.NoError(t, err)
	require.Len(t, entries, 2)
}

func TestMembershipRecordSurvivesSegmentRotationAndLaterCommit(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	remove := membershipLogEntry(t, 1, raftpb.ConfChangeRemoveNode, 2)
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{remove}))
	require.NoError(t, w.Append(hs(1, 1, 2), []*raftpb.Entry{ent(2, 1, make([]byte, etcdwal.SegmentSizeBytes))}))
	require.Greater(t, countWALFiles(t, w.etcdWalDir), 1)
	require.NoError(t, w.Append(hs(1, 1, 3), []*raftpb.Entry{ent(3, 1, nil)}))
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	state, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(3), state.GetCommit())
	require.Equal(t, uint64(1), reopened.MembershipIndex())
	require.Equal(t, []uint64{1}, cs.GetVoters())
}

func TestLaterMembershipRecordIncludesEarlierForcedRemoval(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	add := membershipLogEntry(t, 1, raftpb.ConfChangeAddNode, 2)
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{add}))
	require.NoError(t, w.UpdateSnapshotConfState(&raftpb.ConfState{Voters: []uint64{1}}))
	learner := membershipLogEntry(t, 2, raftpb.ConfChangeAddLearnerNode, 3)
	require.NoError(t, w.Append(hs(1, 1, 2), []*raftpb.Entry{learner}))
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	state, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(2), state.GetCommit())
	require.Equal(t, uint64(2), reopened.MembershipIndex())
	require.Equal(t, []uint64{1}, cs.GetVoters())
	require.Equal(t, []uint64{3}, cs.GetLearners())
}
