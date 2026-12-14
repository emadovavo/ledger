package node

import (
	"context"
	"errors"
	"fmt"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
)

// ErrForceRemovalReplicationPending lets a fresh incarnation retry admission
// once the former incarnation's forced removal has been logged and applied.
var ErrForceRemovalReplicationPending = errors.New("the previous incarnation's forced removal is still pending replication")

// ReplicateForcedRemovals submits at most one logged removal per pass. The
// emergency operation decides recovery locally. Its durable marker keeps
// retries independent of the force RPC and of this worker's lifetime.
func (node *Node) ReplicateForcedRemovals(ctx context.Context) error {
	if !node.IsLeader() {
		return nil
	}
	pending, err := node.membership.PeerStore().PendingForceRemovals()
	if err != nil {
		return fmt.Errorf("loading pending forced removals: %w", err)
	}
	if len(pending) == 0 {
		return nil
	}
	term := node.lastObservedTerm.Load()
	if _, err := node.ReadIndexAndWait(ctx); err != nil {
		return err
	}

	return node.execClusterCommand(ctx, false, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Emergency scans and other membership calls dispatch to this same
		// loop. Skip a busy coordinator instead of blocking the loop.
		if !node.confChangeMu.TryLock() {
			return nil
		}
		defer node.confChangeMu.Unlock()

		status := node.rawNode.Status()
		if status.RaftState != raft.StateLeader || status.GetTerm() != term || !node.isLeaderReady() {
			return ErrNotLeader
		}
		if node.drainActiveOrPending() {
			return nil
		}

		for _, removal := range pending {
			// A fresh incarnation may have been added by an older leader.
			// Never log a removal by node ID while any incarnation is active.
			if _, present := status.Progress[removal.NodeID]; present {
				continue
			}
			stillPending, err := node.membership.PeerStore().HasPendingForceRemoval(removal.NodeID, removal.InstanceID)
			if err != nil {
				return err
			}
			if !stillPending {
				continue
			}
			payload, err := membership.MarshalConfChangeContext(membership.ConfChangeContext{InstanceID: removal.InstanceID})
			if err != nil {
				return err
			}

			return node.proposeConfChange(&raftpb.ConfChangeV2{
				Changes: []*raftpb.ConfChangeSingle{{
					Type: new(raftpb.ConfChangeRemoveNode), NodeId: new(removal.NodeID),
				}},
				Context: payload,
			})
		}

		return nil
	})
}
