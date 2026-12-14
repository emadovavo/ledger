//go:build e2e

package cluster

import (
	"path/filepath"
	"time"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	raftwal "github.com/formancehq/ledger/v3/internal/storage/wal"
	"github.com/formancehq/ledger/v3/pkg/testserver"
	"github.com/formancehq/ledger/v3/tests/e2e/testutil"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
)

var _ = Describe("Forced removal replication", func() {
	It("replicates the removed incarnation to a survivor through the retained Raft log", func() {
		// Keep the survivor's log available and disable the maintenance
		// trigger that could otherwise converge through a newer snapshot.
		maintenance := testserver.WithMaintenanceInterval(time.Hour)
		ctx, servers, _, leader := testutil.SetupMultiNodeCluster(3,
			testutil.WithNodeInstruments(0, maintenance),
			testutil.WithNodeInstruments(1, maintenance),
			testutil.WithNodeInstruments(2, maintenance),
		)
		source := servers[*leader-1]
		survivor := servers[*leader%3]
		target := servers[(*leader+1)%3]
		instance, err := raftwal.ReadInstanceID(target.WalDir)
		Expect(err).To(Succeed())
		Expect(instance).To(HaveLen(membership.InstanceIDLen))

		snapshotter, err := raftwal.NewSnapshotter(filepath.Join(survivor.WalDir, "snap"), logging.FromContext(ctx))
		Expect(err).To(Succeed())
		DeferCleanup(snapshotter.Close)
		var priorIndex uint64
		Eventually(func(g Gomega) {
			snap, err := snapshotter.Load()
			g.Expect(err).To(Succeed())
			g.Expect(snap.GetMetadata().GetConfState().GetVoters()).To(ContainElement(target.NodeID))
			priorIndex = snap.GetMetadata().GetIndex()
		}).WithTimeout(20 * time.Second).Should(Succeed())

		testutil.StopNode(ctx, target)
		_, err = source.ClusterClient.RemoveNode(ctx, &clusterpb.RemoveNodeRequest{NodeId: target.NodeID, Force: true})
		Expect(err).To(Succeed())

		Eventually(func(g Gomega) {
			snap, err := snapshotter.Load()
			g.Expect(err).To(Succeed())
			g.Expect(snap.GetMetadata().GetConfState().GetVoters()).To(ConsistOf(source.NodeID, survivor.NodeID))
			g.Expect(snap.GetMetadata().GetIndex()).To(Equal(priorIndex))
		}).WithTimeout(20 * time.Second).Should(Succeed())

		testutil.StopNode(ctx, survivor)
		log, err := raftwal.New(survivor.WalDir, logging.FromContext(ctx), noop.Meter{})
		Expect(err).To(Succeed())
		DeferCleanup(log.Close)
		hard, cs, err := log.InitialState()
		Expect(err).To(Succeed())
		Expect(cs.GetVoters()).To(ConsistOf(source.NodeID, survivor.NodeID))
		entries, err := log.Entries(priorIndex+1, hard.GetCommit()+1, ^uint64(0))
		Expect(err).To(Succeed())
		var matches int
		for _, entry := range entries {
			change, ok, err := membership.UnmarshalConfChangeV2(entry)
			Expect(err).To(Succeed())
			if !ok {
				continue
			}
			for _, single := range change.GetChanges() {
				if single.GetType() == raftpb.ConfChangeRemoveNode && single.GetNodeId() == target.NodeID {
					payload, err := membership.UnmarshalConfChangeContext(change.GetContext())
					Expect(err).To(Succeed())
					Expect(payload.InstanceID).To(Equal(instance))
					matches++
				}
			}
		}
		Expect(matches).To(Equal(1))
	})
})
