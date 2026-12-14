package admission

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestOversizedPreparedBatchPreservesIdempotency(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	request := metadataReplayRequest("frozen", "original")
	original, err := h.admission.Admit(ctx, request)
	require.NoError(t, err)
	require.Len(t, original.Logs, 1)

	largeValue := make([]byte, transport.GRPCMaxMsgSize)
	admitWithLargePreload := func(t *testing.T, request *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
		t.Helper()

		return h.admission.admit(ctx, func(ctx context.Context, caller *commonpb.CallerSnapshot) (*preparedAdmission, error) {
			prepared, err := h.admission.prepareExecutionBatch(ctx, caller, request)
			require.NoError(t, err)
			// A cold cache can add preload values while the original orders,
			// their hashes, and the number of preparation reads stay unchanged.
			// Inject the value at the builder boundary and exercise the real
			// marshaler, guard, key preload, and FSM without persisting a giant row.
			attrs := prepared.build.ExecutionPlan.GetAttributes()
			require.NotEmpty(t, attrs)
			attrs[0].Value = &raftcmdpb.AttributeValue{RawValue: largeValue}

			return prepared, nil
		}, h.admission.proposeExecutionBatch)
	}

	audit, logs := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
	replay, err := admitWithLargePreload(t, request)
	require.NoError(t, err)
	require.True(t, replay.Replayed)
	require.Len(t, replay.Logs, 1)
	require.True(t, proto.Equal(original.Logs[0], replay.Logs[0]))
	require.Len(t, h.proposals, 2, "only the original and the reduced batch entered Raft")
	reduced := h.proposals[1]
	require.NotNil(t, reduced.GetBatch().GetPlanLimitExceeded())
	require.Empty(t, reduced.GetExecutionPlan().GetAttributes())
	require.Len(t, reduced.GetExecutionPlan().GetIdempotencyKeys(), 1)
	require.Equal(t, "frozen", reduced.GetExecutionPlan().GetIdempotencyKeys()[0].GetKey())
	require.Nil(t, reduced.GetBatch().GetOrders()[0].GetTechnical())
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
	require.Equal(t, logs, h.machine.State.NextSequenceID)

	_, err = admitWithLargePreload(t, metadataReplayRequest("fresh", "original"))
	var limit *domain.ErrExecutionPlanTooLarge
	require.ErrorAs(t, err, &limit)
	require.Equal(t, "proposal bytes", limit.Unit)
	require.Greater(t, limit.Size, limit.Limit)
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
	require.Equal(t, logs, h.machine.State.NextSequenceID)

	// A fresh key refused by the fallback can still be used with a smaller plan.
	fresh, err := h.admission.Admit(ctx, metadataReplayRequest("fresh", "original"))
	require.NoError(t, err)
	require.False(t, fresh.Replayed)
	audit++

	_, err = admitWithLargePreload(t, metadataReplayRequest("frozen", "different"))
	var conflict *domain.ErrIdempotencyKeyConflict
	require.ErrorAs(t, err, &conflict)
	require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
}

func TestPreparationReadLimitPreservesTransactionPrologue(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	// Each variable is a separate logical read of the same covered key.
	var source strings.Builder
	source.WriteString("vars {\n")
	for i := range (16 << 10) + 1 {
		fmt.Fprintf(&source, "  monetary $read%d = balance(@alice, USD/2)\n", i)
	}
	source.WriteString("}\nsend $read0 (source = @world destination = @merchant)")
	payload := &servicepb.CreateTransactionPayload{Script: &commonpb.Script{Plain: source.String()}}

	fresh := numscriptReplayBatch("fresh", skipReplayCreate("unclaimed", false, payload.CloneVT()))
	audit := h.machine.State.NextAuditSequenceID
	for range 2 {
		_, err := h.admission.Admit(ctx, fresh)
		var limit *domain.ErrExecutionPlanTooLarge
		require.ErrorAs(t, err, &limit)
		require.Equal(t, 16<<10, limit.Limit)
		require.Equal(t, limit.Limit+1, limit.Size)
		journal := lastProposedOrder(t, h).GetTechnical().GetPreparationReadJournal()
		require.Equal(t, raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED, journal.GetOutcome())
		require.Empty(t, journal.GetReads())
		require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
	}

	_, err := h.admission.Admit(ctx, numscriptReplayBatch("", skipReplayCreate("claimed", false, skipReplayPosting("world", "alice"))))
	require.NoError(t, err)
	_, err = h.admission.Admit(ctx, numscriptReplayBatch("conflict", skipReplayCreate("claimed", false, payload.CloneVT())))
	var conflict *domain.ErrTransactionReferenceConflict
	require.ErrorAs(t, err, &conflict)

	skipped := numscriptReplayBatch("skipped", skipReplayCreate("claimed", true, payload.CloneVT()),
		skipReplayCreate("after-skip", false, skipReplayPosting("world", "alice")))
	result, err := h.admission.Admit(ctx, skipped)
	require.NoError(t, err)
	require.Len(t, result.Logs, 2)
	replay, err := h.admission.Admit(ctx, skipped)
	require.NoError(t, err)
	require.True(t, replay.Replayed)

	// A concurrently deleted ledger reaches its ordinary prologue before the
	// transmitted budget failure. Admission has already prepared the script.
	_, err = h.admission.Admit(ctx, numscriptReplayBatch("", &servicepb.Request{
		Type: &servicepb.Request_DeleteLedger{DeleteLedger: &servicepb.DeleteLedgerRequest{Name: numscriptReplayLedger}},
	}))
	require.NoError(t, err)
	_, err = h.admission.Admit(ctx, numscriptReplayBatch("deleted", skipReplayCreate("deleted", false, payload)))
	var deleted *domain.ErrLedgerDeleted
	require.ErrorAs(t, err, &deleted)
	require.Equal(t, raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED, lastProposedOrder(t, h).GetTechnical().GetPreparationReadJournal().GetOutcome())
}
