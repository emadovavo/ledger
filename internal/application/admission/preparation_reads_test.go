package admission

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestPreparationReadJournalApply(t *testing.T) {
	t.Parallel()

	const ledger = "metadata-replay"
	const script = `vars {
  account $src = meta(@config, "payout_account")
  monetary $first = balance($src, USD/2)
  monetary $second = balance($src, USD/2)
}
send $first (source = @world destination = @merchant)
send $second (source = @world destination = @merchant)`

	for _, changedInput := range []string{"library pointer", "script metadata"} {
		t.Run(changedInput, func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(t.Context())
			capability := uint32(capabilities.PreparationReadJournal)
			apply := func(action *servicepb.LedgerAction) *servicepb.Request {
				return &servicepb.Request{Type: &servicepb.Request_Apply{
					Apply: &servicepb.LedgerApplyRequest{Ledger: ledger, Action: action},
				}}
			}
			deposit := func(account string, amount uint64) *servicepb.Request {
				return apply(&servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
					CreateTransaction: &servicepb.CreateTransactionPayload{Postings: []*commonpb.Posting{{
						Source: "world", Destination: account, Asset: "USD/2", Amount: commonpb.NewUint256FromUint64(amount),
					}}},
				}})
			}
			save := &servicepb.Request{Type: &servicepb.Request_SaveNumscript{
				SaveNumscript: &servicepb.SaveNumscriptRequest{Ledger: ledger, Name: "payout", Content: script, Version: "1.0.0"},
			}}
			setMetadata := apply(&servicepb.LedgerAction{Data: &servicepb.LedgerAction_AddMetadata{
				AddMetadata: &commonpb.SaveMetadataCommand{
					Target:   &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: "config"}}},
					Metadata: map[string]*commonpb.MetadataValue{"payout_account": commonpb.NewStringValue("treasury")},
				},
			}})
			_, err := h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", deposit("treasury", 100), deposit("reserve", 200), setMetadata, save))
			require.NoError(t, err)

			execute := apply(&servicepb.LedgerAction{Data: &servicepb.LedgerAction_ExecuteNumscript{
				ExecuteNumscript: &servicepb.ExecuteNumscriptPayload{
					ScriptReference: &servicepb.ScriptReference{Name: "payout", Version: "latest"},
				},
			}})
			legacyReq := servicepb.UnsignedApplyRequest("before-activation", execute)
			_, err = h.admission.Admit(ctx, legacyReq)
			require.NoError(t, err)
			legacy := h.proposals[len(h.proposals)-1]
			require.Empty(t, legacy.GetRequiredCapabilities())
			require.NotEmpty(t, legacy.GetBatch().GetOrders()[0].GetTechnical().GetInputCheckpoints())

			control := &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_CapabilityActivation{
				CapabilityActivation: &commonpb.CapabilityActivation{Id: capability, Active: true},
			}}
			require.NoError(t, h.apply(control).Error)

			// A historical proposal still runs its checkpoint path after activation.
			unmarked := legacy.CloneVT()
			unmarked.Idempotency = nil
			unmarked.PredictedIndex = 0
			require.NoError(t, h.apply(unmarked).Error)

			sequence := h.machine.State.NextAuditSequenceID
			_, err = h.admission.Admit(ctx, legacyReq)
			require.NoError(t, err)
			require.Equal(t, sequence, h.machine.State.NextAuditSequenceID, "a journal-bearing retry replays the pre-activation outcome")

			req := servicepb.UnsignedApplyRequest("after-activation", execute)
			h.beforeApply = func(_ *raftcmdpb.Proposal) {
				h.beforeApply = nil
				batch := h.admission.store.OpenWriteSession()
				gen := byte(h.machine.Registry.Cache.CurrentGeneration())
				if changedInput == "library pointer" {
					versionKey := domain.NumscriptVersionKey{LedgerName: ledger, Name: "payout"}
					contentKey := domain.NumscriptEntryKey{LedgerName: ledger, Name: "payout", Version: "2.0.0"}
					_, _, putErr := h.machine.Registry.NumscriptContents.PutWithCache(batch, gen, contentKey.Bytes(),
						&commonpb.NumscriptInfo{Name: "payout", Version: "2.0.0", Content: script})
					require.NoError(t, putErr)
					_, _, putErr = h.machine.Registry.NumscriptVersions.PutWithCache(batch, gen, versionKey.Bytes(), &commonpb.NumscriptVersionValue{Version: "2.0.0"})
					require.NoError(t, putErr)
				} else {
					key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: "config"}, Key: "payout_account"}
					_, _, putErr := h.machine.Registry.AccountMetadata.PutWithCache(batch, gen, key.Bytes(), commonpb.NewStringValue("reserve"))
					require.NoError(t, putErr)
				}
				require.NoError(t, batch.Commit())
			}

			before := len(h.proposals)
			_, err = h.admission.Admit(ctx, req)
			require.ErrorIs(t, err, domain.ErrStaleInputsResolution)
			require.Equal(t, sequence, h.machine.State.NextAuditSequenceID)
			proposal := h.proposals[before]
			require.Equal(t, []uint32{capability}, proposal.GetRequiredCapabilities())
			technical := proposal.GetBatch().GetOrders()[0].GetTechnical()
			require.Empty(t, technical.GetInputCheckpoints())
			reads := technical.GetPreparationReadJournal().GetReads()
			require.Len(t, reads, 5, "pointer, content, metadata, balance, repeated balance")
			require.Equal(t, reads[3], reads[4])

			result, err := h.admission.Admit(ctx, req)
			require.NoError(t, err)
			require.Len(t, h.proposals, before+2)
			require.Equal(t, sequence+1, h.machine.State.NextAuditSequenceID)
			require.Len(t, result.Logs, 1)
			postings := result.Logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
			require.Len(t, postings, 2)
			wantAmount := uint64(100)
			if changedInput == "script metadata" {
				wantAmount = 200
			}
			for _, posting := range postings {
				require.Equal(t, "merchant", posting.GetDestination())
				require.Equal(t, wantAmount, posting.GetAmount().ToBigInt().Uint64())
			}
			successful := h.proposals[before+1]
			success := successful.GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal().GetReads()
			require.Len(t, success, len(reads))
			if changedInput == "library pointer" {
				require.NotEqual(t, reads[0], success[0])
			} else {
				require.Equal(t, reads[:2], success[:2])
				require.NotEqual(t, reads[2], success[2])
			}

			// A mismatched journal is rejected only if processing reaches the read.
			malformed := successful.CloneVT()
			malformed.PredictedIndex = 0
			order := malformed.GetBatch().GetOrders()[0]
			order.GetTechnical().GetPreparationReadJournal().Reads[0] = nil
			replay := h.apply(malformed)
			require.NoError(t, replay.Error)
			require.True(t, replay.Replayed)
			malformed.Idempotency = nil
			require.ErrorContains(t, h.apply(malformed).Error, "preparation journal read 0: read differs")
			require.Equal(t, sequence+1, h.machine.State.NextAuditSequenceID)

			referenced := execute.CloneVT()
			referenced.GetApply().GetAction().GetExecuteNumscript().Reference = "already-applied"
			_, err = h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", referenced))
			require.NoError(t, err)
			skipProposal := h.proposals[len(h.proposals)-1].CloneVT()
			skipProposal.PredictedIndex = 0
			skipOrder := skipProposal.GetBatch().GetOrders()[0]
			skipOrder.GetTechnical().GetPreparationReadJournal().Reads[0] = nil
			skipOrder.GetLedgerScoped().GetApply().SkippableReasons = []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT}
			skipped := h.apply(skipProposal)
			require.NoError(t, skipped.Error)
			require.Len(t, skipped.Logs, 1)
			require.NotNil(t, skipped.Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetOrderSkipped())

			// A later save must not affect the earlier order's latest selector.
			laterSave := save.CloneVT()
			laterSave.GetSaveNumscript().Version = "3.0.0"
			_, err = h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", execute, laterSave, execute))
			require.NoError(t, err)
			orders := h.proposals[len(h.proposals)-1].GetBatch().GetOrders()
			require.NotEqual(t, orders[0].GetTechnical().GetPreparationReadJournal().GetReads()[0],
				orders[2].GetTechnical().GetPreparationReadJournal().GetReads()[0])
		})
	}
}

func TestPreparationReadJournalPreservesDeferredReferenceVerdicts(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	capability := uint32(capabilities.PreparationReadJournal)
	require.NoError(t, h.apply(&raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_CapabilityActivation{
		CapabilityActivation: &commonpb.CapabilityActivation{Id: capability, Active: true},
	}}).Error)

	request := numscriptReplayBatch("frozen", numscriptReplayReference("ns", "latest"))
	_, err := h.admission.Admit(ctx, request)
	var missing *domain.ErrNumscriptNotFound
	require.ErrorAs(t, err, &missing)
	absent := h.proposals[0]
	require.Equal(t, []uint32{capability}, absent.GetRequiredCapabilities())
	require.Nil(t, absent.GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal())
	require.True(t, slices.ContainsFunc(absent.GetExecutionPlan().GetAttributes(), func(entry *raftcmdpb.AttributeCoverage) bool {
		return slices.Equal(entry.GetExpectedAbsentForOrders(), []uint32{0})
	}))

	_, err = h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySaveContent("ns", "1.0.0",
		"vars { account $dest }\nsend [USD/2 100] (source = @world destination = $dest)")))
	require.NoError(t, err)

	audit := h.machine.State.NextAuditSequenceID
	_, err = h.admission.Admit(ctx, request)
	var replay *domain.ReplayedFailure
	require.ErrorAs(t, err, &replay)
	require.Equal(t, domain.ErrReasonNumscriptNotFound, replay.Reason())
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

	request.GetUnsigned().IdempotencyKey = "fresh"
	_, err = h.admission.Admit(ctx, request)
	var failure domain.SerializableError
	require.ErrorAs(t, err, &failure)
	require.NotEqual(t, domain.ErrReasonNumscriptNotFound, failure.Reason())
	require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
	technical := h.proposals[len(h.proposals)-1].GetBatch().GetOrders()[0].GetTechnical()
	require.True(t, technical.GetNumscriptPlanningFailed())
	require.Nil(t, technical.GetPreparationReadJournal())
}
