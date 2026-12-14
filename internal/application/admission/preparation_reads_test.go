package admission

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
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
			original := servicepb.UnsignedApplyRequest("original", execute)
			_, err = h.admission.Admit(ctx, original)
			require.NoError(t, err)
			journaled := h.proposals[len(h.proposals)-1]
			require.Empty(t, journaled.GetRequiredCapabilities())
			require.NotNil(t, journaled.GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal())

			audit := h.machine.State.NextAuditSequenceID
			replayed, err := h.admission.Admit(ctx, original)
			require.NoError(t, err)
			require.True(t, replayed.Replayed)
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

			req := servicepb.UnsignedApplyRequest("changed-input", execute)
			sequence := h.machine.State.NextAuditSequenceID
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
			require.Empty(t, proposal.GetRequiredCapabilities())
			technical := proposal.GetBatch().GetOrders()[0].GetTechnical()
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
			require.ErrorContains(t, h.apply(malformed).Error, "preparation journal read 0: invalid entry length")
			missing := successful.CloneVT()
			missing.PredictedIndex = 0
			missing.GetBatch().GetOrders()[0].GetTechnical().PreparationReadJournal = nil
			replay = h.apply(missing)
			require.NoError(t, replay.Error)
			require.True(t, replay.Replayed)
			missing.Idempotency = nil
			require.ErrorContains(t, h.apply(missing).Error, "scripted order carries no preparation journal")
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
			missingOnSkip := skipProposal.CloneVT()
			missingOnSkip.GetBatch().GetOrders()[0].GetTechnical().PreparationReadJournal = nil
			skipped = h.apply(missingOnSkip)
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

	request := numscriptReplayBatch("frozen", numscriptReplayReference("ns", "latest"))
	_, err := h.admission.Admit(ctx, request)
	var missing *domain.ErrNumscriptNotFound
	require.ErrorAs(t, err, &missing)
	absent := h.proposals[0]
	require.Empty(t, absent.GetRequiredCapabilities())
	require.Len(t, absent.GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal().GetReads(), 1)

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
	require.Equal(t, raftcmdpb.PreparationReadJournal_REPLAN, technical.GetPreparationReadJournal().GetOutcome())
	require.Len(t, technical.GetPreparationReadJournal().GetReads(), 2)
}

func TestPreparationReadJournalRejectsChangedDeferredSelector(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	_, err := h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySaveContent("ns", "1.0.0",
		"vars { account $dest }\nsend [USD/2 100] (source = @world destination = $dest)")))
	require.NoError(t, err)

	h.pendingApplies = make(chan func(), 2)
	saveDone := make(chan error, 1)
	go func() {
		_, err := h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySave("ns", "2.0.0")))
		saveDone <- err
	}()
	applySave := <-h.pendingApplies

	request := numscriptReplayBatch("deferred", numscriptReplayReference("ns", "latest"))
	referenceDone := make(chan error, 1)
	go func() {
		_, err := h.admission.Admit(ctx, request)
		referenceDone <- err
	}()
	applyReference := <-h.pendingApplies

	order := h.proposals[len(h.proposals)-1].GetBatch().GetOrders()[0]
	require.Equal(t, raftcmdpb.PreparationReadJournal_REPLAN, order.GetTechnical().GetPreparationReadJournal().GetOutcome())
	require.Len(t, order.GetTechnical().GetPreparationReadJournal().GetReads(), 2)
	applySave()
	require.NoError(t, <-saveDone)
	audit := h.machine.State.NextAuditSequenceID
	applyReference()
	require.ErrorIs(t, <-referenceDone, domain.ErrStaleInputsResolution)
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

	h.pendingApplies = nil
	result, err := h.admission.Admit(ctx, request)
	require.NoError(t, err)
	require.False(t, result.Replayed)
	require.Len(t, result.Logs, 1)
}
