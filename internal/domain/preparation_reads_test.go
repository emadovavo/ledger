package domain

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPreparationReadJournalBoundsRepeatedReads(t *testing.T) {
	t.Parallel()

	key := NumscriptVersionKey{LedgerName: "ledger", Name: "script"}
	budget := PreparationReadBudget{recorded: maxPreparationReadsPerBatch - maxPreparationReadsPerOrder - 1}
	journal := budget.NewJournal()
	for range maxPreparationReadsPerOrder {
		read, err := journal.Begin(PreparationReadNumscriptVersion, key)
		require.NoError(t, err)
		require.NoError(t, read.Observe("1.0.0", true))
	}
	require.Len(t, journal.Reads(), maxPreparationReadsPerOrder)
	require.Equal(t, journal.Reads()[0], journal.Reads()[maxPreparationReadsPerOrder-1])
	_, sizeErr := journal.Begin(PreparationReadNumscriptVersion, key)
	require.Equal(t, &ErrExecutionPlanTooLarge{
		Size: maxPreparationReadsPerOrder + 1, Limit: maxPreparationReadsPerOrder, Unit: "reads per order",
	}, sizeErr)

	next := budget.NewJournal()
	read, err := next.Begin(PreparationReadNumscriptVersion, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("1.0.0", true))
	_, sizeErr = next.Begin(PreparationReadNumscriptVersion, key)
	require.Equal(t, &ErrExecutionPlanTooLarge{
		Size: maxPreparationReadsPerBatch + 1, Limit: maxPreparationReadsPerBatch, Unit: "reads per batch",
	}, sizeErr)
	require.Len(t, next.Reads(), 1)
}

func TestPreparationReadJournalChecksCallOrderAndPresence(t *testing.T) {
	t.Parallel()

	first := NumscriptVersionKey{LedgerName: "ledger", Name: "first"}
	second := NumscriptVersionKey{LedgerName: "ledger", Name: "second"}
	recorder := &PreparationReadJournal{}
	read, err := recorder.Begin(PreparationReadNumscriptVersion, first)
	require.NoError(t, err)
	require.NoError(t, read.Observe("", false))
	read, err = recorder.Begin(PreparationReadNumscriptVersion, second)
	require.NoError(t, err)
	require.NoError(t, read.Observe("1.0.0", true))

	check := VerifyPreparationReads(recorder.Reads())
	_, err = check.Begin(PreparationReadNumscriptVersion, second)
	require.IsType(t, &ErrInvalidExecutionPlan{}, err)
	require.ErrorContains(t, err, "read 0: read differs")
	read, err = check.Begin(PreparationReadNumscriptVersion, first)
	require.NoError(t, err)
	require.ErrorIs(t, read.Observe("", true), ErrStaleInputsResolution)

	require.NoError(t, read.Observe("", false))
	require.ErrorContains(t, check.Complete(), "read 1: unconsumed reads")
	read, err = check.Begin(PreparationReadNumscriptVersion, second)
	require.NoError(t, err)
	require.NoError(t, read.Observe("1.0.0", true))
	require.NoError(t, check.Complete())
	_, err = check.Begin(PreparationReadNumscriptVersion, second)
	require.ErrorContains(t, err, "read 2: unexpected additional read")
}

func TestPreparationExecutionJournalDoesNotTreatEffectAsChangedInput(t *testing.T) {
	t.Parallel()

	key := NewVolumeKey("ledger", "destination", "USD/2", "")
	recorder := &PreparationReadJournal{}
	read, err := recorder.Begin(PreparationExecutionVolume, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("unexpected observation", true))

	check := VerifyPreparationReads(recorder.Reads())
	check.VerifyExecution(func(PreparationReadKind, PreparationReadKey) bool {
		t.Fatal("effect observation cannot authorize a divergent access")

		return false
	})
	read, err = check.Begin(PreparationExecutionVolume, key)
	require.NoError(t, err)
	require.ErrorContains(t, read.Observe("", false), "invalid effect observation")
}
