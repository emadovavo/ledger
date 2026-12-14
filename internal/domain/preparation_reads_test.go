package domain

import (
	"testing"

	"github.com/stretchr/testify/require"
)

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
