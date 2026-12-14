package numscript

import (
	"context"
	"errors"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
)

// TestStore_ServesColoredBalanceQuery pins that color IS a volume dimension: a
// color-qualified balance query resolves the segregated (account, asset, color)
// bucket and echoes the color back on the row.
func TestStore_ServesColoredBalanceQuery(t *testing.T) {
	t.Parallel()

	store := NewStore(newFakeSource().withColoredBalance("acc", "COIN", "RED", 100).build(t), false)

	balances, err := store.GetBalances(context.Background(), numscriptlib.BalanceQuery{
		{Account: "acc", Asset: "COIN", Color: "RED"},
	})
	require.NoError(t, err)
	require.Len(t, balances, 1)
	require.Equal(t, "RED", balances[0].Color)
	require.Equal(t, "100", balances[0].Amount.String())
}

// TestStore_RejectsScopedBalanceQuery pins that scope is NOT modelled: a
// scope-qualified balance query is rejected (serving each scope the full balance
// lets one script spend the same funds once per scope — double-spend).
func TestStore_RejectsScopedBalanceQuery(t *testing.T) {
	t.Parallel()

	store := NewStore(newFakeSource().withBalance("acc", "COIN", 100).build(t), false)

	_, err := store.GetBalances(context.Background(), numscriptlib.BalanceQuery{
		{Account: "acc", Asset: "COIN", Scope: "reserve"},
	})
	require.ErrorIs(t, err, domain.ErrScopedBalanceUnsupported)
}

// TestStore_ServesColoredBalanceInForceMode pins that a colored query in force
// mode returns MaxForceBalance (no rejection — force works for any color).
func TestStore_ServesColoredBalanceInForceMode(t *testing.T) {
	t.Parallel()

	store := NewStore(newFakeSource().build(t), true)

	balances, err := store.GetBalances(context.Background(), numscriptlib.BalanceQuery{
		{Account: "acc", Asset: "COIN", Color: "RED"},
	})
	require.NoError(t, err)
	require.Len(t, balances, 1)
	require.Equal(t, "RED", balances[0].Color)
	require.Equal(t, MaxForceBalance.String(), balances[0].Amount.String())
}

// TestStore_RejectsScopedMetadataQuery pins the scope rejection for account
// metadata reads (metadata has no color dimension, only scope — still
// unsupported).
func TestStore_RejectsScopedMetadataQuery(t *testing.T) {
	t.Parallel()

	store := NewStore(newFakeSource().withMetadata("acc", "k", "v").build(t), false)

	_, err := store.GetAccountsMetadata(context.Background(), numscriptlib.MetadataQuery{
		{Account: "acc", Scope: "s", Keys: []string{"k"}},
	})
	require.ErrorIs(t, err, domain.ErrScopedBalanceUnsupported)
}

// TestStore_AllowsUncoloredQueries confirms the common (uncolored, unscoped)
// path still works.
func TestStore_AllowsUncoloredQueries(t *testing.T) {
	t.Parallel()

	store := NewStore(newFakeSource().withBalance("acc", "COIN", 100).withMetadata("acc", "k", "v").build(t), false)

	balances, err := store.GetBalances(context.Background(), numscriptlib.BalanceQuery{
		{Account: "acc", Asset: "COIN"},
	})
	require.NoError(t, err)
	require.Len(t, balances, 1)
	require.Equal(t, "100", balances[0].Amount.String())

	metas, err := store.GetAccountsMetadata(context.Background(), numscriptlib.MetadataQuery{
		{Account: "acc", Keys: []string{"k"}},
	})
	require.NoError(t, err)
	require.Len(t, metas, 1)
	require.Equal(t, "v", metas[0].Value)
}

// TestStore_ScopedRejectionIsValidationError confirms the rejection is a
// validation-kind business error (non-retryable), so admission/FSM surface it as
// a client error rather than an internal one.
func TestStore_ScopedRejectionIsValidationError(t *testing.T) {
	t.Parallel()

	var d domain.SerializableError
	require.True(t, errors.As(domain.ErrScopedBalanceUnsupported, &d))
	require.Equal(t, domain.ErrReasonValidation, d.Reason())
}

func TestCheckpointStore_BindsMetadataRecordBoundaries(t *testing.T) {
	t.Parallel()
	a := NewCheckpointStore(NewStore(newFakeSource().withMetadata("acct", "k1", "v\nacct:k2=w").build(t), false), nil, false)
	b := NewCheckpointStore(NewStore(newFakeSource().withMetadata("acct", "k1", "v").withMetadata("acct", "k2", "w").build(t), false), nil, false)
	query := numscriptlib.MetadataQuery{{Account: "acct", Keys: []string{"k1", "k2"}}}
	_, err := a.GetAccountsMetadata(t.Context(), query)
	require.NoError(t, err)
	_, err = b.GetAccountsMetadata(t.Context(), query)
	require.NoError(t, err)
	require.NotEqual(t, a.Checkpoints(), b.Checkpoints())
}

// stubStore is a minimal numscriptlib.Store implementation for checkpoint
// tests. balErr/metaErr, when set, force the corresponding lookup to fail —
// used to prove a FAILED lookup still marks a read attempt.
type stubStore struct {
	balances numscriptlib.Balances
	balErr   error

	meta    numscriptlib.AccountsMetadata
	metaErr error
}

func (s *stubStore) GetBalances(context.Context, numscriptlib.BalanceQuery) (numscriptlib.Balances, error) {
	if s.balErr != nil {
		return nil, s.balErr
	}

	return s.balances, nil
}

func (s *stubStore) GetAccountsMetadata(context.Context, numscriptlib.MetadataQuery) (numscriptlib.AccountsMetadata, error) {
	if s.metaErr != nil {
		return nil, s.metaErr
	}

	return s.meta, nil
}

// TestCheckpointStore_TracksFailedLookups pins that MutableReadAttempted
// reports whether the resolver attempted a mutable read, including a failed
// lookup that produced no checkpoint.
func TestCheckpointStore_TracksFailedLookups(t *testing.T) {
	t.Parallel()

	t.Run("no read", func(t *testing.T) {
		t.Parallel()

		rs := NewCheckpointStore(&stubStore{}, nil, false)
		require.False(t, rs.MutableReadAttempted())
		require.Empty(t, rs.Checkpoints())
	})

	t.Run("successful balance read", func(t *testing.T) {
		t.Parallel()

		rs := NewCheckpointStore(&stubStore{
			balances: numscriptlib.Balances{{Account: "acc", Asset: "COIN", Amount: big.NewInt(100)}},
		}, nil, false)

		_, err := rs.GetBalances(context.Background(), numscriptlib.BalanceQuery{{Account: "acc", Asset: "COIN"}})
		require.NoError(t, err)
		require.True(t, rs.MutableReadAttempted())
	})

	t.Run("forced balance read does not count", func(t *testing.T) {
		t.Parallel()

		// Under force the inner Store returns MaxForceBalance without consulting
		// the ValueSource, so a forced balance query reads no mutable state and
		// MUST NOT set the flag — otherwise a later deterministic failure would be
		// misclassified as state-dependent and forwarded into an indefinite
		// PRELOAD_UNAVAILABLE loop (EN-1557). The stub returns a row even under
		// force, so the test exercises the force check.
		rs := NewCheckpointStore(&stubStore{
			balances: numscriptlib.Balances{{Account: "acc", Asset: "COIN", Amount: big.NewInt(100)}},
		}, nil, true)

		_, err := rs.GetBalances(context.Background(), numscriptlib.BalanceQuery{{Account: "acc", Asset: "COIN"}})
		require.NoError(t, err)
		require.False(t, rs.MutableReadAttempted(), "a forced balance query reads no state")
	})

	t.Run("forced metadata read still counts", func(t *testing.T) {
		t.Parallel()

		// force only nullifies balance reads; metadata still consults real state.
		rs := NewCheckpointStore(&stubStore{
			meta: numscriptlib.AccountsMetadata{{Account: "acc", Key: "k", Value: "v"}},
		}, nil, true)

		_, err := rs.GetAccountsMetadata(context.Background(), numscriptlib.MetadataQuery{{Account: "acc", Keys: []string{"k"}}})
		require.NoError(t, err)
		require.True(t, rs.MutableReadAttempted(), "metadata is read from real state even under force")
	})

	t.Run("failing balance read still counts", func(t *testing.T) {
		t.Parallel()

		balErr := errors.New("boom")
		rs := NewCheckpointStore(&stubStore{balErr: balErr}, nil, false)

		_, err := rs.GetBalances(context.Background(), numscriptlib.BalanceQuery{{Account: "acc", Asset: "COIN"}})
		require.ErrorIs(t, err, balErr)
		require.True(t, rs.MutableReadAttempted())
		require.Empty(t, rs.Checkpoints(), "a failed lookup produces no checkpoint")
	})

	t.Run("failing metadata read still counts", func(t *testing.T) {
		t.Parallel()

		metaErr := errors.New("boom")
		rs := NewCheckpointStore(&stubStore{metaErr: metaErr}, nil, false)

		_, err := rs.GetAccountsMetadata(context.Background(), numscriptlib.MetadataQuery{{Account: "acc", Keys: []string{"k"}}})
		require.ErrorIs(t, err, metaErr)
		require.True(t, rs.MutableReadAttempted())
	})
}
