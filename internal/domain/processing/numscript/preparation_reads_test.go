package numscript

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
)

const staticPreparationScript = `send [USD/2 100] (source = @world destination = @bank)`

func TestVerifyPreparationCachesOnlySuccessfulReadFreeResolution(t *testing.T) {
	t.Parallel()

	cache := NewNumscriptCache(16)
	empty := domain.VerifyPreparationReads(nil)
	entry := cache.getOrParseEntry(staticPreparationScript)
	require.False(t, entry.verifiedWithoutReads.Load())

	require.NoError(t, cache.VerifyPreparation(staticPreparationScript, nil, false, empty, nil, "first"))
	require.True(t, entry.verifiedWithoutReads.Load())
	require.NoError(t, cache.VerifyPreparation(staticPreparationScript, nil, false, domain.VerifyPreparationReads(nil), nil, "second"))
	require.ErrorContains(t, cache.VerifyPreparation(staticPreparationScript, nil, false, domain.VerifyPreparationReads([][]byte{{1}}), nil, "second"), "unconsumed reads")

	dynamic := `vars { monetary $amount = balance(@wallet, USD/2) }
send $amount (source = @world destination = @bank)`
	require.NoError(t, cache.VerifyPreparation(dynamic, nil, true, domain.VerifyPreparationReads(nil), nil, "first"))
	require.False(t, cache.getOrParseEntry(dynamic).verifiedWithoutReads.Load())
	require.ErrorContains(t, cache.VerifyPreparation(dynamic, nil, false, domain.VerifyPreparationReads(nil), nil, "first"), "unexpected additional read")
	require.False(t, cache.getOrParseEntry(dynamic).verifiedWithoutReads.Load())
}

func BenchmarkVerifyStaticPreparation(b *testing.B) {
	for _, reverify := range []bool{false, true} {
		name := "Memoized"
		if reverify {
			name = "Reverified"
		}
		b.Run(name, func(b *testing.B) {
			cache := NewNumscriptCache(16)
			entry := cache.getOrParseEntry(staticPreparationScript)
			journal := domain.VerifyPreparationReads(nil)
			require.NoError(b, cache.VerifyPreparation(staticPreparationScript, nil, false, journal, nil, "ledger"))
			b.ReportAllocs()
			for b.Loop() {
				if reverify {
					entry.verifiedWithoutReads.Store(false)
				}
				if err := cache.VerifyPreparation(staticPreparationScript, nil, false, journal, nil, "ledger"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
