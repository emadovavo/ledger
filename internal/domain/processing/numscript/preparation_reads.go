package numscript

import (
	"math/big"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
)

// WithPreparationReads wraps the resolver or VM's covered value source.
func WithPreparationReads(source ValueSource, ledger string, journal *domain.PreparationReadJournal) ValueSource {
	if journal == nil {
		return source
	}

	return &preparationValueSource{source: source, ledger: ledger, journal: journal}
}

// TraceExecutionEffects binds the keys needed to apply the VM's outputs
// before any scoped reads of their previous values. The VM returns postings
// in execution order and account metadata in canonical order.
func TraceExecutionEffects(journal *domain.PreparationReadJournal, ledger string, result numscriptlib.ExecutionResult) domain.Describable {
	if !journal.HasExecutionReads() {
		return nil
	}
	for _, posting := range result.Postings {
		for _, account := range []string{posting.Source, posting.Destination} {
			key := domain.NewVolumeKey(ledger, account, posting.Asset, posting.Color)
			if err := journal.TraceExecutionEffect(domain.PreparationExecutionVolume, key); err != nil {
				return err
			}
		}
	}
	for _, row := range result.AccountsMetadata {
		key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: row.Account}, Key: row.Key}
		if err := journal.TraceExecutionEffect(domain.PreparationExecutionMetadata, key); err != nil {
			return err
		}
	}

	return nil
}

type preparationValueSource struct {
	source               ValueSource
	ledger               string
	journal              *domain.PreparationReadJournal
	discovery            *DiscoveryResult
	mutableReadAttempted bool
	readError            error
}

func (s *preparationValueSource) Balance(account, asset, color string) (*big.Int, error) {
	key := domain.NewVolumeKey(s.ledger, account, asset, color)
	read, readErr := s.journal.Begin(domain.PreparationReadBalance, key)
	if readErr != nil {
		return nil, readErr
	}
	s.mutableReadAttempted = true
	balance, err := s.source.Balance(account, asset, color)
	if err != nil {
		s.readError = err

		return nil, err
	}
	if s.discovery != nil {
		s.discovery.ReadVolumes[key] = struct{}{}
	}
	value := "0"
	if balance != nil {
		value = balance.String()
	}

	return balance, read.Observe(value, true)
}

func (s *preparationValueSource) Metadata(account, key string) (string, bool, error) {
	canonical := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: s.ledger, Account: account}, Key: key}
	read, readErr := s.journal.Begin(domain.PreparationReadMetadata, canonical)
	if readErr != nil {
		return "", false, readErr
	}
	s.mutableReadAttempted = true
	value, present, err := s.source.Metadata(account, key)
	if err != nil {
		s.readError = err

		return "", false, err
	}

	if s.discovery != nil {
		s.discovery.ReadMetadata[canonical] = struct{}{}
	}

	return value, present, read.Observe(value, present)
}
