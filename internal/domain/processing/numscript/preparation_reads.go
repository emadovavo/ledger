package numscript

import (
	"math/big"

	"github.com/formancehq/ledger/v3/internal/domain"
)

// WithPreparationReads wraps only the dependency resolver's source. Execution
// keeps its own store, with the same coverage but without a preparation cursor.
func WithPreparationReads(source ValueSource, ledger string, journal *domain.PreparationReadJournal) ValueSource {
	if journal == nil {
		return source
	}

	return &preparationValueSource{source: source, ledger: ledger, journal: journal}
}

type preparationValueSource struct {
	source               ValueSource
	ledger               string
	journal              *domain.PreparationReadJournal
	discovery            *DiscoveryResult
	mutableReadAttempted bool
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
		return "", false, err
	}

	if s.discovery != nil {
		s.discovery.ReadMetadata[canonical] = struct{}{}
	}

	return value, present, read.Observe(value, present)
}
