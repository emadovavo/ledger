package numscript

import (
	"context"
	"errors"
	"maps"
	"math/big"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
)

// VerifyPreparation repeats dependency resolution through the journal and the
// supplied covered source. The parse cache can reuse a successful proof that
// this exact text, without variables or force, resolves without any reads.
func (c *NumscriptCache) VerifyPreparation(script string, scriptVars map[string]string, force bool, journal *domain.PreparationReadJournal, source ValueSource, ledger string) domain.Describable {
	entry := c.getOrParseEntry(script)
	if entry.script.err != nil {
		return entry.script.err
	}

	parsed := entry.script.program
	cacheable := len(scriptVars) == 0 && !force && journal.IsEmptyVerification() && parsed.GetSource() == script
	if cacheable && entry.verifiedWithoutReads.Load() {
		return nil
	}

	vars := make(numscriptlib.VariablesMap)
	maps.Copy(vars, scriptVars)
	resolver := NewStore(WithPreparationReads(source, ledger, journal), force)
	if _, err := SafeResolveDependencies(parsed, context.Background(), vars, resolver); err != nil {
		if errors.Is(err, domain.ErrStaleInputsResolution) {
			return domain.ErrStaleInputsResolution
		}
		if IsPanic(err) {
			return err
		}
		// Changed observations fail before dependent lookups. A matching
		// read refused by the gate is an under-declaration and stays fatal.
		if violation := domain.CoverageContractViolation(err); violation != nil {
			return violation
		}

		return &domain.ErrInvalidExecutionPlan{Reason_: "Numscript resolution failed after matching admitted preparation reads"}
	}
	if err := journal.Complete(); err != nil {
		return err
	}
	if cacheable {
		// The empty verifier rejects any lookup before it can read state.
		// A successful result here is independent of the ledger and scope.
		entry.verifiedWithoutReads.Store(true)
	}

	return nil
}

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
