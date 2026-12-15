package domain

import (
	"bytes"
	"fmt"
)

// PreparationReadKind separates the logical reads in the persisted journal.
// The numbers are part of the key fingerprint.
type PreparationReadKind byte

const (
	PreparationReadBalance PreparationReadKind = iota + 1
	PreparationReadMetadata
	PreparationReadNumscriptVersion
	PreparationReadNumscriptContent
	PreparationReadRevertTarget
)

const (
	preparationFingerprintSize  = 16
	maxPreparationReadsPerOrder = 16 << 10
	maxPreparationReadsPerBatch = 512 << 10
)

// PreparationReadBudget bounds recording across all scripted orders in an
// admission batch. One entry costs 34 bytes on the wire, including framing.
type PreparationReadBudget struct {
	recorded int
}

func (b *PreparationReadBudget) NewJournal() PreparationReadJournal {
	return PreparationReadJournal{budget: b}
}

// PreparationReadJournal records or verifies an order's logical preparation
// reads. It compares call identity before lookup and the value before the
// caller follows it. The lookup itself still uses the caller's covered scope.
// The zero value records reads and a nil journal disables verification.
type PreparationReadJournal struct {
	reads      [][]byte
	next       int
	verifying  bool
	replanning bool
	budget     *PreparationReadBudget
}

func VerifyPreparationReads(reads [][]byte) *PreparationReadJournal {
	return &PreparationReadJournal{reads: reads, verifying: true}
}

// ReplanPreparationReads verifies the prefix of a failed preparation. A
// changed call sequence in that path requires a new admission.
func ReplanPreparationReads(reads [][]byte) *PreparationReadJournal {
	return &PreparationReadJournal{reads: reads, verifying: true, replanning: true}
}

func (j *PreparationReadJournal) Reads() [][]byte {
	return j.reads
}

// IsEmptyVerification reports whether a ready journal declares no reads.
func (j *PreparationReadJournal) IsEmptyVerification() bool {
	return j.verifying && !j.replanning && len(j.reads) == 0
}

type PreparationRead struct {
	journal     *PreparationReadJournal
	fingerprint []byte
}

func (j *PreparationReadJournal) Begin(kind PreparationReadKind, key interface{ Bytes() []byte }) (PreparationRead, Describable) {
	if j == nil {
		return PreparationRead{}, nil
	}

	if !j.verifying {
		if len(j.reads) >= maxPreparationReadsPerOrder {
			return PreparationRead{}, &ErrExecutionPlanTooLarge{Size: len(j.reads) + 1, Limit: maxPreparationReadsPerOrder, Unit: "reads per order"}
		}
		if j.budget != nil && j.budget.recorded >= maxPreparationReadsPerBatch {
			return PreparationRead{}, &ErrExecutionPlanTooLarge{Size: j.budget.recorded + 1, Limit: maxPreparationReadsPerBatch, Unit: "reads per batch"}
		}
	}

	hash := NewObservationHasher()
	hash.WriteStringField("preparation-read-key-v1")
	hash.WriteRaw([]byte{byte(kind)})
	hash.WriteField(key.Bytes())
	fingerprint := hash.Sum()

	if j.verifying {
		if j.next >= len(j.reads) {
			return PreparationRead{}, j.diverged("unexpected additional read")
		}
		entry := j.reads[j.next]
		if len(entry) != 2*preparationFingerprintSize {
			return PreparationRead{}, j.invalid("invalid entry length")
		}
		if !bytes.Equal(entry[:preparationFingerprintSize], fingerprint[:preparationFingerprintSize]) {
			return PreparationRead{}, j.diverged("read differs from the declared call")
		}
	}

	return PreparationRead{journal: j, fingerprint: fingerprint}, nil
}

func (r PreparationRead) Observe(value string, present bool) Describable {
	j := r.journal
	if j == nil {
		return nil
	}

	hash := NewObservationHasher()
	hash.WriteStringField("preparation-read-value-v1")
	if present {
		hash.WriteStringField(value)
	}
	observation := hash.Sum()

	if !j.verifying {
		copy(r.fingerprint[preparationFingerprintSize:], observation[:preparationFingerprintSize])
		j.reads = append(j.reads, r.fingerprint)
		if j.budget != nil {
			j.budget.recorded++
		}
	} else if !bytes.Equal(j.reads[j.next][preparationFingerprintSize:], observation[:preparationFingerprintSize]) {
		return ErrStaleInputsResolution
	}

	j.next++

	return nil
}

func (j *PreparationReadJournal) Complete() Describable {
	if j != nil && j.verifying && j.next != len(j.reads) {
		return j.diverged("unconsumed reads")
	}

	return nil
}

func (j *PreparationReadJournal) diverged(detail string) Describable {
	if j.replanning {
		return ErrStaleInputsResolution
	}

	return j.invalid(detail)
}

func (j *PreparationReadJournal) invalid(detail string) *ErrInvalidExecutionPlan {
	return &ErrInvalidExecutionPlan{Reason_: fmt.Sprintf("preparation journal read %d: %s", j.next, detail)}
}
