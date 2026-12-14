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
)

const preparationFingerprintSize = 16

// PreparationReadJournal records or verifies an order's logical preparation
// reads. It compares call identity before lookup and the value before the
// caller follows it. The lookup itself still uses the caller's covered scope.
// The zero value records reads and a nil journal disables verification.
type PreparationReadJournal struct {
	reads     [][]byte
	next      int
	verifying bool
}

func VerifyPreparationReads(reads [][]byte) *PreparationReadJournal {
	return &PreparationReadJournal{reads: reads, verifying: true}
}

func (j *PreparationReadJournal) Reads() [][]byte {
	return j.reads
}

type PreparationRead struct {
	journal     *PreparationReadJournal
	fingerprint []byte
}

func (j *PreparationReadJournal) Begin(kind PreparationReadKind, key interface{ Bytes() []byte }) (PreparationRead, Describable) {
	if j == nil {
		return PreparationRead{}, nil
	}

	hash := NewObservationHasher()
	hash.WriteStringField("preparation-read-key-v1")
	hash.WriteRaw([]byte{byte(kind)})
	hash.WriteField(key.Bytes())
	fingerprint := hash.Sum()

	if j.verifying {
		if j.next >= len(j.reads) {
			return PreparationRead{}, j.invalid("unexpected additional read")
		}
		entry := j.reads[j.next]
		if len(entry) != 2*preparationFingerprintSize || !bytes.Equal(entry[:preparationFingerprintSize], fingerprint[:preparationFingerprintSize]) {
			return PreparationRead{}, j.invalid("read differs from the declared call")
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
	} else if !bytes.Equal(j.reads[j.next][preparationFingerprintSize:], observation[:preparationFingerprintSize]) {
		return ErrStaleInputsResolution
	}

	j.next++

	return nil
}

func (j *PreparationReadJournal) Complete() Describable {
	if j != nil && j.verifying && j.next != len(j.reads) {
		return j.invalid("unconsumed reads")
	}

	return nil
}

func (j *PreparationReadJournal) invalid(detail string) *ErrInvalidExecutionPlan {
	return &ErrInvalidExecutionPlan{Reason_: fmt.Sprintf("preparation journal read %d: %s", j.next, detail)}
}
