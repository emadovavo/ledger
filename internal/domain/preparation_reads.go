package domain

import (
	"bytes"
	"fmt"
)

// PreparationReadKind separates the logical reads in the persisted journal.
// The numbers are part of the key fingerprint.
type PreparationReadKind byte

// PreparationReadKey exposes the canonical key bytes to both the journal and the gate.
type PreparationReadKey interface {
	Bytes() []byte
	AppendBytes([]byte) []byte
}

const (
	PreparationReadBalance PreparationReadKind = iota + 1
	PreparationReadMetadata
	PreparationReadNumscriptVersion
	PreparationReadNumscriptContent
	PreparationReadRevertTarget
	PreparationExecutionVolume
	PreparationExecutionMetadata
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
// reads. It compares call identity before lookup and records or checks the
// observation before returning it to the caller. Only VM execution can follow
// changed observations. Lookups always use the caller's covered scope.
// The zero value records reads and a nil journal disables verification.
type PreparationReadJournal struct {
	reads      [][]byte
	next       int
	verifying  bool
	replanning bool
	budget     *PreparationReadBudget

	executing      bool
	executionStart int
	inputChanged   bool
	isCovered      func(PreparationReadKind, PreparationReadKey) bool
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

// StartExecution keeps the library selector as a prefix and starts the VM trace.
func (j *PreparationReadJournal) StartExecution() {
	j.executionStart = j.next
}

// VerifyExecution allows current VM inputs after strict selector verification.
// A changed input matters if execution subsequently diverges from the trace.
func (j *PreparationReadJournal) VerifyExecution(isCovered func(PreparationReadKind, PreparationReadKey) bool) {
	j.executing = true
	j.isCovered = isCovered
	j.executionStart = j.next
}

func (j *PreparationReadJournal) HasExecutionReads() bool {
	return j.next > j.executionStart
}

// TraceExecutionEffect checks or records an output access after the VM has
// observed mutable state. Static outputs use the ordinary coverage gate.
func (j *PreparationReadJournal) TraceExecutionEffect(kind PreparationReadKind, key PreparationReadKey) Describable {
	if j == nil || !j.HasExecutionReads() {
		return nil
	}
	entry, err := j.Begin(kind, key)
	if err != nil {
		return err
	}

	return entry.Observe("", false)
}

type PreparationRead struct {
	journal     *PreparationReadJournal
	fingerprint []byte
	kind        PreparationReadKind
}

func (j *PreparationReadJournal) Begin(kind PreparationReadKind, key PreparationReadKey) (PreparationRead, Describable) {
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
			return PreparationRead{}, j.checkDivergentRead(kind, key, fingerprint, "unexpected additional read")
		}
		entry := j.reads[j.next]
		if len(entry) != 2*preparationFingerprintSize {
			return PreparationRead{}, j.invalid("invalid entry length")
		}
		if !bytes.Equal(entry[:preparationFingerprintSize], fingerprint[:preparationFingerprintSize]) {
			return PreparationRead{}, j.checkDivergentRead(kind, key, fingerprint, "read differs from the declared call")
		}
	}

	return PreparationRead{journal: j, fingerprint: fingerprint, kind: kind}, nil
}

// A changed input can introduce a new call. A covered call can run
// immediately. A call recorded elsewhere in the journal still reaches the
// coverage gate so an under-declared key is reported there.
func (j *PreparationReadJournal) checkDivergentRead(kind PreparationReadKind, key PreparationReadKey, fingerprint []byte, detail string) Describable {
	if !j.inputChanged {
		return j.diverged(detail)
	}
	if j.isCovered(kind, key) {
		return nil
	}
	for _, entry := range j.reads[j.executionStart:] {
		if len(entry) != 2*preparationFingerprintSize {
			continue
		}
		if bytes.Equal(entry[:preparationFingerprintSize], fingerprint[:preparationFingerprintSize]) {
			return nil
		}
	}

	return ErrStaleInputsResolution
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
		if !j.executing {
			return ErrStaleInputsResolution
		}
		if r.kind != PreparationReadBalance && r.kind != PreparationReadMetadata {
			return j.invalid("invalid effect observation")
		}
		j.inputChanged = true
	}

	j.next++

	return nil
}

func (j *PreparationReadJournal) Complete() Describable {
	if j != nil && j.verifying && !j.inputChanged && j.next != len(j.reads) {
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
