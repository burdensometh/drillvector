package processor

import (
	"errors"
	"sync"
)

// Interruption points in the commit pipeline. Each hook may return an error to
// simulate the corresponding interruption; durable state left behind is what
// recovery must reconcile.
type Hooks struct {
	// BeforeCommit runs after the service result is obtained and before any
	// evidence or receipt write. Returning an error leaves no durable state.
	BeforeCommit func(cmd Command, result ServiceResult) error
	// AfterEvidence runs after the evidence store accepted the row and before
	// the receipt journal commit. Returning an error simulates an interruption
	// between the evidence write and the persistent receipt commit.
	AfterEvidence func(receipt Receipt) error
	// AfterReceipt runs after the receipt is durably committed and before
	// the success response is returned. Returning an error simulates a lost
	// success response: the retry must return the first receipt.
	AfterReceipt func(receipt Receipt) error
}

// Faults is a small deterministic interruption injector mirroring the
// scheduler's Faults style. Each field is the number of first-commit
// submissions that fail at the named point before the fault is exhausted.
type Faults struct {
	mu sync.Mutex

	// BeforeCommit failures before any durable write.
	BeforeCommit int
	// AfterEvidence failures after the evidence row is durable but before
	// the receipt is committed.
	AfterEvidence int
	// AfterReceipt failures after the receipt is committed but before the
	// response is delivered.
	AfterReceipt int
}

// Hooks builds Hooks wired to this Faults counters.
func (f *Faults) Hooks() Hooks {
	if f == nil {
		return Hooks{}
	}
	return Hooks{
		BeforeCommit: func(Command, ServiceResult) error { return f.trip("before-commit", &f.BeforeCommit) },
		AfterEvidence: func(Receipt) error {
			return f.trip("evidence-written-before-receipt", &f.AfterEvidence)
		},
		AfterReceipt: func(Receipt) error {
			return f.trip("receipt-committed-before-response", &f.AfterReceipt)
		},
	}
}

func (f *Faults) trip(point string, remaining *int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if *remaining > 0 {
		*remaining--
		return errors.New("simulated processor interruption at " + point)
	}
	return nil
}

// Remaining reports the unused fault counts (test diagnostics).
func (f *Faults) Remaining() (beforeCommit, afterEvidence, afterReceipt int) {
	if f == nil {
		return 0, 0, 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.BeforeCommit, f.AfterEvidence, f.AfterReceipt
}
