package processor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"drillvector/internal/model"
	"drillvector/internal/observe"
)

// Processor is the local processor that commits each attempt as one durable
// Receipt. It coordinates the evidence store (the attribution-facing journal)
// and the receipt log (the commit authority).
type Processor struct {
	store  *observe.Store
	log    *Log
	caller Caller
	clock  func() int64
	hooks  Hooks

	mu sync.Mutex
}

// Option configures a Processor.
type Option func(*Processor)

// WithClock overrides the wall clock used for default timestamps and
// CommittedAt. It must return Unix nanoseconds.
func WithClock(clock func() int64) Option {
	return func(p *Processor) {
		if clock != nil {
			p.clock = clock
		}
	}
}

// WithHooks installs interruption/instrumentation hooks.
func WithHooks(h Hooks) Option { return func(p *Processor) { p.hooks = h } }

// WithCaller sets the local service caller.
func WithCaller(c Caller) Option {
	return func(p *Processor) {
		if c != nil {
			p.caller = c
		}
	}
}

// New wires a Processor around an existing evidence store and receipt log.
func New(store *observe.Store, log *Log, caller Caller, opts ...Option) *Processor {
	p := &Processor{store: store, log: log, caller: caller, clock: model.NowUnixNano}
	for _, o := range opts {
		o(p)
	}
	if p.clock == nil {
		p.clock = model.NowUnixNano
	}
	return p
}

// NewProcessor is an alias of New.
func NewProcessor(store *observe.Store, log *Log, caller Caller, opts ...Option) *Processor {
	return New(store, log, caller, opts...)
}

// NewMemory creates a Processor with an in-memory receipt log. The evidence
// store is supplied by the caller (it may itself be memory-backed or a file
// journal opened with observe.Open).
func NewMemory(store *observe.Store, caller Caller, opts ...Option) *Processor {
	return New(store, NewMemoryLog(), caller, opts...)
}

// NewMemoryProcessor is an alias of NewMemory.
func NewMemoryProcessor(store *observe.Store, caller Caller, opts ...Option) *Processor {
	return NewMemory(store, caller, opts...)
}

// OpenFile opens (and recovers) a Processor whose receipt journal lives at
// path. Committed receipts are reconciled into store so an interruption between
// the evidence write and the receipt commit cannot lose a service effect.
func OpenFile(path string, store *observe.Store, caller Caller, opts ...Option) (*Processor, error) {
	if store == nil {
		return nil, errors.New("processor: evidence store is required")
	}
	log, err := OpenLog(path)
	if err != nil {
		return nil, err
	}
	p := New(store, log, caller, opts...)
	if _, err := p.Recover(); err != nil {
		return nil, err
	}
	return p, nil
}

// Open is an alias of OpenFile.
func Open(path string, store *observe.Store, caller Caller, opts ...Option) (*Processor, error) {
	return OpenFile(path, store, caller, opts...)
}

// OpenDir opens the conventional receipt journal receipts.v1.jsonl inside
// dir. The evidence store is supplied by the caller.
func OpenDir(dir string, store *observe.Store, caller Caller, opts ...Option) (*Processor, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return OpenFile(filepath.Join(dir, ReceiptFileName), store, caller, opts...)
}

// OpenDirWithEvidence opens dir with both the conventional evidence journal
// (evidence.v2.jsonl via observe.Open) and receipt journal.
func OpenDirWithEvidence(dir string, caller Caller, opts ...Option) (*Processor, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	store, err := observe.Open(filepath.Join(dir, EvidenceFileName))
	if err != nil {
		return nil, err
	}
	return OpenFile(filepath.Join(dir, ReceiptFileName), store, caller, opts...)
}

// Store returns the bound evidence store.
func (p *Processor) Store() *observe.Store { return p.store }

// Log returns the bound receipt log.
func (p *Processor) Log() *Log { return p.log }

// Close releases resources. The current journal implementation opens files
// per append, so there is no persistent handle; it exists for symmetry.
func (p *Processor) Close() error { return nil }

// Submit processes one attempt and commits its persistent receipt. Resending
// the same attempt key with identical content returns the first receipt with
// Duplicate=true and the original evidence generation.
func (p *Processor) Submit(ctx context.Context, in Command) (Receipt, error) {
	if p.store == nil || p.log == nil {
		return Receipt{}, errors.New("processor: dependencies are incomplete")
	}
	c := normalize(in)
	if err := validateCommand(c); err != nil {
		return Receipt{}, err
	}
	key := c.Key()

	p.mu.Lock()
	defer p.mu.Unlock()

	// Idempotent resend of an already committed attempt: return the first
	// receipt without executing the service or touching any watermark.
	if old, ok := p.log.Get(key); ok {
		if err := p.checkResend(c, old); err != nil {
			return Receipt{}, err
		}
		out := old
		out.Duplicate = true
		return out, nil
	}

	// Resolve the service result: explicit bundle, evidence-derived, or call.
	res, err := p.resolveResult(ctx, c)
	if err != nil {
		return Receipt{}, err
	}
	if p.hooks.BeforeCommit != nil {
		if err := p.hooks.BeforeCommit(c, res); err != nil {
			return Receipt{}, err
		}
	}

	eventTime := c.EventTime
	if eventTime <= 0 {
		eventTime = p.clock()
	}
	observedAt := c.ObservedAt
	if observedAt <= 0 {
		observedAt = eventTime
	}
	c.EventTime = eventTime
	c.ObservedAt = observedAt
	rd, err := requestDigest(c)
	if err != nil {
		return Receipt{}, err
	}

	evidenceID := EvidenceIDFor(c)
	candidate, err := p.buildCandidate(c, evidenceID, res, eventTime, observedAt)
	if err != nil {
		return Receipt{}, err
	}

	// The evidence store assigns the authoritative generation and persists
	// the analysis journal.
	evr, err := p.store.Append(candidate)
	if err != nil {
		return Receipt{}, fmt.Errorf("processor: evidence commit failed: %w", err)
	}

	// Bind the exact stored row when the store deduplicated an orphaned or
	// pre-existing evidence position.
	bound := candidate
	if evr.Duplicate {
		if stored, ok := p.store.Get(candidate.ID); ok {
			bound = stored
		}
	}
	ed, err := evidenceDigest(bound)
	if err != nil {
		return Receipt{}, err
	}

	r := Receipt{
		Version:        ReceiptVersion,
		ID:             ReceiptID(key),
		AttemptKey:     key,
		RequestDigest:  rd,
		LogicalRequest: bound.LogicalRequest,
		Attempt:        bound.Attempt,
		Source:         bound.Source,
		Sequence:       bound.Sequence,
		ServiceID:      bound.ServiceID,
		UnitID:         bound.UnitID,
		Metric:         bound.Metric,
		EventTime:      bound.EventTime,
		ObservedAt:     bound.ObservedAt,
		PerturbationID: bound.PerturbationID,
		Result:         res,
		ServiceResult:  res,
		Evidence:       bound,
		EvidenceID:     bound.ID,
		EvidenceDigest: ed,
		Digest:         ed,
		Generation:     evr.Generation,
		Attributes:     c.Attributes,
		CommittedAt:    p.clock(),
	}

	// Interruption window: evidence is durable but the receipt is not yet
	// committed. A retry adopts the orphaned row via its stable evidence id.
	if p.hooks.AfterEvidence != nil {
		if err := p.hooks.AfterEvidence(r); err != nil {
			return Receipt{}, err
		}
	}

	// The single atomic commit of the four identities + service result.
	if err := p.log.Append(r); err != nil {
		return Receipt{}, fmt.Errorf("processor: receipt commit failed: %w", err)
	}

	// Interruption window: receipt is committed but the success response may
	// be lost; the next resend takes the idempotent path above.
	if p.hooks.AfterReceipt != nil {
		if err := p.hooks.AfterReceipt(r); err != nil {
			return Receipt{}, err
		}
	}
	return r, nil
}

// Process is an alias of Submit.
func (p *Processor) Process(ctx context.Context, in Command) (Receipt, error) {
	return p.Submit(ctx, in)
}

// Commit is an alias of Submit for callers that prefer commit vocabulary.
func (p *Processor) Commit(ctx context.Context, in Command) (Receipt, error) {
	return p.Submit(ctx, in)
}

func (p *Processor) resolveResult(ctx context.Context, c Command) (ServiceResult, error) {
	if c.Result != nil {
		return *c.Result, nil
	}
	if c.Evidence != nil {
		return resultFromEvidence(*c.Evidence), nil
	}
	if p.caller != nil {
		return p.caller.Call(ctx, CallRequest{Key: c.Key(), Command: c})
	}
	return ServiceResult{}, errors.New("processor: service result is required: set Command.Result or Command.Evidence or configure a Caller")
}

// buildCandidate constructs the evidence row to append. When an evidence with
// the stable id already exists (an interrupted earlier commit), its exact
// source position is reused and content equality is enforced so a changed
// resend is a conflict rather than a second row.
func (p *Processor) buildCandidate(c Command, evidenceID string, res ServiceResult, eventTime, observedAt int64) (model.Evidence, error) {
	if c.Evidence != nil {
		e := *c.Evidence
		if e.ID == "" {
			e.ID = evidenceID
		}
		return e, nil
	}
	if stored, ok := p.store.Get(evidenceID); ok {
		candidate := buildEvidence(c, stored.Sequence, evidenceID, res, eventTime, observedAt)
		oldD, err := evidenceDigest(stored)
		if err != nil {
			return model.Evidence{}, err
		}
		newD, err := evidenceDigest(candidate)
		if err != nil {
			return model.Evidence{}, err
		}
		if oldD != newD {
			return model.Evidence{}, &ConflictError{Key: c.Key(), ExistingDigest: oldD, IncomingDigest: newD}
		}
		return stored, nil
	}
	seq := c.Sequence
	if seq == 0 {
		seq = maxU64(p.log.Watermark(c.Source), p.store.Watermark(c.Source)) + 1
	}
	return buildEvidence(c, seq, evidenceID, res, eventTime, observedAt), nil
}

// checkResend verifies that a resend of a committed key carries the same
// content. Timestamp fields omitted by the caller default to the committed
// values so ordinary retries compare equal.
func (p *Processor) checkResend(c Command, old Receipt) error {
	cmp := c
	if cmp.EventTime <= 0 {
		cmp.EventTime = old.EventTime
	}
	if cmp.ObservedAt <= 0 {
		cmp.ObservedAt = old.ObservedAt
	}
	d, err := requestDigest(cmp)
	if err != nil {
		return err
	}
	if d != old.RequestDigest {
		return &ConflictError{Key: old.AttemptKey, ExistingDigest: old.RequestDigest, IncomingDigest: d}
	}
	return nil
}

// Recover reconciles every committed receipt's evidence into the evidence
// store. It returns the number of evidence rows newly appended. Idempotent:
// rows already present at their source position are deduplicated by the
// store and never advance the generation.
func (p *Processor) Recover() (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	replayed := 0
	for _, r := range p.log.All() {
		rec, err := p.store.Append(r.Evidence)
		if err != nil {
			return replayed, fmt.Errorf("processor: recovery of receipt %s: %w", r.ID, err)
		}
		if !rec.Duplicate {
			replayed++
		}
	}
	return replayed, nil
}

// Receipt returns the first receipt committed for key.
func (p *Processor) Receipt(key string) (Receipt, bool) { return p.log.Get(key) }

// GetReceipt is an alias of Receipt.
func (p *Processor) GetReceipt(key string) (Receipt, bool) { return p.log.Get(key) }

// Lookup is an alias of Receipt.
func (p *Processor) Lookup(key string) (Receipt, bool) { return p.log.Get(key) }

// Receipts returns all committed receipts in commit order.
func (p *Processor) Receipts() []Receipt { return p.log.All() }

// History is an alias of Receipts.
func (p *Processor) History() []Receipt { return p.log.All() }

// List is an alias of Receipts.
func (p *Processor) List() []Receipt { return p.log.All() }

// Watermark returns the committed source high-water mark.
func (p *Processor) Watermark(source string) uint64 { return p.log.Watermark(source) }

// Watermarks returns all per-source committed high-water marks.
func (p *Processor) Watermarks() map[string]uint64 { return p.log.Watermarks() }

func maxU64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
