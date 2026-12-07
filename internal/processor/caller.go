package processor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"drillvector/internal/localnet"
	"drillvector/internal/observe"
)

// CallRequest is passed to a Caller to execute one attempt against the local
// service.
type CallRequest struct {
	// Key is the stable attempt identity.
	Key string
	// Command is the normalized submission.
	Command Command
}

// Caller executes the local service effect for an attempt and returns its
// observed result. Implementations must be safe for concurrent use; the
// Processor serializes submissions itself.
type Caller interface {
	Call(ctx context.Context, req CallRequest) (ServiceResult, error)
}

// CallFunc adapts a function to the Caller interface.
type CallFunc func(ctx context.Context, req CallRequest) (ServiceResult, error)

// Call implements Caller.
func (f CallFunc) Call(ctx context.Context, req CallRequest) (ServiceResult, error) {
	return f(ctx, req)
}

// HarnessCaller drives a running localnet.Harness HTTP service and maps its
// recorded Receipt into a ServiceResult.
type HarnessCaller struct {
	Harness *localnet.Harness
	// RequestID optionally derives the HTTP path request id from the command.
	// When nil, a URL-safe id derived from LogicalRequest/Attempt is used.
	RequestID func(Command) string
}

// Call implements Caller by issuing the local HTTP request and matching the
// service-side receipt for this attempt.
func (c *HarnessCaller) Call(ctx context.Context, req CallRequest) (ServiceResult, error) {
	if c == nil || c.Harness == nil {
		return ServiceResult{}, fmt.Errorf("processor: harness caller has no harness")
	}
	rid := c.requestID(req.Command)
	hr, err := c.Harness.Request(ctx, req.Command.ServiceID, rid)
	if err != nil {
		return ServiceResult{}, err
	}
	// The harness records one receipt per handled request; match the exact
	// request id so a concurrent or stale last-receipt cannot bind the wrong
	// service effect.
	for _, candidate := range c.Harness.Receipts(req.Command.ServiceID) {
		if candidate.Request == rid {
			hr = candidate
		}
	}
	return ServiceResult{
		Status:          hr.Status,
		Success:         hr.Status >= 200 && hr.Status < 500,
		LatencyMS:       float64(hr.FinishedAt-hr.StartedAt) / 1e6,
		Value:           float64(hr.FinishedAt-hr.StartedAt) / 1e6,
		Bytes:           hr.Bytes,
		ServiceSequence: hr.Sequence,
		StartedAt:       hr.StartedAt,
		FinishedAt:      hr.FinishedAt,
		Perturbed:       hr.Perturbed,
	}, nil
}

func (c *HarnessCaller) requestID(cmd Command) string {
	if c.RequestID != nil {
		if id := c.RequestID(cmd); id != "" {
			return id
		}
	}
	if lr := cmd.LogicalRequest; lr != "" {
		return fmt.Sprintf("%s-a%d", lr, cmd.Attempt)
	}
	sum := sha256.Sum256([]byte(cmd.Key()))
	return "attempt-" + hex.EncodeToString(sum[:])[:16]
}

// StaticCaller returns the same result for every call; useful in tests and
// when the service result is produced outside the processor.
func StaticCaller(r ServiceResult) CallFunc {
	return func(context.Context, CallRequest) (ServiceResult, error) { return r, nil }
}

// NewHarnessProcessor wires a running localnet.Harness as the service caller.
// When logPath is empty the receipt log is in-memory; otherwise the durable
// receipt journal at logPath is opened and recovered. The evidence store is
// supplied by the caller (memory-backed or observe.Open on a journal).
func NewHarnessProcessor(h *localnet.Harness, store *observe.Store, logPath string, opts ...Option) (*Processor, error) {
	caller := &HarnessCaller{Harness: h}
	opts = append([]Option{WithCaller(caller)}, opts...)
	if logPath == "" {
		return NewMemory(store, caller, opts...), nil
	}
	return OpenFile(logPath, store, caller, opts...)
}
