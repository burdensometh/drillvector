// Package processor implements the local request processor.
//
// After the local processor has completed a request, two independent
// interruptions are possible: the evidence write can fail or be cut off, and
// the success response can be lost. This package collapses the logical
// request, the concrete attempt, the observed service result and the
// perturbation identity into a single durable Receipt that is committed with
// one append-and-fsync.
//
// Identity and idempotency rules:
//
//   - One attempt is identified by its AttemptKey, derived from
//     (LogicalRequest, Attempt) when no explicit key is supplied.
//   - Resending the same attempt with the same content returns the first
//     committed receipt, including its first evidence generation; no new
//     evidence row, sequence or generation is allocated and the service is
//     not executed again.
//   - The same attempt key with different content fails with a ConflictError
//     and mutates nothing.
//   - A legitimate next retry is a different Attempt (and therefore a different
//     key): it receives its own receipt, source position and evidence
//     generation while sharing the LogicalRequest.
//   - Reopening the receipt journal rebuilds the index and watermarks and
//     reconciles every committed receipt's evidence into the evidence store,
//     so an interruption between the evidence write and the receipt commit
//     cannot lose an already observed service effect.
//
// The source watermark (the highest committed Sequence per Source) advances
// only when a previously unseen attempt is committed for the first time.
package processor

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"drillvector/internal/model"
)

const (
	// ReceiptVersion is the receipt journal envelope version.
	ReceiptVersion = 1
	// ReceiptFileName is the default receipt journal file name inside a dir.
	ReceiptFileName = "receipts.v1.jsonl"
	// EvidenceFileName is the conventional evidence journal file name.
	EvidenceFileName = "evidence.v2.jsonl"

	// DefaultSource is used when a command omits its source identity.
	DefaultSource = "local-processor"
	// DefaultMetric is used when a command omits the measured metric.
	DefaultMetric = "latency_ms"
)

// ErrConflict marks an attempt key reused with different content.
var ErrConflict = errors.New("processor: attempt key conflicts with different content")

// ConflictError is returned when a resend carries content that differs from
// the content first committed under the same attempt key.
type ConflictError struct {
	// Key is the attempt identity that collided.
	Key string
	// ExistingDigest is the request digest stored with the first receipt.
	ExistingDigest string
	// IncomingDigest is the digest of the conflicting resend.
	IncomingDigest string
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("%s: key=%s existing=%s incoming=%s", ErrConflict, e.Key, short(e.ExistingDigest), short(e.IncomingDigest))
}

// Unwrap makes errors.Is(err, ErrConflict) succeed.
func (e *ConflictError) Unwrap() error { return ErrConflict }

// IsConflict reports whether err is an attempt content conflict.
func IsConflict(err error) bool { return errors.Is(err, ErrConflict) }

func short(d string) string {
	if len(d) <= 12 {
		return d
	}
	return d[:12]
}

// ServiceResult is the observed outcome of the local service call for one
// attempt. It is part of the durable commit bundle.
type ServiceResult struct {
	Status          int     `json:"status"`
	Success         bool    `json:"success"`
	LatencyMS       float64 `json:"latency_ms,omitempty"`
	Value           float64 `json:"value,omitempty"`
	Bytes           int     `json:"bytes,omitempty"`
	ServiceSequence uint64  `json:"service_sequence,omitempty"`
	StartedAt       int64   `json:"started_at,omitempty"`
	FinishedAt      int64   `json:"finished_at,omitempty"`
	Perturbed       bool    `json:"perturbed,omitempty"`
	Payload         string  `json:"payload,omitempty"`
}

// Command is one processing submission. Either Result is supplied directly
// (the processor commits an already observed completion) or a Caller is
// configured and the processor invokes the local service to obtain it.
//
// Command is also available as Request for callers that prefer that name.
type Command struct {
	// AttemptKey is the idempotency identity of this exact attempt. Empty
	// derives a stable key from LogicalRequest and Attempt (see
	// LogicalAttemptKey).
	AttemptKey string `json:"attempt_key,omitempty"`

	// LogicalRequest is the logical request identity shared by all retries.
	LogicalRequest string `json:"logical_request,omitempty"`
	// Attempt is the 1-based attempt number within the logical request.
	Attempt int `json:"attempt,omitempty"`

	// Source is the evidence source identity; Sequence is its per-source
	// position. When Sequence is zero the processor allocates
	// watermark(source)+1 at the first commit.
	Source   string `json:"source,omitempty"`
	Sequence uint64 `json:"sequence,omitempty"`

	ServiceID string `json:"service_id,omitempty"`
	UnitID    string `json:"unit_id,omitempty"`
	Metric    string `json:"metric,omitempty"`

	// EventTime and ObservedAt are nanoseconds since epoch. Zero is resolved
	// from the processor clock / EventTime at commit time.
	EventTime  int64 `json:"event_time,omitempty"`
	ObservedAt int64 `json:"observed_at,omitempty"`

	// PerturbationID is the identity of the perturbation active for this
	// attempt (empty for an unperturbed / control observation).
	PerturbationID string `json:"perturbation_id,omitempty"`

	// Result is the observed service result. A nil Result with a configured
	// Caller triggers a service call; a non-nil Result is committed as given.
	Result *ServiceResult `json:"result,omitempty"`

	// Evidence optionally supplies the fully formed evidence row. When set it
	// is committed verbatim (its identity fields take precedence for the
	// evidence binding) and the flat identity fields are only used for the
	// request fingerprint.
	Evidence *model.Evidence `json:"evidence,omitempty"`

	EvidenceID string            `json:"evidence_id,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

// Request is an alias of Command.
type Request = Command

// Receipt is the single persistent commit record for one attempt. All four
// committed identities are first-class fields; the embedded ServiceResult is
// promoted so callers can read receipt.Status / receipt.LatencyMS directly,
// and Result carries the same bundle under its JSON name.
type Receipt struct {
	Version int    `json:"version"`
	ID      string `json:"id"`
	// AttemptKey is the idempotency key this receipt commits.
	AttemptKey string `json:"attempt_key"`
	// RequestDigest fingerprints the submitted command content used for
	// same-key conflict detection.
	RequestDigest string `json:"request_digest"`

	// LogicalRequest, Attempt, Source and Sequence identify the logical
	// request and the concrete attempt position.
	LogicalRequest string `json:"logical_request"`
	Attempt        int    `json:"attempt"`
	Source         string `json:"source"`
	Sequence       uint64 `json:"sequence"`

	ServiceID  string `json:"service_id"`
	UnitID     string `json:"unit_id"`
	Metric     string `json:"metric"`
	EventTime  int64  `json:"event_time"`
	ObservedAt int64  `json:"observed_at"`

	// PerturbationID is the committed perturbation identity.
	PerturbationID string `json:"perturbation_id"`

	// ServiceResult is the committed service outcome (nested form).
	Result ServiceResult `json:"result"`
	// ServiceResult is also embedded for promoted field access and inline
	// JSON fields (status, success, latency_ms, ...).
	ServiceResult

	// Evidence is the exact immutable evidence row bound to this receipt.
	Evidence model.Evidence `json:"evidence"`
	// EvidenceID and EvidenceDigest bind the evidence row; Generation is the
	// first evidence generation assigned when the attempt was first committed.
	EvidenceID     string `json:"evidence_id"`
	EvidenceDigest string `json:"evidence_digest"`
	// Digest mirrors EvidenceDigest for callers that use the observe naming.
	Digest     string `json:"digest,omitempty"`
	Generation int64  `json:"generation"`

	Attributes  map[string]string `json:"attributes,omitempty"`
	CommittedAt int64             `json:"committed_at"`

	// Duplicate is a response-only marker: true when a resend returned the
	// first receipt. It is always serialized (like observe.Receipt) and is
	// false on every persisted first-commit record.
	Duplicate bool `json:"duplicate"`
}

// CommitReceipt and ProcessReceipt are descriptive aliases of Receipt.
type CommitReceipt = Receipt
type ProcessReceipt = Receipt

// LogicalAttemptKey returns the canonical idempotency key for a logical
// request and its attempt number.
func LogicalAttemptKey(logicalRequest string, attempt int) string {
	return logicalRequest + "\x00attempt\x00" + strconv.Itoa(attempt)
}

// Key returns the attempt idempotency key.
func (c Command) Key() string {
	if k := strings.TrimSpace(c.AttemptKey); k != "" {
		return k
	}
	return LogicalAttemptKey(strings.TrimSpace(c.LogicalRequest), c.Attempt)
}

// ReceiptID derives the stable receipt id for an attempt key. The same key
// always maps to the same id, including across journal reloads.
func ReceiptID(key string) string {
	sum := sha256.Sum256([]byte("receipt\x00" + key))
	return "rcpt-" + hex.EncodeToString(sum[:])[:16]
}

// EvidenceIDFor derives the conventional evidence id for a command, matching
// the scheduler convention "<logical-request>-a<attempt>".
func EvidenceIDFor(c Command) string {
	if id := strings.TrimSpace(c.EvidenceID); id != "" {
		return id
	}
	if c.Evidence != nil && strings.TrimSpace(c.Evidence.ID) != "" {
		return c.Evidence.ID
	}
	if lr := strings.TrimSpace(c.LogicalRequest); lr != "" {
		return fmt.Sprintf("%s-a%d", lr, c.Attempt)
	}
	sum := sha256.Sum256([]byte(c.Key()))
	return "ev-" + hex.EncodeToString(sum[:])[:16]
}

// normalize applies deterministic defaults and trims identity fields. It does
// not resolve clock-dependent timestamps.
func normalize(c Command) Command {
	c.AttemptKey = strings.TrimSpace(c.AttemptKey)
	c.LogicalRequest = strings.TrimSpace(c.LogicalRequest)
	c.Source = strings.TrimSpace(c.Source)
	c.ServiceID = strings.TrimSpace(c.ServiceID)
	c.UnitID = strings.TrimSpace(c.UnitID)
	c.Metric = strings.TrimSpace(c.Metric)
	c.PerturbationID = strings.TrimSpace(c.PerturbationID)
	c.EvidenceID = strings.TrimSpace(c.EvidenceID)
	if c.Attempt == 0 && c.AttemptKey == "" {
		c.Attempt = 1
	}
	if c.Source == "" {
		c.Source = DefaultSource
	}
	if c.Metric == "" {
		c.Metric = DefaultMetric
	}
	if c.Attributes == nil {
		c.Attributes = map[string]string{}
	}
	return c
}

func validateCommand(c Command) error {
	if c.LogicalRequest == "" && c.AttemptKey == "" {
		return errors.New("processor: logical request or attempt key is required")
	}
	if c.ServiceID == "" {
		return errors.New("processor: service id is required")
	}
	if c.Attempt < 0 {
		return errors.New("processor: attempt must be non-negative")
	}
	if c.Evidence == nil && c.UnitID == "" {
		return errors.New("processor: unit id is required")
	}
	if c.Sequence == 0 && c.Evidence != nil {
		return errors.New("processor: evidence sequence is required when supplying evidence")
	}
	if c.Result != nil {
		if err := validateResult(*c.Result); err != nil {
			return err
		}
	}
	return nil
}

func validateResult(r ServiceResult) error {
	if math.IsNaN(r.Value) || math.IsInf(r.Value, 0) {
		return errors.New("processor: service result value is not finite")
	}
	if math.IsNaN(r.LatencyMS) || math.IsInf(r.LatencyMS, 0) {
		return errors.New("processor: service result latency is not finite")
	}
	return nil
}

// requestDigest fingerprints the command content used for conflict checks.
func requestDigest(c Command) (string, error) {
	d, err := model.CanonicalDigest(c)
	if err != nil {
		return "", fmt.Errorf("processor: request digest: %w", err)
	}
	return d, nil
}

// evidenceDigest mirrors observe's normalization (nil attributes become an
// empty map) so the processor can pre-compute the same checksum the store
// records.
func evidenceDigest(e model.Evidence) (string, error) {
	cp := e
	if cp.Attributes == nil {
		cp.Attributes = map[string]string{}
	}
	return model.CanonicalDigest(cp)
}

// buildEvidence constructs the immutable evidence row for a flat command.
func buildEvidence(c Command, seq uint64, id string, r ServiceResult, eventTime, observedAt int64) model.Evidence {
	value := r.Value
	if value == 0 {
		value = r.LatencyMS
	}
	return model.Evidence{
		ID:             id,
		Source:         c.Source,
		Sequence:       seq,
		ObservedAt:     observedAt,
		EventTime:      eventTime,
		Kind:           model.RequestEvidence,
		ServiceID:      c.ServiceID,
		UnitID:         c.UnitID,
		LogicalRequest: c.LogicalRequest,
		Attempt:        c.Attempt,
		Metric:         c.Metric,
		Value:          value,
		Success:        r.Success,
		PerturbationID: c.PerturbationID,
		Attributes:     c.Attributes,
	}
}

// resultFromEvidence synthesizes a ServiceResult from an evidence row when the
// caller did not provide the richer service result bundle.
func resultFromEvidence(e model.Evidence) ServiceResult {
	r := ServiceResult{
		Success:         e.Success,
		Value:           e.Value,
		LatencyMS:       e.Value,
		Perturbed:       e.PerturbationID != "",
		StartedAt:       e.ObservedAt,
		FinishedAt:      e.ObservedAt,
		ServiceSequence: e.Sequence,
	}
	if raw := e.Attributes["status"]; raw != "" {
		if status, err := strconv.Atoi(raw); err == nil {
			r.Status = status
		}
	}
	return r
}
