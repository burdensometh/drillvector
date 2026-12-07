// Package migration upgrades frozen v1 JSONL evidence stocks into the
// checksummed v2 journal.
//
// A migration batch pins the exact bytes of the legacy file (SHA-256 and
// size) and the translation/conflict policy before writing a single record.
// Every legacy line is appended to the v2 ledger as its own checksummed
// envelope and fsynced. Only after the full tail is durable and the ledger
// verifies does the engine atomically publish the completion watermark.
//
// Reopening an interrupted batch reloads the pinned manifest, verifies the
// source digest and policy digest, replays the v2 ledger, and continues from
// the positions already confirmed there. Confirmed positions are never
// appended twice and the unprocessed tail is always scanned to the end.
package migration

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"drillvector/internal/observe"
)

const (
	// FormatVersion is the current migration state format version.
	FormatVersion = 1

	BatchKind     = "drillvector-migration-batch"
	WatermarkKind = "drillvector-migration-watermark"

	// StateRunning is a pinned batch that has not yet published its watermark.
	StateRunning = "running"
	// StateCompleted means the atomic watermark is published and verified.
	StateCompleted = "completed"

	BatchFileName     = "batch.json"
	WatermarkFileName = "watermark.json"
	LockFileName      = "lock"
)

// Policy is the pinned state policy for a batch. It covers how the legacy
// numeric status is translated into v2 Success/attributes and how collisions
// with live v2 writes on the same logical request are resolved.
type Policy struct {
	Version         int    `json:"version"`
	SourceIdentity  string `json:"source_identity"`
	StatusPolicy    string `json:"status_policy"`
	LogicalConflict string `json:"logical_conflict"`
	MetricDefault   string `json:"metric_default"`
	IDScheme        string `json:"id_scheme"`
}

// DefaultPolicy returns the frozen transition policy: the original
// ImportV1 status mapping and deterministic merge of logical-request
// overlaps.
func DefaultPolicy() Policy {
	return Policy{
		Version:         FormatVersion,
		SourceIdentity:  "legacy-v1",
		StatusPolicy:    observe.StatusPolicyLegacy,
		LogicalConflict: observe.LogicalConflictMerge,
		MetricDefault:   "latency_ms",
		IDScheme:        "v1-line-sha256-8",
	}
}

// Digest is the canonical SHA-256 of the policy. A resume must present the
// exact same policy digest or it is rejected.
func (p Policy) Digest() string {
	raw, err := json.Marshal(p)
	if err != nil {
		// Policy contains only strings and ints; marshalling cannot fail.
		panic(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Validate checks the policy values the engine knows how to execute.
func (p Policy) Validate() error {
	if p.Version != FormatVersion {
		return fmt.Errorf("unsupported migration policy version %d", p.Version)
	}
	if p.SourceIdentity == "" {
		return errors.New("policy source_identity is required")
	}
	switch p.StatusPolicy {
	case observe.StatusPolicyLegacy, observe.StatusPolicyStrict2xx:
	default:
		return fmt.Errorf("unknown status policy %q", p.StatusPolicy)
	}
	switch p.LogicalConflict {
	case observe.LogicalConflictMerge, observe.LogicalConflictReject:
	default:
		return fmt.Errorf("unknown logical conflict policy %q", p.LogicalConflict)
	}
	if p.MetricDefault == "" {
		return errors.New("policy metric_default is required")
	}
	return nil
}

// SourcePin fixes the exact legacy bytes a batch is allowed to migrate.
type SourcePin struct {
	// Path is the path as supplied by the operator.
	Path string `json:"path"`
	// AbsPath is the resolved absolute path used for process-local checks.
	AbsPath string `json:"abs_path"`
	// SHA256 is the digest of the complete original file bytes.
	SHA256 string `json:"sha256"`
	// SizeBytes is the exact file size at pin time.
	SizeBytes int64 `json:"size_bytes"`
	// Records is the number of non-empty v1 records.
	Records int `json:"records"`
}

// BatchState is the immutable-at-creation batch manifest (its State field is
// advanced to completed when the watermark publishes). Its own Digest covers
// every other field and is verified on load.
type BatchState struct {
	Version         int       `json:"version"`
	Kind            string    `json:"kind"`
	BatchID         string    `json:"batch_id"`
	CreatedAt       time.Time `json:"created_at"`
	Source          SourcePin `json:"source"`
	Policy          Policy    `json:"policy"`
	PolicyDigest    string    `json:"policy_digest"`
	JournalPath     string    `json:"journal_path"`
	RecordsTotal    int       `json:"records_total"`
	State           string    `json:"state"`
	WatermarkDigest string    `json:"watermark_digest,omitempty"`
	Digest          string    `json:"digest"`

	// stateDir is the runtime directory the manifest was loaded from; it is
	// never serialized into the manifest digest.
	stateDir string `json:"-"`
}

// DigestOf returns the self-checksum of b with its Digest field cleared.
func (b BatchState) DigestOf() string {
	c := b
	c.Digest = ""
	raw, err := json.Marshal(c)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// VerifyDigest checks the manifest self-checksum.
func (b BatchState) VerifyDigest() error {
	if b.Digest == "" {
		return errors.New("batch manifest has no digest")
	}
	if got := b.DigestOf(); got != b.Digest {
		return errors.New("batch manifest digest mismatch")
	}
	return nil
}

// JournalHead pins the ledger state observed when the watermark was published.
type JournalHead struct {
	Path       string `json:"path"`
	Generation int64  `json:"generation"`
	Count      int    `json:"count"`
	Digest     string `json:"digest"`
}

// MergeMember is one evidence row participating in a deterministic
// logical-request merge group.
type MergeMember struct {
	EvidenceID string  `json:"evidence_id"`
	Source     string  `json:"source"`
	Sequence   uint64  `json:"sequence"`
	Generation int64   `json:"generation,omitempty"`
	EventTime  int64   `json:"event_time"`
	Attempt    int     `json:"attempt"`
	Value      float64 `json:"value"`
	Success    bool    `json:"success"`
	// Origin is "v1-backfill" for the migrated stock row or "v2-write" for a
	// live write arriving during/around the migration.
	Origin string `json:"origin"`
}

// MergeRecord is the deterministic resolution of a same-logical-request
// overlap between a backfill and live v2 writes. The members are fully
// ordered by a stable key and the first is the canonical projection.
type MergeRecord struct {
	LogicalRequest string        `json:"logical_request"`
	Resolution     string        `json:"resolution"`
	Canonical      MergeMember   `json:"canonical"`
	Members        []MergeMember `json:"members"`
	BackfillIDs    []string      `json:"backfill_ids"`
	LiveIDs        []string      `json:"live_ids"`
}

// Watermark is the atomic completion marker. A watermark existing with a
// valid self-digest means the batch reached its confirmed tail.
type Watermark struct {
	Version          int           `json:"version"`
	Kind             string        `json:"kind"`
	BatchID          string        `json:"batch_id"`
	PublishedAt      time.Time     `json:"published_at"`
	Source           SourcePin     `json:"source"`
	PolicyDigest     string        `json:"policy_digest"`
	RecordsTotal     int           `json:"records_total"`
	RecordsCommitted int           `json:"records_committed"`
	Journal          JournalHead   `json:"journal"`
	MergedRequests   int           `json:"merged_logical_requests"`
	Merges           []MergeRecord `json:"merges,omitempty"`
	Digest           string        `json:"digest"`
}

// DigestOf returns the self-checksum of w with its Digest field cleared.
func (w Watermark) DigestOf() string {
	c := w
	c.Digest = ""
	raw, err := json.Marshal(c)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// VerifyDigest checks the watermark self-checksum.
func (w Watermark) VerifyDigest() error {
	if w.Digest == "" {
		return errors.New("watermark has no digest")
	}
	if got := w.DigestOf(); got != w.Digest {
		return errors.New("watermark digest mismatch")
	}
	return nil
}

// Result is the outcome of a Run (fresh or resumed).
type Result struct {
	Status            string        `json:"status"`
	BatchID           string        `json:"batch_id"`
	StateDir          string        `json:"state_dir"`
	Resumed           bool          `json:"resumed"`
	AlreadyConfirmed  int           `json:"already_confirmed"`
	Appended          int           `json:"appended"`
	DuplicateReceipts int           `json:"duplicate_receipts"`
	SourceReadOnly    bool          `json:"source_read_only"`
	Source            SourcePin     `json:"source"`
	Policy            Policy        `json:"policy"`
	Journal           JournalHead   `json:"journal"`
	Merged            []MergeRecord `json:"merged,omitempty"`
	Batch             *BatchState   `json:"batch,omitempty"`
	Watermark         *Watermark    `json:"watermark,omitempty"`
}

// Hooks allows deterministic fault injection and observation without changing
// the production path. A BeforeRecord error aborts the run before that line
// is appended; the batch remains resumable.
type Hooks struct {
	BeforeRecord func(seq uint64, rec observe.V1Record) error
	AfterAppend  func(seq uint64, receipt observe.Receipt) error
}

// Config configures a migration run.
type Config struct {
	// SourcePath is the frozen v1 JSONL file (opened read-only).
	SourcePath string
	// JournalPath is the checksummed v2 JSONL ledger.
	JournalPath string
	// StateDir holds batch.json, watermark.json and the flock file.
	// Defaults to JournalPath + ".migration".
	StateDir string
	// Policy pins translation and collision resolution. Defaults to
	// DefaultPolicy when zero.
	Policy Policy
	// LockSourceAfterDone chmods the source file to 0444 after the
	// watermark is published. DefaultConfig sets this true.
	LockSourceAfterDone bool
	// Store optionally supplies an already-open ledger (used by in-process
	// tests and embedders). When nil the engine performs torn-tail recovery
	// and opens JournalPath itself.
	Store *observe.Store
	// Hooks for fault injection / progress observation.
	Hooks Hooks
	// Now overrides the clock (tests). Defaults to time.Now UTC.
	Now func() time.Time
}

// DefaultConfig builds the production defaults for an input/output pair.
func DefaultConfig(sourcePath, journalPath string) Config {
	return Config{
		SourcePath:          sourcePath,
		JournalPath:         journalPath,
		StateDir:            DefaultStateDir(journalPath),
		Policy:              DefaultPolicy(),
		LockSourceAfterDone: true,
		Now:                 func() time.Time { return time.Now().UTC() },
	}
}

// DefaultStateDir is the deterministic control directory for a journal.
func DefaultStateDir(journalPath string) string {
	return journalPath + ".migration"
}

func (c *Config) normalize() error {
	if c.SourcePath == "" {
		return errors.New("source v1 path is required")
	}
	if c.JournalPath == "" && c.Store == nil {
		return errors.New("journal path or open store is required")
	}
	if c.Policy == (Policy{}) {
		c.Policy = DefaultPolicy()
	}
	if err := c.Policy.Validate(); err != nil {
		return err
	}
	if c.StateDir == "" && c.JournalPath != "" {
		c.StateDir = DefaultStateDir(c.JournalPath)
	}
	if c.Now == nil {
		c.Now = func() time.Time { return time.Now().UTC() }
	}
	return nil
}
