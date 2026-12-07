package migration

import (
	"errors"
	"path/filepath"
)

// ErrMissingSource is returned when a rollback/verification request names no
// legacy source file.
var ErrMissingSource = errors.New("rollback requires -in source v1 path")

// RollbackConfig locates the pinned batch and optionally copies the untouched
// original bytes to a rollback target.
type RollbackConfig struct {
	SourcePath  string
	StateDir    string
	JournalPath string
	CopyTo      string
}

// RollbackReceipt proves that rollback can still read the original v1 bytes
// exactly as pinned.
type RollbackReceipt struct {
	Status                string    `json:"status"`
	Source                SourcePin `json:"source"`
	StateDir              string    `json:"state_dir"`
	BatchID               string    `json:"batch_id,omitempty"`
	WatermarkPublished    bool      `json:"watermark_published"`
	DigestMatchesBatch    bool      `json:"digest_matches_batch"`
	OriginalBytesReadable bool      `json:"original_bytes_readable"`
	CopiedTo              string    `json:"copied_to,omitempty"`
	CopySHA256            string    `json:"copy_sha256,omitempty"`
}

// VerifyRollback re-fingerprints the source and checks it against the batch
// manifest and watermark. The migration never writes to the source, so the
// original bytes remain the rollback path; this receipt is the proof.
func VerifyRollback(cfg RollbackConfig) (*RollbackReceipt, error) {
	if cfg.SourcePath == "" {
		return nil, ErrMissingSource
	}
	stateDir := cfg.StateDir
	if stateDir == "" && cfg.JournalPath != "" {
		stateDir = DefaultStateDir(cfg.JournalPath)
	}

	pin, err := FingerprintSource(cfg.SourcePath)
	if err != nil {
		return nil, err
	}
	receipt := &RollbackReceipt{
		Status:                "verified-original-bytes",
		Source:                pin,
		StateDir:              stateDir,
		OriginalBytesReadable: true,
	}

	if stateDir != "" {
		report, err := LoadStatus(stateDir)
		if err != nil {
			return nil, err
		}
		if report.Batch != nil {
			receipt.BatchID = report.Batch.BatchID
			if err := checkSourcePin(report.Batch.Source, pin); err != nil {
				return nil, err
			}
			receipt.DigestMatchesBatch = true
		}
		if report.Watermark != nil {
			receipt.WatermarkPublished = true
			if report.Watermark.Source.SHA256 != pin.SHA256 || report.Watermark.Source.SizeBytes != pin.SizeBytes {
				return nil, &PinMismatchError{Field: "watermark.source", Pinned: report.Watermark.Source.SHA256, Actual: pin.SHA256}
			}
		}
	}

	if cfg.CopyTo != "" {
		if err := CopySourceBytes(pin, cfg.CopyTo); err != nil {
			return nil, err
		}
		copied, err := FingerprintSource(cfg.CopyTo)
		if err != nil {
			return nil, err
		}
		if copied.SHA256 != pin.SHA256 {
			return nil, &PinMismatchError{Field: "rollback-copy.sha256", Pinned: pin.SHA256, Actual: copied.SHA256}
		}
		receipt.CopiedTo = filepath.Clean(cfg.CopyTo)
		receipt.CopySHA256 = copied.SHA256
	}
	return receipt, nil
}
