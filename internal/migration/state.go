package migration

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"drillvector/internal/archive"
)

func batchPath(stateDir string) string     { return filepath.Join(stateDir, BatchFileName) }
func watermarkPath(stateDir string) string { return filepath.Join(stateDir, WatermarkFileName) }

func batchIDFor(pin SourcePin, policy Policy) string {
	return fmt.Sprintf("mig-%s-%s", pin.SHA256[:12], policy.Digest()[:12])
}

func marshalIndent(v any) ([]byte, error) {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

// saveBatch atomically publishes the batch manifest.
func saveBatch(b *BatchState) error {
	raw, err := marshalIndent(b)
	if err != nil {
		return err
	}
	return archive.AtomicWriteFile(batchPath(b.StateDir()), raw, 0o644)
}

// StateDir is a convenience accessor stored on the batch via its path context;
// BatchState itself does not carry the directory, so callers pass paths.
func (b *BatchState) StateDir() string { return b.stateDir }

// loadBatch reads and verifies the pinned manifest. A missing manifest is
// reported as (nil, nil) so callers can create the batch.
func loadBatch(stateDir string) (*BatchState, error) {
	raw, err := os.ReadFile(batchPath(stateDir))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var b BatchState
	if err := json.Unmarshal(raw, &b); err != nil {
		return nil, fmt.Errorf("parse %s: %w", batchPath(stateDir), err)
	}
	if err := b.VerifyDigest(); err != nil {
		return nil, fmt.Errorf("batch manifest %s: %w", batchPath(stateDir), err)
	}
	b.stateDir = stateDir
	return &b, nil
}

// saveWatermark atomically publishes the completion watermark.
func saveWatermark(w *Watermark, stateDir string) error {
	raw, err := marshalIndent(w)
	if err != nil {
		return err
	}
	return archive.AtomicWriteFile(watermarkPath(stateDir), raw, 0o644)
}

// loadWatermark reads and verifies the completion watermark. A missing
// watermark is reported as (nil, nil).
func loadWatermark(stateDir string) (*Watermark, error) {
	raw, err := os.ReadFile(watermarkPath(stateDir))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var w Watermark
	if err := json.Unmarshal(raw, &w); err != nil {
		return nil, fmt.Errorf("parse %s: %w", watermarkPath(stateDir), err)
	}
	if err := w.VerifyDigest(); err != nil {
		return nil, fmt.Errorf("watermark %s: %w", watermarkPath(stateDir), err)
	}
	return &w, nil
}

// StatusReport is the operator-facing view of a state directory.
type StatusReport struct {
	StateDir  string      `json:"state_dir"`
	Status    string      `json:"status"`
	Batch     *BatchState `json:"batch,omitempty"`
	Watermark *Watermark  `json:"watermark,omitempty"`
}

// LoadStatus inspects a migration state directory without taking the lock.
func LoadStatus(stateDir string) (StatusReport, error) {
	report := StatusReport{StateDir: stateDir, Status: "absent"}
	b, err := loadBatch(stateDir)
	if err != nil {
		return report, err
	}
	if b != nil {
		report.Batch = b
		report.Status = b.State
	}
	w, err := loadWatermark(stateDir)
	if err != nil {
		return report, err
	}
	if w != nil {
		report.Watermark = w
		report.Status = StateCompleted
	}
	return report, nil
}
