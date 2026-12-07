package migration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"drillvector/internal/model"
	"drillvector/internal/observe"
)

// Run executes a batch migration. It creates and pins the batch manifest on
// first run and resumes the pinned batch on subsequent runs. The returned
// error is non-nil when the batch could not reach its watermark; the state
// directory and the durable ledger prefix remain usable for resume.
func Run(ctx context.Context, cfg Config) (*Result, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	lock, err := acquireStateLock(cfg.StateDir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = lock.release() }()

	pin, err := FingerprintSource(cfg.SourcePath)
	if err != nil {
		return nil, fmt.Errorf("fingerprint source %s: %w", cfg.SourcePath, err)
	}

	absJournal := cfg.JournalPath
	if absJournal != "" {
		absJournal, err = filepath.Abs(absJournal)
		if err != nil {
			return nil, err
		}
	} else if cfg.Store != nil {
		absJournal = cfg.Store.Path()
	}

	batch, err := loadBatch(cfg.StateDir)
	if err != nil {
		return nil, err
	}
	resumed := batch != nil
	if batch == nil {
		batch = &BatchState{
			Version:      FormatVersion,
			Kind:         BatchKind,
			BatchID:      batchIDFor(pin, cfg.Policy),
			CreatedAt:    cfg.Now(),
			Source:       pin,
			Policy:       cfg.Policy,
			PolicyDigest: cfg.Policy.Digest(),
			JournalPath:  absJournal,
			RecordsTotal: pin.Records,
			State:        StateRunning,
		}
		batch.Digest = batch.DigestOf()
		batch.stateDir = cfg.StateDir
		if err := saveBatch(batch); err != nil {
			return nil, fmt.Errorf("publish pinned batch manifest: %w", err)
		}
	} else {
		if err := checkSourcePin(batch.Source, pin); err != nil {
			return nil, err
		}
		if batch.PolicyDigest != cfg.Policy.Digest() || batch.Policy != cfg.Policy {
			return nil, &PolicyMismatchError{PinnedDigest: batch.PolicyDigest, RequestedDigest: cfg.Policy.Digest()}
		}
		if absJournal != "" && batch.JournalPath != "" && filepath.Clean(batch.JournalPath) != filepath.Clean(absJournal) {
			return nil, &PinMismatchError{Field: "journal_path", Pinned: batch.JournalPath, Actual: absJournal}
		}
		if batch.State != StateCompleted {
			batch.State = StateRunning
			batch.Digest = batch.DigestOf()
			if err := saveBatch(batch); err != nil {
				return nil, err
			}
		}
	}

	// A valid watermark means the batch already reached its completion point.
	// Re-run is an idempotent verification, never a second migration.
	wm, err := loadWatermark(cfg.StateDir)
	if err != nil {
		return nil, err
	}
	if wm != nil {
		if wm.BatchID != batch.BatchID {
			return nil, fmt.Errorf("watermark batch %q does not match manifest batch %q", wm.BatchID, batch.BatchID)
		}
		store, err := openLedger(cfg)
		if err != nil {
			return nil, err
		}
		if err := store.Verify(); err != nil {
			return nil, fmt.Errorf("verify completed ledger: %w", err)
		}
		snap := store.Snapshot()
		// Reconcile the manifest if a crash landed between the atomic
		// watermark publish and the batch state finalization.
		if batch.State != StateCompleted || batch.WatermarkDigest != wm.Digest {
			batch.State = StateCompleted
			batch.WatermarkDigest = wm.Digest
			batch.Digest = batch.DigestOf()
			if err := saveBatch(batch); err != nil {
				return nil, fmt.Errorf("reconcile completed batch manifest: %w", err)
			}
		}
		ro := false
		if cfg.LockSourceAfterDone {
			if err := EnsureSourceReadOnly(pin); err != nil {
				return nil, err
			}
			ro = true
		} else {
			ro = sourceIsReadOnly(pin)
		}
		return &Result{
			Status:           StateCompleted,
			BatchID:          batch.BatchID,
			StateDir:         cfg.StateDir,
			Resumed:          true,
			AlreadyConfirmed: wm.RecordsCommitted,
			SourceReadOnly:   ro,
			Source:           pin,
			Policy:           cfg.Policy,
			Journal:          JournalHead{Path: absJournal, Generation: snap.Generation, Count: snap.Count, Digest: snap.Digest},
			Merged:           wm.Merges,
			Batch:            batch,
			Watermark:        wm,
		}, nil
	}

	store, err := openLedger(cfg)
	if err != nil {
		return nil, err
	}

	src, err := os.Open(cfg.SourcePath)
	if err != nil {
		return nil, err
	}
	defer src.Close()

	confirmed, appended, duplicates := 0, 0, 0
	_, err = observe.ScanV1(src, func(seq uint64, _ []byte, rec observe.V1Record) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		e := observe.MapV1EvidenceStatus(rec, cfg.Policy.SourceIdentity, seq, cfg.Policy.StatusPolicy)
		expectedDigest, err := model.CanonicalDigest(e)
		if err != nil {
			return err
		}
		// Resume from the confirmed position: a sealed position with the
		// pinned digest means this record is already durable in the ledger.
		if rcpt, ok := store.PositionReceipt(cfg.Policy.SourceIdentity, seq); ok {
			if rcpt.Digest != expectedDigest {
				return &PinMismatchError{
					Field:  fmt.Sprintf("position %s/%d", cfg.Policy.SourceIdentity, seq),
					Pinned: rcpt.Digest,
					Actual: expectedDigest,
				}
			}
			confirmed++
			return nil
		}
		if cfg.Hooks.BeforeRecord != nil {
			if err := cfg.Hooks.BeforeRecord(seq, rec); err != nil {
				return err
			}
		}
		rcpt, _, err := store.AppendBackfill(e, cfg.Policy.LogicalConflict)
		if err != nil {
			var lce *observe.LogicalConflictError
			if errors.As(err, &lce) {
				return fmt.Errorf("v1 record %d (request %q): %w", seq, rec.Request, err)
			}
			return err
		}
		if rcpt.Duplicate {
			duplicates++
		} else {
			appended++
		}
		if cfg.Hooks.AfterAppend != nil {
			if err := cfg.Hooks.AfterAppend(seq, rcpt); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		// The watermark is deliberately not published. On reopen the ledger
		// prefix and batch pin determine the exact restart position.
		return nil, err
	}

	if err := store.Verify(); err != nil {
		return nil, fmt.Errorf("verify ledger after migration: %w", err)
	}
	snap := store.Snapshot()
	merges := BuildMergeRecords(snap.Events, cfg.Policy.SourceIdentity)

	wm = &Watermark{
		Version:          FormatVersion,
		Kind:             WatermarkKind,
		BatchID:          batch.BatchID,
		PublishedAt:      cfg.Now(),
		Source:           pin,
		PolicyDigest:     cfg.Policy.Digest(),
		RecordsTotal:     pin.Records,
		RecordsCommitted: pin.Records,
		Journal: JournalHead{
			Path:       absJournal,
			Generation: snap.Generation,
			Count:      snap.Count,
			Digest:     snap.Digest,
		},
		MergedRequests: len(merges),
		Merges:         merges,
	}
	wm.Digest = wm.DigestOf()
	if err := saveWatermark(wm, cfg.StateDir); err != nil {
		return nil, fmt.Errorf("atomically publish completion watermark: %w", err)
	}

	batch.State = StateCompleted
	batch.WatermarkDigest = wm.Digest
	batch.Digest = batch.DigestOf()
	if err := saveBatch(batch); err != nil {
		return nil, fmt.Errorf("finalize batch manifest: %w", err)
	}

	ro := false
	if cfg.LockSourceAfterDone {
		if err := EnsureSourceReadOnly(pin); err != nil {
			return nil, err
		}
		ro = true
	} else {
		ro = sourceIsReadOnly(pin)
	}

	return &Result{
		Status:            StateCompleted,
		BatchID:           batch.BatchID,
		StateDir:          cfg.StateDir,
		Resumed:           resumed,
		AlreadyConfirmed:  confirmed,
		Appended:          appended,
		DuplicateReceipts: duplicates,
		SourceReadOnly:    ro,
		Source:            pin,
		Policy:            cfg.Policy,
		Journal: JournalHead{
			Path:       absJournal,
			Generation: snap.Generation,
			Count:      snap.Count,
			Digest:     snap.Digest,
		},
		Merged:    merges,
		Batch:     batch,
		Watermark: wm,
	}, nil
}

func openLedger(cfg Config) (*observe.Store, error) {
	if cfg.Store != nil {
		return cfg.Store, nil
	}
	// OpenRecoverTail truncates a torn final envelope and then replays and
	// checksum-verifies every sealed line.
	s, err := observe.OpenRecoverTail(cfg.JournalPath)
	if err != nil {
		return nil, fmt.Errorf("open v2 journal %s: %w", cfg.JournalPath, err)
	}
	return s, nil
}

func checkSourcePin(pinned, actual SourcePin) error {
	if pinned.SHA256 != actual.SHA256 {
		return &PinMismatchError{Field: "source.sha256", Pinned: pinned.SHA256, Actual: actual.SHA256}
	}
	if pinned.SizeBytes != actual.SizeBytes {
		return &PinMismatchError{Field: "source.size_bytes", Pinned: fmt.Sprintf("%d", pinned.SizeBytes), Actual: fmt.Sprintf("%d", actual.SizeBytes)}
	}
	if pinned.Records != actual.Records {
		return &PinMismatchError{Field: "source.records", Pinned: fmt.Sprintf("%d", pinned.Records), Actual: fmt.Sprintf("%d", actual.Records)}
	}
	return nil
}

func sourceIsReadOnly(pin SourcePin) bool {
	info, err := os.Stat(pin.AbsPath)
	if err != nil {
		return false
	}
	return info.Mode().Perm()&0o222 == 0
}
