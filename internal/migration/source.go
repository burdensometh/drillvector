package migration

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"drillvector/internal/observe"
)

// PinMismatchError means a reopened batch no longer matches the bytes or
// policy it pinned. The batch must not silently re-baseline.
type PinMismatchError struct {
	Field  string
	Pinned string
	Actual string
}

func (e *PinMismatchError) Error() string {
	return fmt.Sprintf("migration pin mismatch for %s: pinned %s but current %s", e.Field, e.Pinned, e.Actual)
}

// PolicyMismatchError means the requested policy differs from the one pinned
// by the existing batch manifest.
type PolicyMismatchError struct {
	PinnedDigest    string
	RequestedDigest string
}

func (e *PolicyMismatchError) Error() string {
	return fmt.Sprintf("migration policy mismatch: batch pins %s but run requests %s; start a new batch state directory to change policy", e.PinnedDigest, e.RequestedDigest)
}

// FingerprintSource hashes the complete source bytes and counts valid v1
// records. The file is only ever opened read-only.
func FingerprintSource(path string) (SourcePin, error) {
	info, err := os.Stat(path)
	if err != nil {
		return SourcePin{}, err
	}
	if info.IsDir() {
		return SourcePin{}, fmt.Errorf("source %s is a directory", path)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return SourcePin{}, err
	}
	f, err := os.Open(path)
	if err != nil {
		return SourcePin{}, err
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		_ = f.Close()
		return SourcePin{}, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		return SourcePin{}, err
	}
	records, err := observe.ScanV1(f, nil)
	closeErr := f.Close()
	if err != nil {
		return SourcePin{}, err
	}
	if closeErr != nil {
		return SourcePin{}, closeErr
	}
	return SourcePin{
		Path:      path,
		AbsPath:   abs,
		SHA256:    hex.EncodeToString(h.Sum(nil)),
		SizeBytes: info.Size(),
		Records:   records,
	}, nil
}

// EnsureSourceReadOnly enforces the post-completion immutability guarantee.
func EnsureSourceReadOnly(pin SourcePin) error {
	info, err := os.Stat(pin.AbsPath)
	if err != nil {
		return err
	}
	if info.Mode().Perm()&0o222 == 0 {
		return nil
	}
	if err := os.Chmod(pin.AbsPath, 0o444); err != nil {
		return fmt.Errorf("chmod read-only %s: %w", pin.AbsPath, err)
	}
	return nil
}

// CopySourceBytes streams the pinned original bytes to dst without
// transforming them.
func CopySourceBytes(pin SourcePin, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	in, err := os.Open(pin.AbsPath)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
