package migration

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// fileLock is an advisory exclusive flock on the state directory lock file.
// It serializes concurrent migrators sharing one batch state directory; the
// kernel releases the lock automatically if a process is killed.
type fileLock struct {
	f *os.File
}

func acquireStateLock(stateDir string) (*fileLock, error) {
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(stateDir, LockFileName)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("acquire migration state lock %s: %w (another migration for this batch is running)", path, err)
	}
	return &fileLock{f: f}, nil
}

func (l *fileLock) release() error {
	if l == nil || l.f == nil {
		return nil
	}
	_ = syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
	return l.f.Close()
}
