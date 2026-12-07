package processor

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"drillvector/internal/model"
)

// envelope is the on-disk receipt journal record. Checksum is the canonical
// SHA-256 of the Receipt value, mirroring the evidence journal envelope.
type envelope struct {
	Version  int     `json:"version"`
	Receipt  Receipt `json:"receipt"`
	Checksum string  `json:"checksum"`
}

// Log is the append-only durable commit log of receipts. A zero path means an
// in-memory log. All methods are safe for concurrent use; the Processor also
// serializes submissions, but the log is independently usable.
type Log struct {
	mu      sync.Mutex
	path    string
	records []Receipt
	byKey   map[string]int
}

// ReceiptLog is a descriptive alias of Log.
type ReceiptLog = Log

// NewMemoryLog creates an in-memory receipt log.
func NewMemoryLog() *Log {
	return &Log{byKey: map[string]int{}}
}

// OpenLog opens (or creates lazily on first append) a durable receipt journal
// and reloads every committed receipt. A truncated final line (a process
// killed mid-append) is dropped; corruption in any earlier line is fatal.
func OpenLog(path string) (*Log, error) {
	if path == "" {
		return nil, errors.New("processor: receipt log path is required")
	}
	l := NewMemoryLog()
	l.path = path
	if err := l.load(); err != nil {
		return nil, err
	}
	return l, nil
}

// OpenReceiptLog is an alias of OpenLog.
var OpenReceiptLog = OpenLog

func (l *Log) load() error {
	f, err := os.Open(l.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return err
	}
	size := info.Size()

	scan := bufio.NewScanner(f)
	buf := make([]byte, 0, 64*1024)
	scan.Buffer(buf, 4*1024*1024)
	line := 0
	offset := int64(0)
	lastGood := int64(0)
	for scan.Scan() {
		line++
		raw := append([]byte(nil), scan.Bytes()...)
		offset += int64(len(raw)) + 1
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 {
			lastGood = offset
			continue
		}
		var env envelope
		if err := json.Unmarshal(trimmed, &env); err != nil {
			return l.repairTail(line, offset, lastGood, size, fmt.Errorf("line %d: %w", line, err))
		}
		if env.Version != ReceiptVersion {
			return l.repairTail(line, offset, lastGood, size, fmt.Errorf("line %d: unsupported receipt version %d", line, env.Version))
		}
		d, err := model.CanonicalDigest(env.Receipt)
		if err != nil {
			return fmt.Errorf("line %d: %w", line, err)
		}
		if d != env.Checksum {
			return l.repairTail(line, offset, lastGood, size, fmt.Errorf("line %d: receipt checksum mismatch", line))
		}
		if env.Receipt.AttemptKey == "" {
			return fmt.Errorf("line %d: receipt has no attempt key", line)
		}
		if _, dup := l.byKey[env.Receipt.AttemptKey]; dup {
			return fmt.Errorf("line %d: duplicate receipt key %s", line, env.Receipt.AttemptKey)
		}
		l.records = append(l.records, env.Receipt)
		l.byKey[env.Receipt.AttemptKey] = len(l.records) - 1
		lastGood = offset
	}
	if err := scan.Err(); err != nil {
		return err
	}
	return nil
}

// repairTail truncates a corrupted final line when it looks like a torn write
// at EOF. Corruption before the last committed offset is returned as an error.
func (l *Log) repairTail(line int, offset, lastGood, size int64, cause error) error {
	if offset >= size && lastGood >= 0 {
		if err := os.Truncate(l.path, lastGood); err != nil {
			return cause
		}
		return nil
	}
	return cause
}

// Path returns the journal path ("" for an in-memory log).
func (l *Log) Path() string { l.mu.Lock(); defer l.mu.Unlock(); return l.path }

// Len returns the number of committed receipts.
func (l *Log) Len() int { l.mu.Lock(); defer l.mu.Unlock(); return len(l.records) }

// Get returns the first receipt committed for an attempt key.
func (l *Log) Get(key string) (Receipt, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	i, ok := l.byKey[key]
	if !ok {
		return Receipt{}, false
	}
	return l.records[i], true
}

// Has reports whether the key has a committed receipt.
func (l *Log) Has(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.byKey[key]
	return ok
}

// All returns a copy of all committed receipts in commit order.
func (l *Log) All() []Receipt {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Receipt(nil), l.records...)
}

// Watermark returns the highest committed Sequence for a source. It advances
// only when a new attempt is committed; duplicate resends never touch it.
func (l *Log) Watermark(source string) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var wm uint64
	for _, r := range l.records {
		if r.Source == source && r.Sequence > wm {
			wm = r.Sequence
		}
	}
	return wm
}

// Watermarks returns per-source committed high-water marks.
func (l *Log) Watermarks() map[string]uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := map[string]uint64{}
	for _, r := range l.records {
		if r.Sequence > out[r.Source] {
			out[r.Source] = r.Sequence
		}
	}
	return out
}

// Append durably commits one receipt. The caller (Processor) holds its own
// serialization lock; Append also rejects duplicate keys defensively.
func (l *Log) Append(r Receipt) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r.AttemptKey == "" {
		return errors.New("processor: receipt attempt key is required")
	}
	if _, ok := l.byKey[r.AttemptKey]; ok {
		return fmt.Errorf("processor: receipt key %s already committed", r.AttemptKey)
	}
	cs, err := model.CanonicalDigest(r)
	if err != nil {
		return err
	}
	env := envelope{Version: ReceiptVersion, Receipt: r, Checksum: cs}
	raw, err := json.Marshal(env)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if l.path != "" {
		if err := appendReceiptFile(l.path, raw); err != nil {
			return err
		}
	}
	l.records = append(l.records, r)
	l.byKey[r.AttemptKey] = len(l.records) - 1
	return nil
}

func appendReceiptFile(path string, raw []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(raw); err != nil {
		return err
	}
	return f.Sync()
}

// Verify replays the in-memory index and checks key uniqueness/order. The
// on-disk envelope checksums are verified while loading via OpenLog.
func (l *Log) Verify() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.records) != len(l.byKey) {
		return errors.New("processor: receipt log indexes disagree")
	}
	seen := map[string]bool{}
	for i, r := range l.records {
		if l.byKey[r.AttemptKey] != i {
			return fmt.Errorf("processor: key index mismatch for %s", r.AttemptKey)
		}
		if seen[r.AttemptKey] {
			return fmt.Errorf("processor: duplicate receipt key %s", r.AttemptKey)
		}
		seen[r.AttemptKey] = true
	}
	return nil
}

// SortedKeys returns committed attempt keys sorted lexicographically.
func (l *Log) SortedKeys() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	keys := make([]string, 0, len(l.byKey))
	for k := range l.byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
