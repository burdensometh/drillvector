package waves

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"drillvector/internal/model"
)

// positionKey identifies an immutable fact source position.
func positionKey(source string, seq uint64) string {
	return source + "\x00" + strconv.FormatUint(seq, 10)
}

type position struct {
	ID         string
	Digest     string
	Generation int64
}

// Book is an append-only, checksummed log of immutable wave facts. It mirrors
// the evidence store's identity and generation contracts: a source position
// is bound to one content digest, appends advance the generation, and
// SnapshotAt pins a prefix for reproducible recomputation.
type Book struct {
	mu         sync.RWMutex
	facts      []Fact
	byID       map[string]int
	positions  map[string]position
	generation int64
	path       string
}

// NewBook creates an in-memory wave fact book.
func NewBook() *Book {
	return &Book{byID: map[string]int{}, positions: map[string]position{}}
}

// OpenBook opens a checksummed wave fact JSONL journal. A missing file yields
// an empty book bound to that path so subsequent appends persist.
func OpenBook(path string) (*Book, error) {
	b := NewBook()
	b.path = path
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return b, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	scan := bufio.NewScanner(f)
	buf := make([]byte, 0, 64*1024)
	scan.Buffer(buf, 4*1024*1024)
	line := 0
	for scan.Scan() {
		line++
		raw := bytes.TrimSpace(scan.Bytes())
		if len(raw) == 0 {
			continue
		}
		var env envelope
		if err := json.Unmarshal(raw, &env); err != nil {
			return nil, fmt.Errorf("wave journal line %d: %w", line, err)
		}
		if env.Version != 1 {
			return nil, fmt.Errorf("wave journal line %d: unsupported version %d", line, env.Version)
		}
		if err := verifyEnvelope(env); err != nil {
			return nil, fmt.Errorf("wave journal line %d: %w", line, err)
		}
		if _, err := b.appendLocked(env.Fact, false); err != nil {
			return nil, fmt.Errorf("wave journal line %d: %w", line, err)
		}
	}
	if err := scan.Err(); err != nil {
		return nil, err
	}
	return b, nil
}

type envelope struct {
	Version  int    `json:"version"`
	Fact     Fact   `json:"fact"`
	Checksum string `json:"checksum"`
}

func makeEnvelope(f Fact) (envelope, error) {
	d, err := factDigest(f)
	return envelope{Version: 1, Fact: f, Checksum: d}, err
}

func verifyEnvelope(env envelope) error {
	d, err := factDigest(env.Fact)
	if err != nil {
		return err
	}
	if d != env.Checksum {
		return errors.New("wave fact checksum mismatch")
	}
	return nil
}

type conflictError struct {
	Source   string
	Sequence uint64
}

func (e conflictError) Error() string {
	return fmt.Sprintf("wave fact source %s sequence %d conflicts with existing fact", e.Source, e.Sequence)
}

// Append validates and appends a fact. Duplicate source positions with
// identical content return the first receipt (Duplicate=true) without
// advancing the generation; conflicting content is rejected.
func (b *Book) Append(f Fact) (Receipt, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.appendLocked(f, true)
}

func (b *Book) appendLocked(f Fact, persist bool) (Receipt, error) {
	if err := ValidateFact(f); err != nil {
		return Receipt{}, err
	}
	d, err := factDigest(f)
	if err != nil {
		return Receipt{}, err
	}
	key := positionKey(f.Source, f.Sequence)
	if p, ok := b.positions[key]; ok {
		if p.Digest != d {
			return Receipt{}, conflictError{f.Source, f.Sequence}
		}
		return Receipt{ID: p.ID, Source: f.Source, Sequence: f.Sequence, Generation: p.Generation, Digest: p.Digest, Duplicate: true}, nil
	}
	if idx, ok := b.byID[f.ID]; ok {
		priorD, _ := factDigest(b.facts[idx])
		if priorD != d {
			return Receipt{}, fmt.Errorf("wave fact id %s conflicts", f.ID)
		}
		p := b.positions[positionKey(b.facts[idx].Source, b.facts[idx].Sequence)]
		return Receipt{ID: f.ID, Source: f.Source, Sequence: f.Sequence, Generation: p.Generation, Digest: d, Duplicate: true}, nil
	}
	if persist && b.path != "" {
		if err := appendFile(b.path, f); err != nil {
			return Receipt{}, err
		}
	}
	b.generation++
	b.facts = append(b.facts, f)
	b.byID[f.ID] = len(b.facts) - 1
	b.positions[key] = position{ID: f.ID, Digest: d, Generation: b.generation}
	return Receipt{ID: f.ID, Source: f.Source, Sequence: f.Sequence, Generation: b.generation, Digest: d}, nil
}

func appendFile(path string, f Fact) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	env, err := makeEnvelope(f)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return err
	}
	fh, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer fh.Close()
	if _, err := fh.Write(append(raw, '\n')); err != nil {
		return err
	}
	return fh.Sync()
}

// Snapshot returns the current canonically ordered fact view.
func (b *Book) Snapshot() BookSnapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()
	facts := sortFacts(b.facts)
	d, _ := model.CanonicalDigest(facts)
	return BookSnapshot{Generation: b.generation, Digest: d, Count: len(facts), Facts: facts}
}

// SnapshotAt returns the prefix appended through generation g. Generation is
// the append counter, so generation g contains exactly the first g accepts.
func (b *Book) SnapshotAt(g int64) (BookSnapshot, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if g < 0 || g > b.generation {
		return BookSnapshot{}, fmt.Errorf("wave book generation %d unavailable (current %d)", g, b.generation)
	}
	facts := sortFacts(b.facts[:g])
	d, _ := model.CanonicalDigest(facts)
	return BookSnapshot{Generation: g, Digest: d, Count: len(facts), Facts: facts}, nil
}

// Generation returns the current append generation.
func (b *Book) Generation() int64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.generation
}

// Count returns the number of accepted facts.
func (b *Book) Count() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.facts)
}

// Verify checks index and checksum consistency.
func (b *Book) Verify() error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if len(b.facts) != len(b.byID) || len(b.facts) != len(b.positions) {
		return errors.New("wave book indexes disagree")
	}
	for i, f := range b.facts {
		if b.byID[f.ID] != i {
			return fmt.Errorf("id index mismatch for wave fact %s", f.ID)
		}
		d, _ := factDigest(f)
		p, ok := b.positions[positionKey(f.Source, f.Sequence)]
		if !ok || p.Digest != d {
			return fmt.Errorf("position index mismatch for wave fact %s", f.ID)
		}
	}
	return nil
}

// WriteJSONL writes the snapshot facts as a checksummed journal to w. It is
// useful for exporting a frozen fact set.
func WriteJSONL(w io.Writer, snap BookSnapshot) error {
	enc := json.NewEncoder(w)
	for _, f := range snap.Facts {
		env, err := makeEnvelope(f)
		if err != nil {
			return err
		}
		if err := enc.Encode(env); err != nil {
			return err
		}
	}
	return nil
}
