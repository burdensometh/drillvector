package archive

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"drillvector/internal/model"
	"drillvector/internal/replay"
)

type Manifest struct {
	Version   int                    `json:"version"`
	Topology  model.TopologySnapshot `json:"topology"`
	Plans     []model.Plan           `json:"plans"`
	Replays   []replay.Record        `json:"replays"`
	CreatedAt int64                  `json:"created_at"`
	Digest    string                 `json:"digest"`
}
type FileEntry struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}
type BundleReceipt struct {
	Root           string      `json:"root"`
	ManifestDigest string      `json:"manifest_digest"`
	Files          []FileEntry `json:"files"`
}
type Store struct {
	mu   sync.Mutex
	Root string
}

func (s *Store) WriteManifest(m Manifest) (BundleReceipt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Root == "" {
		return BundleReceipt{}, errors.New("archive root is required")
	}
	if m.Version == 0 {
		m.Version = 2
	}
	m.Digest = ""
	d, err := model.CanonicalDigest(m)
	if err != nil {
		return BundleReceipt{}, err
	}
	m.Digest = d
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return BundleReceipt{}, err
	}
	raw = append(raw, '\n')
	path := filepath.Join(s.Root, "manifest.v2.json")
	if err := atomicWrite(path, raw, 0o644); err != nil {
		return BundleReceipt{}, err
	}
	files, err := Scan(s.Root)
	if err != nil {
		return BundleReceipt{}, err
	}
	return BundleReceipt{Root: s.Root, ManifestDigest: d, Files: files}, nil
}

func (s *Store) ReadManifest() (Manifest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := os.ReadFile(filepath.Join(s.Root, "manifest.v2.json"))
	if err != nil {
		return Manifest{}, err
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return Manifest{}, err
	}
	expected := m.Digest
	m.Digest = ""
	actual, err := model.CanonicalDigest(m)
	if err != nil {
		return Manifest{}, err
	}
	if expected != actual {
		return Manifest{}, errors.New("archive manifest digest mismatch")
	}
	m.Digest = expected
	return m, nil
}

// AtomicWriteFile durably publishes data at path via a temp file in the same
// directory, fsync, atomic rename and directory fsync. Callers use it for
// batch manifests and completion watermarks so an interrupted process can never
// observe a half-written control record.
func AtomicWriteFile(path string, data []byte, mode os.FileMode) error {
	return atomicWrite(path, data, mode)
}

func atomicWrite(path string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".drillvector-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	ok := false
	defer func() {
		tmp.Close()
		if !ok {
			_ = os.Remove(name)
		}
	}()
	if err := tmp.Chmod(mode); err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	ok = true
	return syncDir(filepath.Dir(path))
}

func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func Scan(root string) ([]FileEntry, error) {
	var out []FileEntry
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if strings.HasPrefix(rel, ".") {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		h := sha256.New()
		_, copyErr := io.Copy(h, f)
		closeErr := f.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
		out = append(out, FileEntry{Path: rel, Size: info.Size(), SHA256: hex.EncodeToString(h.Sum(nil))})
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

func Verify(root string, expected []FileEntry) error {
	actual, err := Scan(root)
	if err != nil {
		return err
	}
	by := map[string]FileEntry{}
	for _, x := range actual {
		by[x.Path] = x
	}
	for _, x := range expected {
		a, ok := by[x.Path]
		if !ok {
			return fmt.Errorf("missing archive file %s", x.Path)
		}
		if a.Size != x.Size || a.SHA256 != x.SHA256 {
			return fmt.Errorf("archive file %s changed", x.Path)
		}
		delete(by, x.Path)
	}
	if len(by) > 0 {
		names := make([]string, 0, len(by))
		for k := range by {
			names = append(names, k)
		}
		sort.Strings(names)
		return fmt.Errorf("archive contains unexpected files: %s", strings.Join(names, ", "))
	}
	return nil
}

// RecoverJSONL truncates an incomplete final line but rejects corruption in
// any earlier line. The caller supplies a syntax-only decoder so domain-level
// validation remains with the owning package.
func RecoverJSONL(path string, valid func([]byte) error) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	scan := bufio.NewScanner(f)
	scan.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	offset := int64(0)
	lastGood := int64(0)
	line := 0
	for scan.Scan() {
		line++
		raw := append([]byte(nil), scan.Bytes()...)
		offset += int64(len(raw)) + 1
		if err := valid(raw); err != nil {
			f.Close()
			info, statErr := os.Stat(path)
			if statErr != nil {
				return 0, statErr
			}
			if offset >= info.Size() {
				return lastGood, os.Truncate(path, lastGood)
			}
			return lastGood, fmt.Errorf("corrupt line %d: %w", line, err)
		}
		lastGood = offset
	}
	if err := scan.Err(); err != nil {
		f.Close()
		return lastGood, err
	}
	if err := f.Close(); err != nil {
		return lastGood, err
	}
	return lastGood, nil
}
