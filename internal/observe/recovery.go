package observe

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// CheckEnvelopeLine validates one trimmed journal line as a sealed v2
// envelope: version marker plus evidence checksum.
func CheckEnvelopeLine(raw []byte) error {
	var env envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return err
	}
	if env.Version != 2 {
		return fmt.Errorf("unsupported version %d", env.Version)
	}
	return verifyEnvelope(env)
}

// OpenRecoverTail opens a v2 journal like Open, but first removes a torn final
// line left by a process killed mid-append (incomplete JSON). A complete line
// that fails checksum/version validation — tampering or real corruption — is
// always fatal and is never truncated.
func OpenRecoverTail(path string) (*Store, error) {
	if err := recoverTornTail(path); err != nil {
		return nil, err
	}
	return Open(path)
}

func recoverTornTail(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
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
	br := bufio.NewReaderSize(f, 1<<20)
	var consumed, lastGoodEnd int64
	lineNo := 0
	for {
		line, readErr := br.ReadBytes('\n')
		if len(line) == 0 {
			if errors.Is(readErr, io.EOF) {
				break
			}
			if readErr != nil {
				return readErr
			}
			break
		}
		lineNo++
		consumed += int64(len(line))
		raw := bytes.TrimSpace(line)
		if len(raw) == 0 {
			lastGoodEnd = consumed
		} else if verr := CheckEnvelopeLine(raw); verr != nil {
			if isTornJSON(verr) && consumed >= size {
				// The final record is incomplete: it was never a sealed
				// envelope, so dropping it lets the migrator re-append that
				// exact source position on resume.
				if err := f.Truncate(lastGoodEnd); err != nil {
					return err
				}
				return f.Sync()
			}
			return fmt.Errorf("journal line %d: %w", lineNo, verr)
		} else {
			lastGoodEnd = consumed
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return readErr
		}
	}
	return nil
}

// isTornJSON reports whether a decode failure is consistent with a write cut
// off mid-line rather than a structurally complete but corrupt record.
func isTornJSON(err error) bool {
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "unexpected end of JSON input") ||
		strings.Contains(msg, "unexpected EOF")
}
