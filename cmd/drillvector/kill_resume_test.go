package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestCLIRealSIGKILLResume is an opt-in black-box drill: it builds the CLI,
// starts a migration over a large stock, SIGKILLs it mid-flight once the
// journal has a confirmed prefix, then reopens the same batch and asserts
// exactly-once continuation with no duplicated or skipped tail.
//
// Run with: DV_E2E_KILL=1 go test ./cmd/drillvector/ -run TestCLIRealSIGKILLResume -v
func TestCLIRealSIGKILLResume(t *testing.T) {
	if os.Getenv("DV_E2E_KILL") == "" {
		t.Skip("set DV_E2E_KILL=1 to run the real SIGKILL resume drill")
	}
	repoRoot, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(t.TempDir(), "drillvector")
	build := exec.Command("go", "build", "-o", bin, "./cmd/drillvector")
	build.Dir = repoRoot
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build CLI: %v\n%s", err, out)
	}

	dir := t.TempDir()
	src := filepath.Join(dir, "big-v1.jsonl")
	const n = 4000
	var sb strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&sb, `{"timestamp_ms":180000000%03d,"service":"svc-%d","unit":"u-%d","request":"req-kill-%05d","latency_ms":%d.5,"status":200,"metric":"latency_ms"}`+"\n", i%1000, i%3, i%5, i, i%50)
	}
	if err := os.WriteFile(src, []byte(sb.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	journal := filepath.Join(dir, "kill.v2.jsonl")
	state := filepath.Join(dir, "kill.state")

	start := func(args ...string) *exec.Cmd {
		c := exec.Command(bin, args...)
		c.Stdout = os.Stdout
		c.Stderr = os.Stderr
		return c
	}
	first := start("migrate-v1", "-in", src, "-out", journal, "-state", state, "-lock-source=false")
	if err := first.Start(); err != nil {
		t.Fatalf("start migration: %v", err)
	}

	killed := false
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		if first.ProcessState != nil {
			t.Fatalf("migration exited before kill with state %s", first.ProcessState.String())
		}
		if raw, err := os.ReadFile(journal); err == nil {
			if bytes.Count(raw, []byte{'\n'}) >= 250 {
				if err := first.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
					t.Logf("kill process: %v", err)
				}
				killed = true
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !killed {
		_ = first.Process.Kill()
		t.Fatal("could not observe a mid-flight prefix before deadline")
	}
	_ = first.Wait()

	if _, err := os.Stat(filepath.Join(state, "watermark.json")); !os.IsNotExist(err) {
		t.Fatal("watermark must not exist after SIGKILL")
	}
	partial, _ := os.ReadFile(journal)
	t.Logf("killed after %d physical journal lines", bytes.Count(partial, []byte{'\n'}))

	// Reopen the same batch: resume from the confirmed prefix.
	resume := start("migrate-v1", "-in", src, "-out", journal, "-state", state, "-lock-source=false")
	var resumeOut bytes.Buffer
	resume.Stdout = &resumeOut
	if err := resume.Run(); err != nil {
		t.Fatalf("resume migration failed: %v\nstdout=%s", err, resumeOut.String())
	}
	var result map[string]any
	if err := json.Unmarshal(resumeOut.Bytes(), &result); err != nil {
		t.Fatalf("resume output not JSON: %v\n%s", err, resumeOut.String())
	}
	if result["status"] != "completed" {
		t.Fatalf("resume status=%v", result["status"])
	}
	if int(result["appended"].(float64))+int(result["already_confirmed"].(float64)) != n {
		t.Fatalf("appended+confirmed != %d: %v", n, result)
	}

	verify := exec.Command(bin, "verify", "-journal", journal)
	var verifyOut bytes.Buffer
	verify.Stdout = &verifyOut
	if err := verify.Run(); err != nil {
		t.Fatalf("verify after resume: %v\n%s", err, verifyOut.String())
	}
	var verified map[string]any
	if err := json.Unmarshal(verifyOut.Bytes(), &verified); err != nil {
		t.Fatal(err)
	}
	if int(verified["count"].(float64)) != n {
		t.Fatalf("verified count=%v want %d", verified["count"], n)
	}
	final, _ := os.ReadFile(journal)
	if lines := bytes.Count(final, []byte{'\n'}); lines != n {
		t.Fatalf("physical journal lines=%d want %d (duplicate or torn tail)", lines, n)
	}

	// A third run is a pure idempotent completion check.
	again := exec.Command(bin, "import-v1", "-in", src, "-out", journal, "-state", state, "-lock-source=false")
	var againOut bytes.Buffer
	again.Stdout = &againOut
	if err := again.Run(); err != nil {
		t.Fatalf("idempotent rerun failed: %v\n%s", err, againOut.String())
	}
	var payload map[string]any
	if err := json.Unmarshal(againOut.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload["appended"].(float64) != 0 || payload["already_confirmed"].(float64) != float64(n) {
		t.Fatalf("rerun payload=%v", payload)
	}
}
