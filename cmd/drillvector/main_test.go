package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"drillvector/internal/model"
	"drillvector/internal/observe"
)

const dvCLISample = `{"timestamp_ms":1800000000000,"service":"checkout","unit":"checkout-z0-0","request":"old-001","latency_ms":18.5,"status":200,"metric":"latency_ms"}
{"timestamp_ms":1800000001000,"service":"payment","unit":"payment-z0-0","request":"old-002","latency_ms":27.0,"status":200,"metric":"latency_ms"}
{"timestamp_ms":1800000002000,"service":"payment","unit":"payment-z1-0","request":"old-003","latency_ms":66.0,"status":503,"metric":"latency_ms"}
{"timestamp_ms":1800000003000,"service":"checkout","unit":"checkout-z1-0","request":"old-004","latency_ms":21.2,"status":200,"metric":"latency_ms"}
`

func dvRunCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := runCLI(args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func dvWriteCLIFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func dvDecodeJSON(t *testing.T, out string) map[string]any {
	t.Helper()
	var v map[string]any
	if err := json.Unmarshal([]byte(out), &v); err != nil {
		t.Fatalf("decode JSON %q: %v", out, err)
	}
	return v
}

func TestCLIMigrationLifecycleCommands(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "in.jsonl")
	dvWriteCLIFile(t, src, dvCLISample)
	journal := filepath.Join(dir, "j.v2.jsonl")
	state := filepath.Join(dir, "state")

	code, out, errOut := dvRunCLI(t, "migrate-v1", "-in", src, "-out", journal, "-state", state)
	if code != 0 {
		t.Fatalf("migrate code=%d stderr=%s stdout=%s", code, errOut, out)
	}
	res := dvDecodeJSON(t, out)
	if res["status"] != "completed" || res["appended"].(float64) != 4 || res["source_read_only"] != true {
		t.Fatalf("migrate result: %v", res)
	}

	code, out, errOut = dvRunCLI(t, "verify", "-journal", journal)
	if code != 0 || !strings.Contains(out, `"status": "ok"`) {
		t.Fatalf("verify code=%d out=%s err=%s", code, out, errOut)
	}

	code, out, _ = dvRunCLI(t, "migration-status", "-state", state)
	if code != 0 || !strings.Contains(out, `"status": "completed"`) {
		t.Fatalf("status code=%d out=%s", code, out)
	}

	code, out, _ = dvRunCLI(t, "read-v1", "-in", src, "-format", "summary")
	if code != 0 || !strings.Contains(out, `"records": 4`) {
		t.Fatalf("read-v1 summary code=%d out=%s", code, out)
	}
	code, out, _ = dvRunCLI(t, "read-v1", "-in", src)
	if code != 0 || strings.Count(out, "\n") != 4 {
		t.Fatalf("read-v1 jsonl code=%d lines=%d", code, strings.Count(out, "\n"))
	}

	exported := filepath.Join(dir, "roundtrip.v1.jsonl")
	code, out, errOut = dvRunCLI(t, "export-v1", "-journal", journal, "-out", exported)
	if code != 0 {
		t.Fatalf("export code=%d err=%s out=%s", code, errOut, out)
	}
	exportBytes, err := os.ReadFile(exported)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(exportBytes), "\n") != 4 {
		t.Fatalf("exported line count: %d", strings.Count(string(exportBytes), "\n"))
	}
	if !strings.Contains(string(exportBytes), `"status":503`) {
		t.Fatalf("export must retain original status attribute value:\n%s", exportBytes)
	}

	copyTo := filepath.Join(dir, "rollback-copy.jsonl")
	code, out, errOut = dvRunCLI(t, "rollback-v1", "-in", src, "-state", state, "-copy-to", copyTo)
	if code != 0 {
		t.Fatalf("rollback code=%d err=%s out=%s", code, errOut, out)
	}
	receipt := dvDecodeJSON(t, out)
	if receipt["digest_matches_batch"] != true || receipt["watermark_published"] != true {
		t.Fatalf("rollback receipt: %v", receipt)
	}
	original, _ := os.ReadFile(src)
	copied, _ := os.ReadFile(copyTo)
	if !bytes.Equal(original, copied) {
		t.Fatal("rollback copy differs from original bytes")
	}
}

func TestCLIImportV1CompatibilityAndDefaultStateDir(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "legacy.jsonl")
	dvWriteCLIFile(t, src, dvCLISample)
	journal := filepath.Join(dir, "imported.v2.jsonl")

	// The documented README entry keeps its flags and response keys; the state
	// directory defaults next to the journal and resume is automatic.
	code, out, errOut := dvRunCLI(t, "import-v1", "-in", src, "-out", journal, "-lock-source=false")
	if code != 0 {
		t.Fatalf("import-v1 code=%d err=%s out=%s", code, errOut, out)
	}
	payload := dvDecodeJSON(t, out)
	if payload["imported"].(float64) != 4 || payload["generation"].(float64) != 4 || payload["journal"] != journal {
		t.Fatalf("import-v1 legacy payload changed: %v", payload)
	}
	if _, err := os.Stat(journal + ".migration/" + "watermark.json"); err != nil {
		t.Fatalf("default state watermark missing: %v", err)
	}
	// Second invocation resumes through the batch engine without duplicates.
	code, out, errOut = dvRunCLI(t, "import-v1", "-in", src, "-out", journal, "-lock-source=false")
	if code != 0 {
		t.Fatalf("second import code=%d err=%s", code, errOut)
	}
	payload = dvDecodeJSON(t, out)
	if payload["appended"].(float64) != 0 || payload["already_confirmed"].(float64) != 4 {
		t.Fatalf("resume import payload: %v", payload)
	}
	code, _, errOut = dvRunCLI(t, "verify", "-journal", journal)
	if code != 0 {
		t.Fatalf("verify after import: %s", errOut)
	}
}

func TestCLIMigrateConflictExitCode3WithReport(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "conf.jsonl")
	dvWriteCLIFile(t, src, `{"timestamp_ms":1800000000000,"service":"s","unit":"u","request":"shared","latency_ms":1,"status":200,"metric":"latency_ms"}
{"timestamp_ms":1800000001000,"service":"s","unit":"u","request":"tail","latency_ms":2,"status":200,"metric":"latency_ms"}
`)
	journal := filepath.Join(dir, "conf.v2.jsonl")
	store, err := observe.Open(journal)
	if err != nil {
		t.Fatal(err)
	}
	live := model.Evidence{
		ID: "live-shared", Source: "live-api", Sequence: 1,
		ObservedAt: 1_700_000_000_000_000_000, EventTime: 1_700_000_000_000_000_000,
		Kind: model.RequestEvidence, ServiceID: "s", UnitID: "u", LogicalRequest: "shared",
		Attempt: 1, Metric: "latency_ms", Value: 7, Success: true,
	}
	if _, err := store.Append(live); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(dir, "conf.state")
	code, out, errOut := dvRunCLI(t, "migrate-v1", "-in", src, "-out", journal, "-state", state,
		"-logical-conflict", "reject", "-lock-source=false")
	if code != 3 {
		t.Fatalf("conflict exit code=%d want 3; stderr=%s stdout=%s", code, errOut, out)
	}
	if !strings.Contains(out, `"status": "conflict"`) || !strings.Contains(out, "shared") {
		t.Fatalf("stdout conflict report missing: %s", out)
	}
	if !strings.Contains(errOut, "logical request") {
		t.Fatalf("stderr should explain conflict: %s", errOut)
	}
	// No watermark and the colliding/tail positions were not written.
	if _, err := os.Stat(filepath.Join(state, "watermark.json")); !os.IsNotExist(err) {
		t.Fatal("conflicting batch must not publish watermark")
	}
	reopened, err := observe.Open(journal)
	if err != nil {
		t.Fatal(err)
	}
	// The colliding record is source sequence 1 itself and reject writes
	// nothing, so the journal contains only the pre-seeded live row.
	if reopened.Count() != 1 {
		t.Fatalf("journal count=%d want 1", reopened.Count())
	}
	if _, ok := reopened.PositionReceipt("legacy-v1", 1); ok {
		t.Fatal("colliding backfill position must not exist")
	}
}

func TestCLIDispatchUsageAndUnknown(t *testing.T) {
	if code, _, _ := dvRunCLI(t); code != 2 {
		t.Fatalf("no args code=%d want 2", code)
	}
	code, _, errOut := dvRunCLI(t, "bogus-command")
	if code != 2 || !strings.Contains(errOut, "unknown command") {
		t.Fatalf("unknown command code=%d err=%q", code, errOut)
	}
	code, out, _ := dvRunCLI(t, "help")
	if code != 0 || !strings.Contains(out, "migrate-v1") {
		t.Fatalf("help code=%d out=%s", code, out)
	}
}
