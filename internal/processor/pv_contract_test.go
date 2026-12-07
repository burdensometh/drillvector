package processor_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"drillvector/internal/attribution"
	"drillvector/internal/localnet"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/processor"
	"drillvector/internal/proof"
	"drillvector/internal/scenario"
)

const pvSecond int64 = 1_000_000_000

func pvBaseTime() int64 { return int64(1_800_000_000) * pvSecond }

func pvResult(status int, latency float64, success bool) *processor.ServiceResult {
	return &processor.ServiceResult{Status: status, Success: success, LatencyMS: latency, Value: latency}
}

func pvCommand(logical string, attempt int, eventTime int64, res *processor.ServiceResult) processor.Command {
	return processor.Command{
		LogicalRequest: logical,
		Attempt:        attempt,
		Source:         "pv-source",
		ServiceID:      "checkout",
		UnitID:         "checkout-z0-0",
		Metric:         "latency_ms",
		EventTime:      eventTime,
		ObservedAt:     eventTime + int64(attempt),
		Result:         res,
	}
}

func TestPVAttemptReceiptIdempotencyConflictAndRetry(t *testing.T) {
	ctx := context.Background()
	store := observe.NewMemory()
	p := processor.NewMemory(store, nil)
	base := pvBaseTime()

	cmd1 := pvCommand("ord-1", 1, base+10*pvSecond, pvResult(200, 20, true))
	cmd1.PerturbationID = "payment-delay"

	r1, err := p.Submit(ctx, cmd1)
	if err != nil {
		t.Fatalf("first submit: %v", err)
	}
	if r1.Duplicate || r1.Generation != 1 || r1.Sequence != 1 {
		t.Fatalf("first receipt unexpected: %+v", r1)
	}
	if r1.ID != processor.ReceiptID("ord-1\x00attempt\x001") {
		t.Fatalf("receipt id not derived from key: %q", r1.ID)
	}
	if r1.EvidenceID != "ord-1-a1" || r1.EvidenceDigest == "" || r1.RequestDigest == "" {
		t.Fatalf("receipt bindings incomplete: %+v", r1)
	}
	// Promoted service-result fields and the nested bundle agree.
	if r1.Status != 200 || !r1.Success || r1.LatencyMS != 20 || r1.Result.Status != 200 {
		t.Fatalf("service result not committed on receipt: embedded=%+v nested=%+v", r1.ServiceResult, r1.Result)
	}
	if r1.PerturbationID != "payment-delay" || r1.Evidence.PerturbationID != "payment-delay" {
		t.Fatalf("perturbation identity missing: %+v", r1)
	}
	if store.Count() != 1 || store.Generation() != 1 {
		t.Fatalf("store count=%d generation=%d", store.Count(), store.Generation())
	}
	if wm := p.Watermark("pv-source"); wm != 1 {
		t.Fatalf("watermark after first commit=%d want 1", wm)
	}

	// Same attempt resend: only the first evidence generation comes back.
	r2, err := p.Submit(ctx, cmd1)
	if err != nil {
		t.Fatalf("duplicate submit: %v", err)
	}
	if !r2.Duplicate || r2.ID != r1.ID || r2.Generation != r1.Generation || r2.EvidenceID != r1.EvidenceID {
		t.Fatalf("resend did not return first receipt: first=%+v resend=%+v", r1, r2)
	}
	if store.Count() != 1 || store.Generation() != 1 || p.Watermark("pv-source") != 1 {
		t.Fatalf("duplicate advanced state: count=%d gen=%d wm=%d", store.Count(), store.Generation(), p.Watermark("pv-source"))
	}

	// Changed service content under the same attempt key -> conflict.
	bad := cmd1
	bad.Result = pvResult(503, 99, false)
	if _, err := p.Submit(ctx, bad); !processor.IsConflict(err) {
		t.Fatalf("expected conflict for changed result, got %v", err)
	}
	badP := cmd1
	badP.PerturbationID = "other-perturbation"
	if _, err := p.Submit(ctx, badP); !processor.IsConflict(err) {
		t.Fatalf("expected conflict for changed perturbation identity, got %v", err)
	}
	if len(p.Receipts()) != 1 || store.Count() != 1 {
		t.Fatalf("conflict mutated committed state: receipts=%d count=%d", len(p.Receipts()), store.Count())
	}

	// The next legitimate retry is an independent attempt.
	cmd2 := pvCommand("ord-1", 2, base+11*pvSecond, pvResult(503, 45, false))
	r3, err := p.Submit(ctx, cmd2)
	if err != nil {
		t.Fatalf("retry submit: %v", err)
	}
	if r3.Duplicate || r3.Generation != 2 || r3.Sequence != 2 || r3.EvidenceID != "ord-1-a2" {
		t.Fatalf("retry receipt not independent: %+v", r3)
	}
	if r3.ID == r1.ID {
		t.Fatal("retry reused the first receipt id")
	}
	r3b, err := p.Submit(ctx, cmd2)
	if err != nil || !r3b.Duplicate || r3b.Generation != 2 {
		t.Fatalf("retry resend should return generation 2: %+v %v", r3b, err)
	}
	siblings := store.ByLogicalRequest("ord-1")
	if len(siblings) != 2 {
		t.Fatalf("logical request should have two attempt rows, got %d", len(siblings))
	}
	attempts := map[int]bool{}
	for _, e := range siblings {
		attempts[e.Attempt] = true
	}
	if !attempts[1] || !attempts[2] {
		t.Fatalf("attempts preserved incorrectly: %+v", attempts)
	}
	if p.Watermark("pv-source") != 2 || p.Watermarks()["pv-source"] != 2 {
		t.Fatalf("watermark after retry=%d map=%v", p.Watermark("pv-source"), p.Watermarks())
	}

	// Explicit client attempt key works as the identity.
	keyed := processor.Command{AttemptKey: "client-attempt-9", Source: "k-src", ServiceID: "svc", UnitID: "u", Metric: "latency_ms", EventTime: base + 1, Result: pvResult(200, 7, true)}
	rk, err := p.Submit(ctx, keyed)
	if err != nil {
		t.Fatal(err)
	}
	if rk.AttemptKey != "client-attempt-9" || rk.Generation != 3 {
		t.Fatalf("keyed receipt wrong: %+v", rk)
	}
	rk2, err := p.Submit(ctx, keyed)
	if err != nil || !rk2.Duplicate || rk2.Generation != 3 {
		t.Fatalf("keyed resend: %+v %v", rk2, err)
	}
	keyedBad := keyed
	keyedBad.UnitID = "other-unit"
	if _, err := p.Submit(ctx, keyedBad); !processor.IsConflict(err) {
		t.Fatalf("expected keyed content conflict, got %v", err)
	}

	// The persisted receipt shape round-trips with all four identities.
	raw, err := json.Marshal(r1)
	if err != nil {
		t.Fatal(err)
	}
	var back processor.Receipt
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if back.LogicalRequest != "ord-1" || back.Attempt != 1 || back.Result.Status != 200 || back.PerturbationID != "payment-delay" || back.Generation != 1 {
		t.Fatalf("receipt JSON lost committed bundle: %+v", back)
	}
	if err := store.Verify(); err != nil {
		t.Fatalf("store verify: %v", err)
	}
}

func TestPVDurableRecoveryAcrossInterruptions(t *testing.T) {
	ctx := context.Background()

	t.Run("response lost after receipt commit", func(t *testing.T) {
		dir := t.TempDir()
		evPath := filepath.Join(dir, "evidence.v2.jsonl")
		rcPath := filepath.Join(dir, "receipts.v1.jsonl")

		store1, err := observe.Open(evPath)
		if err != nil {
			t.Fatal(err)
		}
		faults := &processor.Faults{AfterReceipt: 1}
		p1, err := processor.OpenFile(rcPath, store1, nil, processor.WithHooks(faults.Hooks()))
		if err != nil {
			t.Fatal(err)
		}
		cmd := pvCommand("lost-response", 1, pvBaseTime()+30*pvSecond, pvResult(200, 22, true))
		if _, err := p1.Submit(ctx, cmd); err == nil || !strings.Contains(err.Error(), "receipt-committed-before-response") {
			t.Fatalf("expected response-window interruption, got %v", err)
		}

		// Process restart: reopen both journals and resend.
		store2, err := observe.Open(evPath)
		if err != nil {
			t.Fatal(err)
		}
		p2, err := processor.OpenFile(rcPath, store2, nil)
		if err != nil {
			t.Fatal(err)
		}
		r, err := p2.Submit(ctx, cmd)
		if err != nil {
			t.Fatalf("recovery resend: %v", err)
		}
		if !r.Duplicate || r.Generation != 1 || r.ID != processor.ReceiptID(cmd.Key()) {
			t.Fatalf("recovery did not return first receipt: %+v", r)
		}
		if store2.Count() != 1 || store2.Generation() != 1 {
			t.Fatalf("recovered store count=%d gen=%d", store2.Count(), store2.Generation())
		}
		if got := p2.Receipts(); len(got) != 1 {
			t.Fatalf("receipt log has %d records", len(got))
		}
		raw, _ := os.ReadFile(rcPath)
		if lines := strings.Count(strings.TrimSpace(string(raw)), "\n") + 1; lines != 1 {
			t.Fatalf("receipt journal lines=%d want 1", lines)
		}
		if err := store2.Verify(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("evidence written before receipt commit", func(t *testing.T) {
		dir := t.TempDir()
		evPath := filepath.Join(dir, "evidence.v2.jsonl")
		rcPath := filepath.Join(dir, "receipts.v1.jsonl")

		store1, err := observe.Open(evPath)
		if err != nil {
			t.Fatal(err)
		}
		faults := &processor.Faults{AfterEvidence: 1}
		p1, err := processor.OpenFile(rcPath, store1, nil, processor.WithHooks(faults.Hooks()))
		if err != nil {
			t.Fatal(err)
		}
		cmd := pvCommand("orphan-evidence", 1, pvBaseTime()+40*pvSecond, pvResult(503, 31, false))
		cmd.PerturbationID = "payment-delay"
		if _, err := p1.Submit(ctx, cmd); err == nil || !strings.Contains(err.Error(), "evidence-written-before-receipt") {
			t.Fatalf("expected evidence-window interruption, got %v", err)
		}
		if _, err := os.Stat(rcPath); !os.IsNotExist(err) {
			t.Fatalf("receipt journal should not exist before commit, stat err=%v", err)
		}

		// Restart: evidence journal holds the service effect; receipt log is empty.
		store2, err := observe.Open(evPath)
		if err != nil {
			t.Fatal(err)
		}
		if store2.Count() != 1 {
			t.Fatalf("evidence effect missing after interruption: count=%d", store2.Count())
		}
		row, ok := store2.Get("orphan-evidence-a1")
		if !ok || row.Value != 31 || row.Success || row.PerturbationID != "payment-delay" {
			t.Fatalf("committed service effect lost or wrong: ok=%v row=%+v", ok, row)
		}
		p2, err := processor.OpenFile(rcPath, store2, nil)
		if err != nil {
			t.Fatal(err)
		}
		r, err := p2.Submit(ctx, cmd)
		if err != nil {
			t.Fatalf("orphan recovery commit: %v", err)
		}
		if r.Generation != 1 || r.EvidenceID != "orphan-evidence-a1" || r.Duplicate {
			t.Fatalf("recovery should complete the first receipt at generation 1: %+v", r)
		}
		if r.Result.Status != 503 || r.PerturbationID != "payment-delay" {
			t.Fatalf("recovered receipt bundle wrong: %+v", r)
		}
		// The resend after completion is a plain duplicate of the first receipt.
		r2, err := p2.Submit(ctx, cmd)
		if err != nil || !r2.Duplicate || r2.Generation != 1 {
			t.Fatalf("post-recovery resend: %+v %v", r2, err)
		}
		if store2.Count() != 1 || len(p2.Receipts()) != 1 {
			t.Fatalf("recovery duplicated state: store=%d receipts=%d", store2.Count(), len(p2.Receipts()))
		}
		if err := store2.Verify(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("interruption before any durable write", func(t *testing.T) {
		dir := t.TempDir()
		evPath := filepath.Join(dir, "evidence.v2.jsonl")
		rcPath := filepath.Join(dir, "receipts.v1.jsonl")
		store1, _ := observe.Open(evPath)
		faults := &processor.Faults{BeforeCommit: 1}
		p1, err := processor.OpenFile(rcPath, store1, nil, processor.WithHooks(faults.Hooks()))
		if err != nil {
			t.Fatal(err)
		}
		cmd := pvCommand("pre-write", 1, pvBaseTime()+50*pvSecond, pvResult(200, 12, true))
		if _, err := p1.Submit(ctx, cmd); err == nil {
			t.Fatal("expected before-commit interruption")
		}
		store2, _ := observe.Open(evPath)
		p2, err := processor.OpenFile(rcPath, store2, nil)
		if err != nil {
			t.Fatal(err)
		}
		r, err := p2.Submit(ctx, cmd)
		if err != nil {
			t.Fatalf("retry after pre-write interruption: %v", err)
		}
		if r.Generation != 1 || r.Duplicate {
			t.Fatalf("expected clean first commit: %+v", r)
		}
		if store2.Count() != 1 {
			t.Fatalf("store count=%d want 1", store2.Count())
		}
	})
}

func TestPVReceiptJournalChecksumAndTailRecovery(t *testing.T) {
	dir := t.TempDir()
	rcPath := filepath.Join(dir, "receipts.v1.jsonl")
	store := observe.NewMemory()
	p, err := processor.OpenFile(rcPath, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	cmdA := pvCommand("journal-a", 1, pvBaseTime()+60*pvSecond, pvResult(200, 1, true))
	cmdB := pvCommand("journal-b", 1, pvBaseTime()+61*pvSecond, pvResult(200, 2, true))
	if _, err := p.Submit(context.Background(), cmdA); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Submit(context.Background(), cmdB); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(rcPath)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 2 {
		t.Fatalf("want 2 journal lines, got %d", len(lines))
	}

	// Corrupt an earlier line: loading must fail rather than accept bad evidence.
	bad := append([]byte(nil), raw...)
	// Flip a byte inside the first line's checksum region (near its end).
	firstLen := len(lines[0]) + 1
	bad[firstLen-2] = 'x'
	if err := os.WriteFile(rcPath, bad, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := processor.OpenLog(rcPath); err == nil {
		t.Fatal("expected checksum failure for corrupted earlier line")
	}

	// A torn final line is truncated and the good prefix is recovered.
	good := append([]byte(nil), raw...)
	good = append(good, []byte(`{"version":1,"receipt":{"attempt_key":"torn"`)...)
	if err := os.WriteFile(rcPath, good, 0o644); err != nil {
		t.Fatal(err)
	}
	log, err := processor.OpenLog(rcPath)
	if err != nil {
		t.Fatalf("tail recovery should truncate torn line: %v", err)
	}
	if log.Len() != 2 {
		t.Fatalf("recovered %d receipts, want 2", log.Len())
	}
}

// pvBuildCheckoutWorkload drives the processor over the frozen checkout plan
// with resends and one legitimate retry, returning the committed receipt list.
func pvBuildCheckoutWorkload(t *testing.T, p *processor.Processor, start int64) []processor.Receipt {
	t.Helper()
	sc, err := scenario.BuildCheckout(start)
	if err != nil {
		t.Fatal(err)
	}
	assign := planner.AssignmentMap(sc.Plan)
	units := make([]string, 0, len(assign))
	for uid := range assign {
		units = append(units, uid)
	}
	sort.Strings(units)
	ctx := context.Background()
	var receipts []processor.Receipt
	committed := 0
	for ui, uid := range units {
		a := assign[uid]
		for wi, win := range []struct {
			name string
			off  int64
			post bool
		}{{"pre", 5, false}, {"post", 65, true}} {
			for j := 0; j < 2; j++ {
				logical := fmt.Sprintf("%s-%s-%d", uid, win.name, j)
				et := start + (win.off+int64(j*2)+int64(ui%3))*pvSecond
				value := 20.0 + float64((ui+j)%4)
				pid := ""
				if win.post && a.Cohort == model.Treatment && strings.HasPrefix(a.Stratum, "payment/") {
					value += 35
					pid = "payment-delay"
				} else if win.post && a.Cohort == model.Treatment {
					value += 2
				}
				cmd := processor.Command{
					LogicalRequest: logical, Attempt: 1, Source: "pv-checkout",
					ServiceID: a.Stratum[:strings.Index(a.Stratum, "/")], UnitID: uid,
					Metric: "latency_ms", EventTime: et, ObservedAt: et,
					PerturbationID: pid,
					Result:         pvResult(200, value, true),
				}
				r, err := p.Submit(ctx, cmd)
				if err != nil {
					t.Fatalf("commit %s: %v", logical, err)
				}
				committed++
				receipts = append(receipts, r)
				// Every delivery is retried twice by the at-least-once caller.
				for k := 0; k < 2; k++ {
					rr, err := p.Submit(ctx, cmd)
					if err != nil {
						t.Fatalf("resend %s#%d: %v", logical, k, err)
					}
					if !rr.Duplicate || rr.Generation != r.Generation {
						t.Fatalf("resend %s returned wrong receipt: %+v", logical, rr)
					}
				}
				// One interrupted-then-retried logical request gets a genuine
				// second attempt with its own independent row.
				if uid == units[0] && wi == 1 && j == 0 {
					retry := cmd
					retry.Attempt = 2
					retry.ObservedAt = et + pvSecond
					retry.Result = pvResult(503, value+50, false)
					rr, err := p.Submit(ctx, retry)
					if err != nil {
						t.Fatalf("legitimate retry %s: %v", logical, err)
					}
					if rr.Duplicate || rr.Generation == r.Generation || rr.EvidenceID != logical+"-a2" {
						t.Fatalf("legitimate retry not independent: first=%+v retry=%+v", r, rr)
					}
					committed++
					receipts = append(receipts, rr)
					for k := 0; k < 2; k++ {
						rr2, err := p.Submit(ctx, retry)
						if err != nil || !rr2.Duplicate || rr2.Generation != rr.Generation {
							t.Fatalf("retry resend wrong: %+v %v", rr2, err)
						}
					}
				}
			}
		}
	}
	if committed != 65 {
		t.Fatalf("expected 65 distinct attempts (64 first + 1 retry), got %d", committed)
	}
	return receipts
}

func TestPVResendsDoNotChangeAttribution(t *testing.T) {
	start := pvBaseTime()
	sc, err := scenario.BuildCheckout(start)
	if err != nil {
		t.Fatal(err)
	}
	store := observe.NewMemory()
	p := processor.NewMemory(store, nil)
	receipts := pvBuildCheckoutWorkload(t, p, start)

	snapResend := store.Snapshot()
	if snapResend.Count != len(receipts) {
		t.Fatalf("snapshot count=%d receipts=%d", snapResend.Count, len(receipts))
	}
	if store.Generation() != int64(len(receipts)) {
		t.Fatalf("generation=%d want %d", store.Generation(), len(receipts))
	}

	// Clean baseline: append exactly the committed evidence rows once, in
	// commit order, as if no resends ever happened.
	base := observe.NewMemory()
	for _, r := range receipts {
		rec, err := base.Append(r.Evidence)
		if err != nil {
			t.Fatalf("baseline append %s: %v", r.Evidence.ID, err)
		}
		if rec.Duplicate {
			t.Fatalf("baseline unexpected duplicate for %s", r.Evidence.ID)
		}
	}
	snapBase := base.Snapshot()
	if snapBase.Generation != snapResend.Generation || snapBase.Digest != snapResend.Digest || snapBase.Count != snapResend.Count {
		t.Fatalf("resend run changed the frozen evidence: base gen=%d digest=%s count=%d vs resend gen=%d digest=%s count=%d",
			snapBase.Generation, snapBase.Digest, snapBase.Count, snapResend.Generation, snapResend.Digest, snapResend.Count)
	}

	pre := model.Window{Start: start, End: start + 60*pvSecond}
	post := model.Window{Start: start + 60*pvSecond, End: start + 120*pvSecond}
	opts := attribution.Options{PreWindow: pre, PostWindow: post, Confidence: .95, BootstrapIterations: 500, Seed: 4, ExcludeOverlap: true, DeduplicateRetries: true, MinimumPerCohort: 2}
	engine := &attribution.Engine{Graph: sc.Graph}
	resResend, err := engine.Analyze(sc.Plan, snapResend, opts)
	if err != nil {
		t.Fatal(err)
	}
	resBase, err := engine.Analyze(sc.Plan, snapBase, opts)
	if err != nil {
		t.Fatal(err)
	}
	if resResend.Interval != resBase.Interval {
		t.Fatalf("attribution interval differs with resends: resend=%+v base=%+v", resResend.Interval, resBase.Interval)
	}
	if len(resResend.Buckets) != len(resBase.Buckets) {
		t.Fatalf("bucket count differs")
	}
	for i := range resResend.Buckets {
		a, b := resResend.Buckets[i], resBase.Buckets[i]
		if a.Stratum != b.Stratum || a.TreatmentN != b.TreatmentN || a.ControlN != b.ControlN || a.TreatmentSum != b.TreatmentSum {
			t.Fatalf("bucket %d differs: %+v vs %+v", i, a, b)
		}
	}
	if resResend.Interval.Estimate <= 10 {
		t.Fatalf("expected visible treatment effect, got %f", resResend.Interval.Estimate)
	}
	// The genuine second attempt is deduplicated as a retry, never counted twice.
	foundRetryExclusion := false
	for _, reason := range resResend.Excluded {
		if reason == "retry attempt deduplicated" {
			foundRetryExclusion = true
		}
	}
	if !foundRetryExclusion {
		t.Fatalf("expected the legitimate retry to be deduplicated in attribution: %v", resResend.Excluded)
	}

	// The existing proof pipeline accepts the processor-produced tuple.
	checker := &proof.Checker{Graph: sc.Graph, Tolerance: 1e-9}
	pr, err := checker.Run(sc.Plan, snapResend, resResend, pre, post)
	if err != nil {
		t.Fatal(err)
	}
	if !pr.Passed {
		t.Fatalf("proof checks failed: %s", proof.ExplainFailure(pr))
	}
}

func TestPVHarnessCallerDoesNotReExecuteDuplicateAttempt(t *testing.T) {
	ctx := context.Background()
	h := localnet.New()
	if err := h.Start("svc", localnet.Behavior{Status: http.StatusOK, Payload: "ok"}); err != nil {
		t.Fatal(err)
	}
	defer h.Close(ctx)
	now := time.Now().UnixNano()
	if err := h.Apply("svc", model.Perturbation{ID: "down", ServiceID: "svc", Kind: model.Unavailable, Magnitude: 1, Start: now - time.Second.Nanoseconds(), End: now + 60*time.Second.Nanoseconds()}); err != nil {
		t.Fatal(err)
	}
	store := observe.NewMemory()
	p := processor.NewMemory(store, &processor.HarnessCaller{Harness: h})

	cmd := processor.Command{
		LogicalRequest: "h-order", Attempt: 1, Source: "pv-harness", ServiceID: "svc", UnitID: "u1",
		Metric: "latency_ms", EventTime: time.Now().UnixNano(), PerturbationID: "down",
	}
	r1, err := p.Submit(ctx, cmd)
	if err != nil {
		t.Fatalf("harness submit: %v", err)
	}
	if r1.Result.Status != http.StatusServiceUnavailable || r1.Result.Success || !r1.Result.Perturbed {
		t.Fatalf("harness result not bound: %+v", r1.Result)
	}
	if r1.PerturbationID != "down" || r1.Generation != 1 {
		t.Fatalf("receipt identity wrong: %+v", r1)
	}
	if got := len(h.Receipts("svc")); got != 1 {
		t.Fatalf("service recorded %d effects after first attempt, want 1", got)
	}
	// Resend the same attempt: dedup before the caller, so no new service effect.
	r2, err := p.Submit(ctx, cmd)
	if err != nil {
		t.Fatalf("harness resend: %v", err)
	}
	if !r2.Duplicate || r2.Generation != 1 {
		t.Fatalf("resend receipt wrong: %+v", r2)
	}
	if got := len(h.Receipts("svc")); got != 1 {
		t.Fatalf("duplicate resend re-executed service: %d receipts", got)
	}
	// A legitimate retry reaches the service and gets an independent receipt.
	cmd2 := cmd
	cmd2.Attempt = 2
	cmd2.EventTime = time.Now().UnixNano() + 1
	r3, err := p.Submit(ctx, cmd2)
	if err != nil {
		t.Fatalf("harness retry: %v", err)
	}
	if r3.Duplicate || r3.Generation != 2 {
		t.Fatalf("harness retry not independent: %+v", r3)
	}
	if got := len(h.Receipts("svc")); got != 2 {
		t.Fatalf("retry should add one service effect, got %d", got)
	}
}

func TestPVNilResultAndNoCallerErrors(t *testing.T) {
	p := processor.NewMemory(observe.NewMemory(), nil)
	_, err := p.Submit(context.Background(), processor.Command{LogicalRequest: "x", ServiceID: "s", UnitID: "u", EventTime: 1})
	if err == nil || !strings.Contains(err.Error(), "service result is required") {
		t.Fatalf("expected missing-result error, got %v", err)
	}
	if _, err := p.Submit(context.Background(), processor.Command{}); err == nil {
		t.Fatal("expected validation error for empty command")
	}
}

func TestPVOpenDirWithEvidenceReopensEverything(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	p1, err := processor.OpenDirWithEvidence(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	cmd := pvCommand("dir-order", 1, pvBaseTime()+70*pvSecond, pvResult(200, 18, true))
	cmd.PerturbationID = "payment-delay"
	r1, err := p1.Submit(ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Generation != 1 || p1.Store().Count() != 1 {
		t.Fatalf("unexpected first commit: %+v store=%d", r1, p1.Store().Count())
	}
	if err := p1.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen the same directory: both journals are recovered together.
	p2, err := processor.OpenDirWithEvidence(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := p2.Submit(ctx, cmd)
	if err != nil {
		t.Fatalf("reopen resend: %v", err)
	}
	if !r2.Duplicate || r2.Generation != 1 || r2.ID != r1.ID {
		t.Fatalf("reopen did not restore first receipt: first=%+v reopened=%+v", r1, r2)
	}
	if p2.Store().Count() != 1 || len(p2.Receipts()) != 1 {
		t.Fatalf("reopen duplicated state: store=%d receipts=%d", p2.Store().Count(), len(p2.Receipts()))
	}
	if _, err := os.Stat(filepath.Join(dir, processor.EvidenceFileName)); err != nil {
		t.Fatalf("evidence journal missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, processor.ReceiptFileName)); err != nil {
		t.Fatalf("receipt journal missing: %v", err)
	}
}
