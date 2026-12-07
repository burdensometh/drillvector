package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"drillvector/internal/api"
	"drillvector/internal/attribution"
	"drillvector/internal/baseline"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/replay"
	"drillvector/internal/scenario"
	"drillvector/internal/scheduler"
	"drillvector/internal/topology"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "demo":
		err = demo(os.Args[2:])
	case "serve":
		err = serve(os.Args[2:])
	case "import-v1":
		err = importV1(os.Args[2:])
	case "verify":
		err = verify(os.Args[2:])
	case "baseline-correct":
		err = baselineCorrect(os.Args[2:])
	default:
		usage()
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "drillvector:", err)
		os.Exit(1)
	}
}
func usage() {
	fmt.Fprintln(os.Stderr, "usage: drillvector <demo|serve|import-v1|verify|baseline-correct> [flags]")
}

func demo(args []string) error {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	out := fs.String("out", "", "optional JSON output path")
	ticks := fs.Int("ticks", 120, "number of one-second ticks")
	if err := fs.Parse(args); err != nil {
		return err
	}
	start := int64(1_800_000_000) * scenario.Second
	sc, err := scenario.BuildCheckout(start)
	if err != nil {
		return err
	}
	store := observe.NewMemory()
	sim := scheduler.Simulator{Graph: sc.Graph, Plan: sc.Plan, Store: store, Config: scheduler.Config{Tick: scenario.Second, Ticks: *ticks, Seed: 99, Profiles: sc.Profiles, RetryFailures: true, MaxAttempts: 2}}
	run, err := sim.Run()
	if err != nil {
		return err
	}
	snap := store.Snapshot()
	pre := model.Window{Start: start, End: start + 60*scenario.Second}
	post := model.Window{Start: start + 60*scenario.Second, End: start + 120*scenario.Second}
	engine := attribution.Engine{Graph: sc.Graph}
	opts := attribution.Options{PreWindow: pre, PostWindow: post, Confidence: .95, BootstrapIterations: 1000, Seed: 44, ExcludeOverlap: true, DeduplicateRetries: true, MinimumPerCohort: 2}
	result, err := engine.Analyze(sc.Plan, snap, opts)
	if err != nil {
		return err
	}
	reference, err := attribution.IndependentReference(sc.Plan, snap, pre, post)
	if err != nil {
		return err
	}
	payload := map[string]any{"run": run, "topology": sc.Graph.Snapshot(), "plan": sc.Plan, "snapshot": map[string]any{"generation": snap.Generation, "digest": snap.Digest, "count": snap.Count}, "attribution": result, "independent_reference": reference}
	raw, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if *out != "" {
		if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
			return err
		}
		return os.WriteFile(*out, raw, 0o644)
	}
	_, err = os.Stdout.Write(raw)
	return err
}

func serve(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:8097", "listen address")
	evidence := fs.String("evidence", "var/evidence.v2.jsonl", "evidence journal")
	if err := fs.Parse(args); err != nil {
		return err
	}
	sc, err := scenario.BuildCheckout(time.Now().Add(time.Minute).UnixNano())
	if err != nil {
		return err
	}
	catalog := topology.NewCatalog()
	if _, err = catalog.Add(sc.Graph); err != nil {
		return err
	}
	plans := planner.NewRepository()
	if _, err = plans.Create("bootstrap-checkout", sc.Plan); err != nil {
		return err
	}
	store, err := observe.Open(*evidence)
	if err != nil {
		return err
	}
	server := api.NewServer(catalog, plans, store, replay.NewLedger(), baseline.NewLedger())
	httpServer := &http.Server{Addr: *addr, Handler: server.Handler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	log.Printf("DrillVector listening on %s", *addr)
	return httpServer.ListenAndServe()
}

func importV1(args []string) error {
	fs := flag.NewFlagSet("import-v1", flag.ContinueOnError)
	in := fs.String("in", "", "v1 JSONL input")
	out := fs.String("out", "", "v2 journal output")
	source := fs.String("source", "legacy-v1", "source identity")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *in == "" || *out == "" {
		return errors.New("-in and -out are required")
	}
	f, err := os.Open(*in)
	if err != nil {
		return err
	}
	defer f.Close()
	store, err := observe.Open(*out)
	if err != nil {
		return err
	}
	n, err := store.ImportV1(f, *source)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"imported": n, "generation": store.Generation(), "journal": *out})
}

func verify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	journal := fs.String("journal", "", "v2 journal")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *journal == "" {
		return errors.New("-journal is required")
	}
	store, err := observe.Open(*journal)
	if err != nil {
		return err
	}
	if err := store.Verify(); err != nil {
		return err
	}
	snap := store.Snapshot()
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"status": "ok", "generation": snap.Generation, "count": snap.Count, "digest": snap.Digest})
}

var _ io.Reader

// baselineCorrect runs the local checkout drill and decomposes its result
// against a frozen unperturbed baseline service. It prints a correctable
// correction, an uncorrectable case (an under-covered reference), and the
// append-only revision chain that new baseline evidence opens.
func baselineCorrect(args []string) error {
	fs := flag.NewFlagSet("baseline-correct", flag.ContinueOnError)
	out := fs.String("out", "", "optional JSON output path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	start := int64(1_800_000_000) * scenario.Second
	sc, err := scenario.BuildCheckout(start)
	if err != nil {
		return err
	}
	store := observe.NewMemory()
	sim := scheduler.Simulator{Graph: sc.Graph, Plan: sc.Plan, Store: store, Config: scheduler.Config{Tick: scenario.Second, Ticks: 120, Seed: 99, Profiles: sc.Profiles, RetryFailures: true, MaxAttempts: 2}}
	if _, err := sim.Run(); err != nil {
		return err
	}
	pre := model.Window{Start: start, End: start + 60*scenario.Second}
	post := model.Window{Start: start + 60*scenario.Second, End: start + 120*scenario.Second}
	engine := attribution.Engine{Graph: sc.Graph}
	opts := attribution.Options{PreWindow: pre, PostWindow: post, Confidence: .95, BootstrapIterations: 1000, Seed: 44, ExcludeOverlap: true, DeduplicateRetries: true, MinimumPerCohort: 2}
	attr, err := engine.Analyze(sc.Plan, store.Snapshot(), opts)
	if err != nil {
		return err
	}
	// checkout hosts experiment units but no perturbation targets it, so it
	// remains an unperturbed reference for the payment drill.
	goodRef, err := baseline.NewReference("checkout-baseline", sc.Graph.Revision(), "checkout", sc.Plan.Metric, pre, post, 2)
	if err != nil {
		return err
	}
	corrector := &baseline.Corrector{Graph: sc.Graph, Reference: goodRef}
	first, err := corrector.Correct(sc.Plan, store.Snapshot(), attr.Digest, attr.Excluded, model.NowUnixNano())
	if err != nil {
		return err
	}
	// New baseline evidence arrives later: it can only open a new revision.
	// The high sequence number cannot collide with simulator-owned positions.
	extra := model.Evidence{ID: "baseline-late-1", Source: "sim-checkout", Sequence: 1 << 40, ObservedAt: post.End - scenario.Second, EventTime: post.End - scenario.Second, Kind: model.RequestEvidence, ServiceID: "checkout", UnitID: "checkout-z0-0", LogicalRequest: "baseline-late-1", Attempt: 1, Metric: sc.Plan.Metric, Value: sc.Profiles["checkout"].BaseLatencyMS + 4, Success: true}
	if _, err := store.Append(extra); err != nil {
		return err
	}
	revised, err := corrector.Correct(sc.Plan, store.Snapshot(), attr.Digest, attr.Excluded, model.NowUnixNano())
	if err != nil {
		return err
	}
	ledger := baseline.NewLedger()
	rec1, err := ledger.Append(first)
	if err != nil {
		return err
	}
	rec2, err := ledger.Append(revised)
	if err != nil {
		return err
	}
	// Replaying the same frozen inputs must return the existing revision.
	replay1, err := ledger.Append(first)
	if err != nil {
		return err
	}
	if err := ledger.VerifyReplay(corrector, sc.Plan, store.SnapshotAt, goodRef); err != nil {
		return err
	}
	// A reference service with no journal coverage is structurally
	// uncorrectable: the experiment cohorts have full data, but the baseline
	// has none, so no other window or service may be substituted for it.
	gapRef, err := baseline.NewReference("edge-baseline", sc.Graph.Revision(), "edge", sc.Plan.Metric, pre, post, 2)
	if err != nil {
		return err
	}
	gapped, err := (&baseline.Corrector{Graph: sc.Graph, Reference: gapRef}).Correct(sc.Plan, store.Snapshot(), attr.Digest, attr.Excluded, model.NowUnixNano())
	if err != nil {
		return err
	}
	payload := map[string]any{
		"topology_revision":   sc.Graph.Revision(),
		"reference":           goodRef,
		"first_revision":      rec1,
		"revised_revision":    rec2,
		"idempotent_revision": replay1,
		"chains":              ledger.Chains(),
		"uncorrectable":       gapped,
	}
	raw, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if *out != "" {
		if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
			return err
		}
		return os.WriteFile(*out, raw, 0o644)
	}
	_, err = os.Stdout.Write(raw)
	return err
}
