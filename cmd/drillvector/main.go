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
	"strings"
	"time"

	"drillvector/internal/api"
	"drillvector/internal/attribution"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/processor"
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
	default:
		usage()
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "drillvector:", err)
		os.Exit(1)
	}
}
func usage() { fmt.Fprintln(os.Stderr, "usage: drillvector <demo|serve|import-v1|verify> [flags]") }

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
	receipts := fs.String("receipts", "", "processor receipt journal (default: alongside evidence)")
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
	receiptPath := *receipts
	if receiptPath == "" {
		receiptPath = strings.TrimSuffix(*evidence, ".jsonl") + ".receipts.v1.jsonl"
	}
	proc, err := processor.OpenFile(receiptPath, store, nil)
	if err != nil {
		return err
	}
	server := api.NewServer(catalog, plans, store, replay.NewLedger())
	server.Processor = proc
	httpServer := &http.Server{Addr: *addr, Handler: server.Handler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	log.Printf("DrillVector listening on %s (receipts=%s)", *addr, receiptPath)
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
