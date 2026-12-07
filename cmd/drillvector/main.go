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
	"drillvector/internal/migration"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/replay"
	"drillvector/internal/scenario"
	"drillvector/internal/scheduler"
	"drillvector/internal/topology"
)

func main() {
	os.Exit(runCLI(os.Args[1:], os.Stdout, os.Stderr))
}

// runCLI is the testable command dispatcher. It returns a process exit code.
func runCLI(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usageText)
		return 2
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "demo":
		if err := runDemo(rest, stdout); err != nil {
			return fail(stderr, err)
		}
	case "serve":
		if err := runServe(rest); err != nil {
			return fail(stderr, err)
		}
	case "import-v1":
		if err := runImportV1(rest, stdout, stderr); err != nil {
			return fail(stderr, err)
		}
	case "migrate-v1", "migrate":
		if err := runMigrate(rest, stdout, stderr); err != nil {
			return fail(stderr, err)
		}
	case "migration-status", "migrate-status":
		if err := runMigrationStatus(rest, stdout, stderr); err != nil {
			return fail(stderr, err)
		}
	case "rollback-v1", "rollback":
		if err := runRollback(rest, stdout, stderr); err != nil {
			return fail(stderr, err)
		}
	case "read-v1":
		if err := runReadV1(rest, stdout, stderr); err != nil {
			return fail(stderr, err)
		}
	case "export-v1":
		if err := runExportV1(rest, stdout, stderr); err != nil {
			return fail(stderr, err)
		}
	case "verify":
		if err := runVerify(rest, stdout, stderr); err != nil {
			return fail(stderr, err)
		}
	case "-h", "--help", "help":
		fmt.Fprint(stdout, usageText)
		return 0
	default:
		fmt.Fprintf(stderr, "drillvector: unknown command %q\n\n%s", cmd, usageText)
		return 2
	}
	return 0
}

const usageText = `usage: drillvector <command> [flags]

commands:
  demo               run the deterministic checkout experiment and print a report
  serve              serve the local experiment HTTP API
  import-v1          migrate a v1 JSONL stock into a checksummed v2 journal
                     (batch-pinned, resumable; same flags as migrate-v1)
  migrate-v1         batch migration with pinned source digest/policy, atomic
                     watermark, resume, and deterministic logical-request merge
  migration-status   show batch/watermark state for a migration state dir
  read-v1            read a legacy v1 JSONL file (jsonl | raw | summary)
  export-v1          export a v2 journal back to the legacy v1 JSONL shape
  rollback-v1        verify the pinned original bytes are intact and readable
  verify             checksum-verify a v2 journal
`

func fail(stderr io.Writer, err error) int {
	var ee *exitError
	if errors.As(err, &ee) {
		fmt.Fprintf(stderr, "drillvector: %v\n", ee.err)
		return ee.code
	}
	fmt.Fprintf(stderr, "drillvector: %v\n", err)
	return 1
}

func newFlagSet(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprintf(stderr, "usage: drillvector %s [flags]\n\nflags:\n", name)
		fs.PrintDefaults()
	}
	return fs
}

func writeJSON(out io.Writer, v any) error {
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func runDemo(args []string, out io.Writer) error {
	fs := newFlagSet("demo", os.Stderr)
	outPath := fs.String("out", "", "optional JSON output path")
	ticks := fs.Int("ticks", 120, "number of one-second ticks")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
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
	if *outPath != "" {
		if err := os.MkdirAll(filepath.Dir(*outPath), 0o755); err != nil {
			return err
		}
		return os.WriteFile(*outPath, raw, 0o644)
	}
	_, err = out.Write(raw)
	return err
}

func runServe(args []string) error {
	fs := newFlagSet("serve", os.Stderr)
	addr := fs.String("addr", "127.0.0.1:8097", "listen address")
	evidence := fs.String("evidence", "var/evidence.v2.jsonl", "evidence journal")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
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
	server := api.NewServer(catalog, plans, store, replay.NewLedger())
	httpServer := &http.Server{Addr: *addr, Handler: server.Handler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	log.Printf("DrillVector listening on %s", *addr)
	return httpServer.ListenAndServe()
}

// migrationFlags collects the shared batch-migration flags.
type migrationFlags struct {
	in              *string
	out             *string
	state           *string
	source          *string
	statusPolicy    *string
	logicalConflict *string
	lockSource      *bool
	dryRun          *bool
}

func registerMigrationFlags(fs *flag.FlagSet, defaultSource string) migrationFlags {
	return migrationFlags{
		in:              fs.String("in", "", "v1 JSONL input file"),
		out:             fs.String("out", "", "checksummed v2 journal output"),
		state:           fs.String("state", "", "migration state directory (default: <out>.migration)"),
		source:          fs.String("source", defaultSource, "source identity stamped on migrated positions"),
		statusPolicy:    fs.String("status-policy", observe.StatusPolicyLegacy, "v1 status translation policy (legacy-200-499-attribute | strict-2xx-attribute)"),
		logicalConflict: fs.String("logical-conflict", observe.LogicalConflictMerge, "same logical request resolution (merge | reject)"),
		lockSource:      fs.Bool("lock-source", true, "chmod the source v1 file to read-only after the watermark publishes"),
		dryRun:          fs.Bool("dry-run", false, "pin and report the plan without writing journal or state"),
	}
}

func (f migrationFlags) config() migration.Config {
	cfg := migration.DefaultConfig(*f.in, *f.out)
	if *f.state != "" {
		cfg.StateDir = *f.state
	}
	cfg.Policy = migration.Policy{
		Version:         migration.FormatVersion,
		SourceIdentity:  *f.source,
		StatusPolicy:    *f.statusPolicy,
		LogicalConflict: *f.logicalConflict,
		MetricDefault:   "latency_ms",
		IDScheme:        "v1-line-sha256-8",
	}
	cfg.LockSourceAfterDone = *f.lockSource
	return cfg
}

func runMigrate(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("migrate-v1", stderr)
	flags := registerMigrationFlags(fs, "legacy-v1")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *flags.in == "" || *flags.out == "" {
		return errors.New("-in and -out are required")
	}
	cfg := flags.config()
	if *flags.dryRun {
		pin, err := migration.FingerprintSource(*flags.in)
		if err != nil {
			return err
		}
		return writeJSON(stdout, map[string]any{
			"dry_run":       true,
			"source":        pin,
			"policy":        cfg.Policy,
			"policy_digest": cfg.Policy.Digest(),
			"journal":       cfg.JournalPath,
			"state_dir":     cfg.StateDir,
		})
	}
	res, err := migration.Run(nil, cfg)
	if err != nil {
		var lce *observe.LogicalConflictError
		if errors.As(err, &lce) {
			// Machine-readable conflict report on stdout; the wrapped error
			// is printed by the dispatcher and carries exit code 3.
			_ = writeJSON(stdout, map[string]any{"status": "conflict", "logical_conflict": lce})
			return &exitError{code: 3, err: err}
		}
		return err
	}
	if len(res.Merged) > 0 {
		fmt.Fprintf(stderr, "migration: %d logical-request overlap(s) resolved by deterministic merge; see watermark.merges\n", len(res.Merged))
	}
	return writeJSON(stdout, res)
}

// exitError carries a non-1 process exit code for expected control-flow
// outcomes such as a policy conflict.
type exitError struct {
	code int
	err  error
}

func (e *exitError) Error() string { return e.err.Error() }
func (e *exitError) Unwrap() error { return e.err }

func runImportV1(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("import-v1", stderr)
	flags := registerMigrationFlags(fs, "legacy-v1")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *flags.in == "" || *flags.out == "" {
		return errors.New("-in and -out are required")
	}
	cfg := flags.config()
	res, err := migration.Run(nil, cfg)
	if err != nil {
		return err
	}
	// Keep the historical import-v1 response keys and add batch diagnostics.
	payload := map[string]any{
		"command":            "import-v1",
		"imported":           res.Source.Records,
		"processed":          res.Source.Records,
		"appended":           res.Appended,
		"already_confirmed":  res.AlreadyConfirmed,
		"duplicate_receipts": res.DuplicateReceipts,
		"resumed":            res.Resumed,
		"status":             res.Status,
		"batch_id":           res.BatchID,
		"state_dir":          res.StateDir,
		"generation":         res.Journal.Generation,
		"journal":            *flags.out,
	}
	if res.Watermark != nil {
		payload["watermark"] = res.Watermark
	}
	if len(res.Merged) > 0 {
		payload["merged"] = res.Merged
	}
	return writeJSON(stdout, payload)
}

func runMigrationStatus(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("migration-status", stderr)
	state := fs.String("state", "", "migration state directory")
	journal := fs.String("journal", "", "v2 journal (used to derive <journal>.migration)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	dir := *state
	if dir == "" {
		if *journal == "" {
			return errors.New("-state or -journal is required")
		}
		dir = migration.DefaultStateDir(*journal)
	}
	report, err := migration.LoadStatus(dir)
	if err != nil {
		return err
	}
	return writeJSON(stdout, report)
}

func runRollback(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("rollback-v1", stderr)
	in := fs.String("in", "", "original v1 JSONL file")
	state := fs.String("state", "", "migration state directory")
	journal := fs.String("journal", "", "v2 journal (used to derive state directory)")
	copyTo := fs.String("copy-to", "", "optional path to receive a byte-identical copy of the original")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	receipt, err := migration.VerifyRollback(migration.RollbackConfig{
		SourcePath:  *in,
		StateDir:    *state,
		JournalPath: *journal,
		CopyTo:      *copyTo,
	})
	if err != nil {
		return err
	}
	return writeJSON(stdout, receipt)
}

func runReadV1(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("read-v1", stderr)
	in := fs.String("in", "", "v1 JSONL input file")
	format := fs.String("format", "jsonl", "output format: jsonl | raw | summary")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *in == "" {
		return errors.New("-in is required")
	}
	switch *format {
	case "summary":
		pin, err := migration.FingerprintSource(*in)
		if err != nil {
			return err
		}
		return writeJSON(stdout, pin)
	case "raw":
		f, err := os.Open(*in)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.Copy(stdout, f)
		return err
	case "jsonl":
		f, err := os.Open(*in)
		if err != nil {
			return err
		}
		defer f.Close()
		enc := json.NewEncoder(stdout)
		_, err = observe.ScanV1(f, func(_ uint64, _ []byte, rec observe.V1Record) error {
			return enc.Encode(rec)
		})
		return err
	default:
		return fmt.Errorf("unknown -format %q (jsonl|raw|summary)", *format)
	}
}

func runExportV1(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("export-v1", stderr)
	journal := fs.String("journal", "", "v2 journal")
	out := fs.String("out", "", "v1 output file (default: stdout)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *journal == "" {
		return errors.New("-journal is required")
	}
	store, err := observe.Open(*journal)
	if err != nil {
		return err
	}
	snap := store.Snapshot()
	requestCount := 0
	for _, e := range snap.Events {
		if e.Kind == model.RequestEvidence {
			requestCount++
		}
	}
	if *out == "" {
		return observe.ExportV1(stdout, snap.Events)
	}
	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(*out, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if err := observe.ExportV1(f, snap.Events); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return writeJSON(stdout, map[string]any{"exported": requestCount, "out": *out, "journal": *journal})
}

func runVerify(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("verify", stderr)
	journal := fs.String("journal", "", "v2 journal")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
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
	return writeJSON(stdout, map[string]any{"status": "ok", "generation": snap.Generation, "count": snap.Count, "digest": snap.Digest})
}
