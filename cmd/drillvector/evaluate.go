package main

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"

	"drillvector/internal/attribution"
	"drillvector/internal/evaluation"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/replay"
	"drillvector/internal/scenario"
	"drillvector/internal/scheduler"
)

// evaluate runs the frozen checkout scenario through a matrix of contamination
// strategies and confidence-interval methods. Each variant gets a full
// analysis identity; the output records receipts, identity digests and
// sample-set/estimator classifications against the legacy baseline.
func evaluate(args []string) error {
	fs := flag.NewFlagSet("evaluate", flag.ContinueOnError)
	out := fs.String("out", "", "optional JSON output path")
	ticks := fs.Int("ticks", 120, "number of one-second ticks")
	parallel := fs.Bool("parallel", false, "run matrix variants concurrently")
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

	base := attribution.Options{
		PreWindow: pre, PostWindow: post, Confidence: .95,
		BootstrapIterations: 1000, Seed: 44,
		ExcludeOverlap: true, DeduplicateRetries: true, MinimumPerCohort: 2,
	}
	variants := []evaluation.Variant{
		{Name: "legacy-baseline", Options: base},
		{Name: "bootstrap-v1-same-seed", Options: func() attribution.Options {
			o := base
			o.Estimator = model.EstimatorClusterBootstrap
			o.EstimatorVersion = model.VersionV1
			o.Strategy = model.StrategyLegacyOverlap
			o.StrategyVersion = model.VersionV1
			return o
		}()},
		{Name: "bootstrap-v1-seed-7", Options: func() attribution.Options {
			o := base
			o.Seed = 7
			o.Estimator = model.EstimatorClusterBootstrap
			o.EstimatorVersion = model.VersionV1
			o.Strategy = model.StrategyLegacyOverlap
			o.StrategyVersion = model.VersionV1
			return o
		}()},
		{Name: "topology-exposure-direct-bootstrap", Options: func() attribution.Options {
			o := base
			o.Estimator = model.EstimatorClusterBootstrap
			o.EstimatorVersion = model.VersionV1
			o.Strategy = model.StrategyTopologyExposure
			o.StrategyVersion = model.VersionV1
			return o
		}()},
		{Name: "topology-exposure-direct-normal", Options: func() attribution.Options {
			o := base
			o.Estimator = model.EstimatorClusterNormal
			o.EstimatorVersion = model.VersionV1
			o.Strategy = model.StrategyTopologyExposure
			o.StrategyVersion = model.VersionV1
			return o
		}()},
		{Name: "overlap-policy-rules-only", Options: func() attribution.Options {
			o := base
			o.Estimator = model.EstimatorLegacyDiDBootstrap
			o.EstimatorVersion = model.VersionV1
			o.Strategy = model.StrategyOverlapPolicy
			o.StrategyVersion = model.VersionV1
			return o
		}()},
	}

	ledger := replay.NewLedger()
	runner := evaluation.NewRunner(&attribution.Engine{Graph: sc.Graph}, ledger)
	var matrix *evaluation.Matrix
	if *parallel {
		matrix, err = runner.RunParallel(sc.Plan, snap, variants, 0, model.NowUnixNano())
	} else {
		matrix, err = runner.Run(sc.Plan, snap, variants, 0, model.NowUnixNano())
	}
	if err != nil {
		return err
	}

	// Cross-decompositions for the two informative axes.
	decompSample, err := evaluation.Decompose(&attribution.Engine{Graph: sc.Graph}, sc.Plan, snap, base, variants[3].Options)
	if err != nil {
		return err
	}
	decompEstimator, err := evaluation.Decompose(&attribution.Engine{Graph: sc.Graph}, sc.Plan, snap, variants[3].Options, variants[4].Options)
	if err != nil {
		return err
	}
	reuseCheck := map[string]any{}
	if rec, ok := ledger.ByIdentity(matrix.Results[0].Record.Result.IdentityDigest); ok {
		reuseCheck["baseline_identity"] = matrix.Results[0].Record.Result.IdentityDigest
		reuseCheck["baseline_receipt_id"] = rec.Receipt.ID
	}
	// Re-run the baseline identity through the same ledger to prove reuse.
	reused, err := ledger.Recompute(&attribution.Engine{Graph: sc.Graph}, sc.Plan, snap, base, model.NowUnixNano())
	if err != nil {
		return err
	}
	reuseCheck["rerun_reused"] = reused.Reused
	reuseCheck["rerun_receipt_id"] = reused.Receipt.ID
	reuseCheck["receipt_id_matches"] = reused.Receipt.ID == matrix.Results[0].Record.Receipt.ID

	payload := map[string]any{
		"scenario":       "checkout-latency-drill",
		"simulation":     run,
		"windows":        map[string]any{"pre": pre, "post": post},
		"evidence":       map[string]any{"generation": snap.Generation, "digest": snap.Digest, "count": snap.Count},
		"matrix":         matrix,
		"decompositions": map[string]any{"sample_axis_baseline_to_exposure": decompSample, "estimator_axis_exposure_bootstrap_to_normal": decompEstimator},
		"reuse_check":    reuseCheck,
		"methods":        map[string]any{"estimators": attribution.DefaultEstimatorRegistry().Info(), "strategies": attribution.DefaultStrategyRegistry().Info()},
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
