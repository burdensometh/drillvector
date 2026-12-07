package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/scenario"
	"drillvector/internal/scheduler"
	"drillvector/internal/waves"
)

// waveDemo runs the deterministic four-wave gradual rollout drill, analyzes
// every wave with the immutable-fact cohort rules, then appends a batch of
// late-arriving records and recomputes to demonstrate that late records only
// create a new pinned result while the first report replays identically.
func waveDemo(args []string) error {
	fs := flag.NewFlagSet("wave-demo", flag.ContinueOnError)
	out := fs.String("out", "", "optional JSON output path")
	ticks := fs.Int("ticks", scenario.WaveTickCount, "number of one-second ticks")
	iterations := fs.Int("bootstrap", 500, "bootstrap iterations per wave")
	late := fs.Int("late", 24, "number of late-arriving records to append")
	if err := fs.Parse(args); err != nil {
		return err
	}
	start := int64(1_800_000_000) * scenario.Second
	drill, err := scenario.BuildWaveDrill(start)
	if err != nil {
		return err
	}
	store := observe.NewMemory()
	sim := scheduler.WaveSimulator{
		Store: store,
		Config: scheduler.WaveConfig{
			Tick: scenario.Second, Ticks: *ticks, Start: drill.Start, Seed: 20261207,
			Profiles: drill.Profiles, RetryFailures: true, MaxAttempts: 2, ControlUnits: drill.ControlUnits,
		},
		Rollouts: drill.Rollouts,
	}
	run, err := sim.Run()
	if err != nil {
		return err
	}
	opts := scenario.WaveAnalysisOptions(*iterations)
	bookSnap1 := drill.Book.Snapshot()
	snap1 := store.Snapshot()
	report1, err := waves.Analyze(drill.Plan, bookSnap1, snap1, opts)
	if err != nil {
		return err
	}

	ledger := waves.NewLedger()
	rec1, _, err := ledger.Recompute("payment-wave-rollout", report1, start)
	if err != nil {
		return err
	}

	// Late-arriving records: ingested after the first analysis but carrying
	// event times inside wave C's post window. They advance only the evidence
	// generation; the wave fact book is untouched.
	lateIDs, err := appendLateRecords(store, drill, *late)
	if err != nil {
		return err
	}
	snap2 := store.Snapshot()
	report2, err := waves.Analyze(drill.Plan, drill.Book.Snapshot(), snap2, opts)
	if err != nil {
		return err
	}
	rec2, changed2, err := ledger.Recompute("payment-wave-rollout", report2, start+int64(*ticks)*scenario.Second)
	if err != nil {
		return err
	}

	// Recompute the exact first pinned tuple (book generation and evidence
	// generation captured by report1) and require a byte-identical digest.
	pinnedEvidence, err := store.SnapshotAt(report1.EvidenceGeneration)
	if err != nil {
		return err
	}
	pinnedBook, err := drill.Book.SnapshotAt(report1.BookGeneration)
	if err != nil {
		return err
	}
	replay1, err := waves.Analyze(drill.Plan, pinnedBook, pinnedEvidence, opts)
	if err != nil {
		return err
	}
	replayMatches := replay1.Digest == report1.Digest

	payload := map[string]any{
		"scenario": map[string]any{
			"name":          "payment-gradual-wave-drill",
			"start":         start,
			"ticks":         *ticks,
			"wave_count":    len(drill.Specs),
			"unit_count":    len(drill.Units),
			"wave_timeline": drill.Specs,
		},
		"simulation":            run,
		"first_report":          report1,
		"late_records_appended": len(lateIDs),
		"late_record_ids":       lateIDs,
		"after_late_report":     report2,
		"first_replay_matches":  replayMatches,
		"ledger":                ledger.History("payment-wave-rollout"),
		"ledger_second_changed": changed2,
		"first_ledger_digest":   rec1.Report.Digest,
		"second_ledger_digest":  rec2.Report.Digest,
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

// appendLateRecords appends deterministic late records for wave C treatment
// units whose event times fall in wave C's post window.
func appendLateRecords(store *observe.Store, drill scenario.WaveDrill, n int) ([]string, error) {
	var ids []string
	base := drill.Start
	// Wave C starts at start+200s; its post window is [200s, 240s).
	cUnits := []string{"payment-z0-4", "payment-z0-5", "payment-z1-4", "payment-z1-5"}
	for i := 0; i < n; i++ {
		unit := cUnits[i%len(cUnits)]
		seq := uint64(i + 1)
		eventTime := base + int64(205+i%30)*scenario.Second + int64(i)*1_000_000
		e := model.Evidence{
			ID:             fmt.Sprintf("late-%04d", i+1),
			Source:         "late-arrival-ingest",
			Sequence:       seq,
			ObservedAt:     base + 400*scenario.Second + int64(i), // ingested well after the window
			EventTime:      eventTime,
			Kind:           model.RequestEvidence,
			ServiceID:      "payment",
			UnitID:         unit,
			LogicalRequest: fmt.Sprintf("late-%04d", i+1),
			Attempt:        1,
			Metric:         "latency_ms",
			Value:          62 + float64(i%5),
			Success:        true,
			PerturbationID: "wave-c-payment-delay",
			Attributes:     map[string]string{"late_arrival": "true", "wave_id": "wave-c"},
		}
		receipt, err := store.Append(e)
		if err != nil {
			return ids, err
		}
		ids = append(ids, receipt.ID)
	}
	return ids, nil
}
