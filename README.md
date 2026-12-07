# DrillVector

DrillVector is a local SRE experiment service for measuring the effect of a controlled perturbation while separating existing control-cohort movement. It freezes a weighted service topology, deterministically assigns local units to treatment and control strata, records immutable request and fault evidence, and produces a difference-in-differences interval with a replay receipt.

The included checkout scenario is entirely local and synthetic. It never injects traffic or failures into an external host.

## Product flows

1. Build a weighted service topology and freeze its content-addressed revision.
2. Create a time-bounded plan, stratify local units, and schedule one or more local perturbations.
3. Record request evidence in the checksummed v2 journal; duplicate source positions return the first receipt and conflicting content is rejected.
4. Analyze a frozen evidence generation against pre/post windows, exclude contaminated units, and replay the exact plan/topology/evidence tuple.

## Quick start

```sh
go test ./...
go run ./cmd/drillvector demo -out var/demo-report.json
go run ./cmd/drillvector wave-demo -out var/wave-report.json
go run ./cmd/drillvector import-v1 -in samples/checkout-v1.jsonl -out var/imported.v2.jsonl
go run ./cmd/drillvector verify -journal var/imported.v2.jsonl
go run ./cmd/drillvector serve -addr 127.0.0.1:8097 -evidence var/evidence.v2.jsonl -waves var/waves.v2.jsonl
```

The HTTP service exposes topology and plan reads, plan state transitions, evidence append/snapshot, analysis, and the wave fact book plus per-wave analysis. Its bootstrap plan starts one minute after the process so an operator can explicitly start it.

## Gradual wave rollouts (波次归因)

Operators enable a perturbation step by step across the processing units of one service. The `internal/waves` package (re-exported as `drillvector.Wave*` and aliased under `internal/wave`) attributes each wave against its own evidenced start boundary while enforcing cumulative exposure rules:

1. **Immutable wave facts.** A `waves.Book` is an append-only, checksummed journal of `WaveFact` records (`wave_declared`, `wave_started`, `unit_started`, `wave_ended`, `wave_aborted`). Identity is `(source, sequence)` plus a content digest: a retry returns the first receipt, conflicting content at a position is rejected, and every append advances a generation. Books persist as version-1 checksummed JSONL and support `SnapshotAt(generation)` pinning.
2. **Actual boundaries with evidence.** `waves.Resolve` reconstructs each `Wave` timeline. The actual start/end come from lifecycle facts when present and otherwise from the earliest/latest perturbation-bearing evidence. Every boundary carries `Anchor` ids that resolve to a fact id or an evidence id; the resolved `Wave` keeps its full fact chain and linked evidence ids, so any recomputation can explain the real start and end of each wave.
3. **Cohort rules per wave.** For wave *w* the treatment arm is the units the wave actually executed. Control candidates are every other assigned unit except units executed by an earlier wave: units that never entered *w* — including units reserved for later waves and units a partial abort never reached — remain controls. A unit already exposed by an earlier wave is excluded at unit level, and any candidate record lying inside another active wave interval is excluded at record level, so exposed units can never re-enter an unperturbed sample.
4. **Abort preserves executed facts.** A `wave_aborted` fact fixes the terminal boundary and the executed unit set. The aborted wave is still analyzed over its executed subset with the post window clipped at the abort instant; declared-but-not-executed units stay in the control pool.
5. **Late records only form new results.** A `WaveReport` pins `evidence_generation`/`evidence_digest` and `book_generation`/`book_digest` and carries a deterministic digest (no wall-clock field). Appending late evidence or facts advances a generation and yields a new report; recomputing the pinned tuple reproduces the earlier digest byte-for-byte. `waves.Ledger` retains every report in append order and dedups identical recomputation against the latest record.
6. **Estimation.** Each wave reports stratified difference-in-differences buckets (same conventions as the classic engine) with a cluster-bootstrap interval when at least two complete strata exist and a deterministic unit-cluster bootstrap fallback otherwise.

The deterministic `wave-demo` command builds a 20-unit payment drill with four waves (three bounded rollouts and one aborted partial rollout), generates checksummed evidence, analyzes all waves, appends 24 late-arriving records, recomputes, verifies the first pinned report replays identically, and writes the full report/ledger JSON. The HTTP equivalents are `GET/POST /v1/waves/facts` and `POST /v1/plans/{id}/waves/analyze` (accepts `pre_duration_ns`, `post_duration_ns`, optional `evidence_generation`/`book_generation`, bootstrap and dedup options).

## Frozen contracts

- Windows are half-open `[start,end)` nanosecond intervals.
- A topology revision is the SHA-256 of its canonical services, dependencies, and creation time.
- A plan revision pins one topology revision and immutable assignments.
- Evidence identity is `(source,sequence)` plus a content digest; a retry cannot advance generation.
- An attribution result pins plan revision, topology revision, and evidence generation.
- A wave report additionally pins the immutable wave book generation/digest; wave facts share the `(source,sequence)` + content-digest identity contract, and cumulative exposure exclusion is fixed by the resolved wave order.
- v1 import is deterministic and retains the original status as an attribute.

Author-only probes, task candidates, fault variants, and acceptance material live outside this production directory.

