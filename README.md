# DrillVector

DrillVector is a local SRE experiment service for measuring the effect of a controlled perturbation while separating existing control-cohort movement. It freezes a weighted service topology, deterministically assigns local units to treatment and control strata, records immutable request and fault evidence, and produces a difference-in-differences interval with a replay receipt.

The included checkout scenario is entirely local and synthetic. It never injects traffic or failures into an external host.

## Product flows

1. Build a weighted service topology and freeze its content-addressed revision.
2. Create a time-bounded plan, stratify local units, and schedule one or more local perturbations.
3. Record request evidence in the checksummed v2 journal; duplicate source positions return the first receipt and conflicting content is rejected.
4. Analyze a frozen evidence generation against pre/post windows, exclude contaminated units, and replay the exact plan/topology/evidence tuple.
5. Cite a frozen unperturbed baseline service on its own reference windows, decompose each analysis bucket into common drift and residual change, and keep every correction revision in an append-only ledger.

## Baseline drift correction

A drill can lift the metric in both cohorts because of shared background movement, not the perturbation. The baseline flow attributes that movement against a frozen reference instead of assuming the control cohort absorbed it:

- A `baseline.Reference` pins the topology revision, the unperturbed baseline service, the metric, and its own half-open pre/post windows, all covered by a content digest.
- Each correction bucket lists the cohort raw changes, the baseline **common drift** (baseline post minus pre), and the cohort **residual changes** after subtracting it. The residual difference-in-differences equals the raw difference-in-differences on every correctable bucket.
- If the baseline service itself carries perturbation evidence, or either reference window has insufficient coverage, every affected bucket is emitted as `uncorrectable` with an explicit reason and zero drift fields. There is no fallback that borrows another service or another window; evidence outside the pinned windows is never used.
- Corrections are content-addressed revisions in an append-only ledger. Recomputing the same frozen plan, evidence generation, and reference returns the same revision (idempotent); newly arrived baseline evidence opens a new revision and never rewrites an old one. `Recompute`/`VerifyReplay` fail unless a revision's buckets and exclusion reasons reproduce exactly.

### HTTP and CLI

```sh
go run ./cmd/drillvector baseline-correct -out var/baseline-correction.json
```

The service exposes `POST /v1/plans/{id}/baseline-correct` (freeze a reference and record or replay a correction revision) and `GET /v1/plans/{id}/baseline-corrections?plan_revision=&reference_digest=` (read a revision chain).

## Quick start

```sh
go test ./...
go run ./cmd/drillvector demo -out var/demo-report.json
go run ./cmd/drillvector baseline-correct -out var/baseline-correction.json
go run ./cmd/drillvector import-v1 -in samples/checkout-v1.jsonl -out var/imported.v2.jsonl
go run ./cmd/drillvector verify -journal var/imported.v2.jsonl
go run ./cmd/drillvector serve -addr 127.0.0.1:8097 -evidence var/evidence.v2.jsonl
```

The HTTP service exposes topology and plan reads, plan state transitions, evidence append/snapshot, and analysis. Its bootstrap plan starts one minute after the process so an operator can explicitly start it.

## Frozen contracts

- Windows are half-open `[start,end)` nanosecond intervals.
- A topology revision is the SHA-256 of its canonical services, dependencies, and creation time.
- A plan revision pins one topology revision and immutable assignments.
- Evidence identity is `(source,sequence)` plus a content digest; a retry cannot advance generation.
- An attribution result pins plan revision, topology revision, and evidence generation.
- A baseline reference pins topology revision, baseline service, metric, and its own reference windows; its digest changes if any citation field changes.
- A correction revision pins the plan revision, topology revision, evidence generation, the owning attribution digest (when supplied), and the reference digest. The content digest excludes the wall-clock receipt time so identical frozen inputs always replay to the same revision.
- An uncorrectable bucket carries an explicit reason (`baseline service was perturbed during a reference window`, `baseline reference window lacks sufficient evidence coverage`, or `insufficient paired cohort observations`) and zero drift; no other window or service is substituted.
- v1 import is deterministic and retains the original status as an attribute.

Author-only probes, task candidates, fault variants, and acceptance material live outside this production directory.

