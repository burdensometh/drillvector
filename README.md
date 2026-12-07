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
go run ./cmd/drillvector evaluate -out var/evaluation-matrix.json
go run ./cmd/drillvector import-v1 -in samples/checkout-v1.jsonl -out var/imported.v2.jsonl
go run ./cmd/drillvector verify -journal var/imported.v2.jsonl
go run ./cmd/drillvector serve -addr 127.0.0.1:8097 -evidence var/evidence.v2.jsonl
```

`evaluate` runs the frozen checkout scenario through a matrix of contamination
strategies and confidence-interval methods (legacy baseline, versioned
cluster bootstrap with alternate seeds, normal cluster CI, and
topology-exposure / overlap-policy exclusion) and emits identity digests,
receipt reuse checks, and sample-set-vs-estimator classifications.

The HTTP service exposes topology and plan reads, plan state transitions, evidence append/snapshot, and analysis. Its bootstrap plan starts one minute after the process so an operator can explicitly start it.

## Frozen contracts

- Windows are half-open `[start,end)` nanosecond intervals.
- A topology revision is the SHA-256 of its canonical services, dependencies, and creation time.
- A plan revision pins one topology revision and immutable assignments.
- Evidence identity is `(source,sequence)` plus a content digest; a retry cannot advance generation.
- An attribution result pins plan revision, topology revision, and evidence generation.
- v1 import is deterministic and retains the original status as an attribute.

## Analysis identity, receipts and comparable revisions

Parallel evaluations of different contamination strategies and CI methods must
not share receipts by accident. Every attribution therefore carries a complete
`AnalysisIdentity` (SHA-256 of its canonical JSON, exposed as
`identity_digest`), covering:

- coordinates: `plan_id`, `plan_revision`, `topology_revision`,
  `evidence_generation`, `metric`, the half-open pre/post windows;
- estimator identity: versioned method `name@version`, confidence level,
  bootstrap iterations and the random seed;
- exclusion rules: the versioned contamination strategy (`name@version`) and
  its parameters (exposure threshold, overlap flags, evidence requirement),
  plus retry deduplication, the minimum per-cohort count and the legacy
  overlap flag.

The replay ledger keys receipts by that identity digest inside a **scope**
digest of `(plan_id, plan_revision, topology_revision, evidence_generation,
metric)`:

- The exact same analysis inputs reuse the original receipt
  (`Record.reused = true`, unchanged receipt id and attribution digest).
- Changing any identity component — method version, parameter, seed or
  exclusion rule — mints a new receipt with the next `revision` number in the
  same scope and links the previous attribution digest. The revisions are
  directly comparable.
- A different evidence generation opens a different scope series.
- `Attribution.Digest` is the deterministic content digest (wall-clock
  `created_at` is metadata and excluded), so an old method recomputed in a new
  process or ledger reproduces the same digest and receipt id.

Each attribution also carries a `sample_manifest`: the sorted consumed
evidence ids, excluded ids, per-stratum/cohort/phase groups and a
`fingerprint`. Revision comparison (`revision.Compare`, exported as
`drillvector.CompareRevisions` and folded into `report.Compare`) classifies a
difference as `sample_set` (the consumed rows/units changed — contamination
rules or windows), `estimator` (method version/parameters/seed changed on the
same sample), `mixed`, `exclusion_rules` (rules changed but the sample is
identical), `coordinates` or `identical`, with added/removed evidence ids,
new/resolved exclusions and changed strata. `evaluation.Decompose` additionally
splits the point-estimate delta into sample-set and estimator components via a
2×2 cross-evaluation.

Methods and strategies are dispatched through strict versioned registries
(`attribution.DefaultEstimatorRegistry` / `DefaultStrategyRegistry`, exposed
via `drillvector.DefaultEstimatorRegistry`):

- estimators: the frozen
  `stratified-difference-in-differences-cluster-bootstrap@1` (bit-for-bit the
  baseline numbers), the canonical `cluster-bootstrap@1` (same algorithm) and
  the deterministic `cluster-normal@1`;
- strategies: `none@1`, `legacy-overlap@1` (the frozen heuristic),
  `topology-exposure@1` (exclude units whose stratum reaches a perturbation at
  or above `min_exposure_probability`, default `1` = direct-hit services) and
  `overlap-policy@1` (the `contamination.Policy` evaluator).

An explicitly requested unknown method or strategy returns an error naming
the registered catalog; the engine never silently falls back to a default
implementation. The legacy `attribution.Options` entry point (empty
`estimator`/`strategy` selectors) reproduces the frozen analysis exactly. The
HTTP API accepts the same selectors on `POST /v1/plans/{id}/analyze`, exposes
the catalog at `GET /v1/analysis/methods` and the identity-addressed history
at `GET /v1/plans/{id}/revisions`.

The end-to-end contract suite for this identity/revision layer lives in
`internal/dv05verify` and runs with `go test ./...`.

Author-only probes, task candidates, fault variants, and acceptance material live outside this production directory.

