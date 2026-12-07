# DrillVector

DrillVector is a local SRE experiment service for measuring the effect of a controlled perturbation while separating existing control-cohort movement. It freezes a weighted service topology, deterministically assigns local units to treatment and control strata, records immutable request and fault evidence, and produces a difference-in-differences interval with a replay receipt.

The included checkout scenario is entirely local and synthetic. It never injects traffic or failures into an external host.

## Product flows

1. Build a weighted service topology and freeze its content-addressed revision.
2. Create a time-bounded plan, stratify local units, and schedule one or more local perturbations.
3. Record request evidence in the checksummed v2 journal; duplicate source positions return the first receipt and conflicting content is rejected.
4. Run the local processor, which commits the logical request, concrete attempt, observed service result and perturbation identity as one durable receipt (`internal/processor`, journal `receipts.v1.jsonl`). Resending the same attempt returns the first evidence generation; the same attempt key with changed content conflicts; the next legitimate retry is an independent attempt. Reopening reconciles committed receipts back into the evidence store, so an interruption between the evidence write and the receipt commit never loses an observed service effect and duplicate resends never advance the source watermark or attribution counts.
5. Analyze a frozen evidence generation against pre/post windows, exclude contaminated units, and replay the exact plan/topology/evidence tuple.

The HTTP service exposes the processor at `POST /v1/processor/attempts` (201 first commit, 200 duplicate replay, 409 content conflict) and `GET /v1/processor/receipts`; `drillvector serve` opens the receipt journal next to the evidence journal by default.

## Quick start

```sh
go test ./...
go run ./cmd/drillvector demo -out var/demo-report.json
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
- A processor receipt binds `(logical_request, attempt)` to the service result and perturbation id and is the single commit unit for an attempt; its attempt key is idempotent with content conflict, and the per-source watermark advances only on the first commit.
- An attribution result pins plan revision, topology revision, and evidence generation.
- v1 import is deterministic and retains the original status as an attribute.

Author-only probes, task candidates, fault variants, and acceptance material live outside this production directory.

