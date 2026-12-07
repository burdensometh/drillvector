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
go run ./cmd/drillvector migrate-v1 -in samples/checkout-v1.jsonl -out var/evidence.v2.jsonl
go run ./cmd/drillvector verify -journal var/evidence.v2.jsonl
go run ./cmd/drillvector serve -addr 127.0.0.1:8097 -evidence var/evidence.v2.jsonl
```

The legacy one-shot entry still works and is now backed by the same batch
engine (same `-in/-out/-source` flags and response keys):

```sh
go run ./cmd/drillvector import-v1 -in samples/checkout-v1.jsonl -out var/imported.v2.jsonl
go run ./cmd/drillvector verify -journal var/imported.v2.jsonl
```

## v1 → checksummed v2 batch migration

`migrate-v1` (and the compatibility `import-v1` command) upgrades a frozen
v1 JSONL stock into the checksummed v2 journal through a resumable batch
ledger. Control state lives next to the journal in `<out>.migration/`:

- `batch.json` — the pinned batch manifest. Before any record is written it
  fixes the exact source bytes (`sha256`, `size_bytes`, record count,
  absolute path) and the canonical policy digest: source identity, the v1
  `status` translation policy (`legacy-200-499-attribute` by default, or
  `strict-2xx-attribute`) and the same-logical-request conflict policy
  (`merge` by default, `reject`). The manifest carries its own SHA-256 and
  is published atomically.
- `<journal>` — the v2 ledger. Each legacy line becomes one version-2
  envelope with an evidence checksum and is appended plus fsynced one record
  at a time. The deterministic v1→v2 mapping is shared with the original
  `ImportV1`, so a one-shot import and a resumed batch produce identical
  evidence digests and journal bytes.
- `watermark.json` — the completion watermark, published only after every
  record is durable and `Store.Verify` passes. It records the committed
  record count, the journal generation/count/snapshot digest, and the
  deterministic logical-request merge reconciliation. It is written via
  temp-file + fsync + atomic rename + directory fsync.
- `lock` — an advisory `flock` serializing concurrent migrators on the same
  state directory; the kernel releases it if a process is killed.

**Interruption and resume.** Re-running the same command reopens the pinned
manifest, re-hashes the source and rejects any digest or policy drift, then
replays the checksummed journal. Each `(source,sequence)` position already
present with the pinned digest is the confirmed prefix and is skipped without
re-append; the scan still walks to the end of the file, so the tail is never
skipped. A torn final envelope from a kill mid-write is truncated on reopen
(an incomplete JSON tail only; a complete line with a bad checksum stays
fatal). The deterministic hook surface (`migration.Hooks`) and the opt-in
`DV_E2E_KILL=1` CLI drill (`go test ./cmd/drillvector/ -run
TestCLIRealSIGKILLResume`) cover crash resume.

**Concurrent v2 writes on the same logical request.** During migration a new
v2 write may share a v1 row's `logical_request` while living under a different
source identity. The resolution is performed atomically with the append
under the store lock:

- `-logical-conflict=merge` (default): the backfill keeps its own immutable
  source position; the overlapping rows form a deterministic merge group
  ordered by `(event_time, observed_at, source, sequence, id, attempt)` with
  a stable canonical member. The group is recorded in the result and in
  `watermark.merges`; `drillvector.BuildMigrationMergeGroups` /
  `CanonicalLogicalRequest` expose the same projection.
- `-logical-conflict=reject`: the colliding backfill is not written, the run
  fails with a typed `observe.LogicalConflictError` (CLI exit code 3 and a
  `"status":"conflict"` JSON report on stdout), and the batch stays resumable
  under the same pinned policy. Changing policy requires a new `-state`
  directory.

**Transition reads and rollback.** Old read entries keep working:

```sh
go run ./cmd/drillvector read-v1 -in samples/checkout-v1.jsonl [-format jsonl|raw|summary]
go run ./cmd/drillvector export-v1 -journal var/evidence.v2.jsonl -out var/roundtrip.v1.jsonl
go run ./cmd/drillvector migration-status -journal var/evidence.v2.jsonl
go run ./cmd/drillvector rollback-v1 -in samples/checkout-v1.jsonl -journal var/evidence.v2.jsonl \
    [-copy-to var/original-copy.jsonl]
```

The migrator only ever opens the source read-only. After the watermark is
published it `chmod`s the source to `0444` (`-lock-source=false` opts out).
The original bytes are never modified or moved, so rollback reads them
byte-for-byte: `rollback-v1` re-fingerprints the file against the pinned
manifest/watermark and, with `-copy-to`, writes a copy whose SHA-256 must
match the pin. The Go surface is `internal/migration` and the stable root
package aliases (`drillvector.MigrateV1`, `MigrationState`,
`VerifyMigrationRollback`, `DefaultMigrationConfig`).

The HTTP service (`serve`) exposes topology and plan reads, plan state
transitions, evidence append/snapshot, and analysis against the same
checksummed journal. Its bootstrap plan starts one minute after the process
so an operator can explicitly start it.

## Frozen contracts

- Windows are half-open `[start,end)` nanosecond intervals.
- A topology revision is the SHA-256 of its canonical services, dependencies, and creation time.
- A plan revision pins one topology revision and immutable assignments.
- Evidence identity is `(source,sequence)` plus a content digest; a retry cannot advance generation.
- An attribution result pins plan revision, topology revision, and evidence generation.
- v1 import is deterministic and retains the original status as an attribute.
- A migration batch pins the source file SHA-256/size and the policy digest;
  resume only accepts that pin, and the completion watermark is the single
  atomic commit point for the migrated tail.

Author-only probes, task candidates, fault variants, and acceptance material live outside this production directory.

