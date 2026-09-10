# Reliability contracts

This document states the guarantees narrowly enough to test them. It separates
what the code enforces from behavior delegated to an external system.

## 1. Idempotent logical ingestion and immutable revisions

`source_key` identifies one logical job. `source_version` identifies an
immutable canonical payload:

- the same key/version/hash returns the existing job;
- the same key/version with a different hash is rejected;
- a lower or equal unknown version is rejected;
- a higher version is accepted only when no worker owns the job.

Accepting a correction preserves the revision and attempt history, invalidates
prior downstream attempts and delivery intents, removes the no-longer-current
mart row, and returns the stable job to `registered`.

## 2. Atomic claim and stale-worker fencing

Database bootstrap sets a busy timeout before requesting WAL mode. If multiple
processes open a new or outdated file together, migration acquires one
`BEGIN IMMEDIATE` lock, re-reads `user_version` after waiting, and applies every
remaining schema step in that single transaction. Competing openers then observe
the completed version instead of replaying a stale migration plan.

A worker claims a stage inside `BEGIN IMMEDIATE`. The claim compares the job
version and source version observed before the transaction with the current
row, then verifies the supplied input checksum against the current payload or
active upstream artifact. A correction or recomputation that lands between
read and claim therefore returns `busy`; stale bytes cannot be labeled as the
new revision. The handler receives the payload snapshot captured by the
successful claim. A concurrent worker likewise sees `busy` rather than starting
a duplicate attempt.

The claim records owner, expiry, attempt number, input checksum, source version,
attempt cause, and required SHA-256 code/config/schema/pipeline fingerprints.
New claims reject missing or placeholder identities; `legacy` is reserved for
rows upgraded from older schemas. Completion again checks owner/stage/version.
A worker that lost ownership cannot commit a late result.

## 3. Renewable lease and reclaim

While stage code runs, a heartbeat on a separate SQLite connection extends the
lease with the same owner/stage/version predicates. A failed heartbeat turns the
eventual commit into a concurrency conflict.

If heartbeat and worker stop, time alone does not mutate history. On the next
claim after expiry, the old running attempt becomes `abandoned` and a new attempt
claims the same stage. This is metadata recovery; it does not promise to kill an
orphan operating-system process.

## 4. Attempt-scoped, checksummed artifacts

Each attempt writes to its own URI:

```text
artifacts/job-{job_id}/{stage}/attempt-{attempt}.json
```

The writer creates a temporary file, flushes and `fsync`s it, then exposes the
complete file with `os.replace`. New catalog entries store workdir-relative URIs,
SHA-256, row count, stage, and attempt. A downstream reader resolves the URI
under the configured workdir and recomputes SHA-256 before parsing it. Legacy
absolute and UNC URIs are rejected before filesystem access. An old private
database must have its catalog paths deliberately migrated to workdir-relative
form before this public implementation will consume them.

The filesystem operation and SQLite commit are separate boundaries. A crash can
leave an uncataloged orphan file, but it cannot advance DB state. The code makes
no distributed-transaction claim.

## 5. Auditable computation identity

Every stage attempt records five identities:

- source revision;
- code fingerprint;
- config fingerprint;
- schema/contract fingerprint;
- combined pipeline fingerprint and derived cache key.

These fields make a recomputation attributable instead of treating every output
with the same source checksum as equivalent.

## 6. Retry versus targeted reprocessing

`retry JOB_ID` is allowed only for a failed job and restarts exactly its failed
stage. Successful upstream checkpoints stay active. Only that failed-stage
execution is classified `retry`; a first downstream execution remains `initial`.
The recovered-job KPI additionally requires a published job and a successful,
non-invalidated retry in its active lineage. A failed retry later superseded by
reprocessing or a source revision remains visible in history but is not counted
as recovery through retry.

`reprocess JOB_ID --from-stage STAGE` handles a deliberate code, config, or
contract correction. It rejects a running job, requires an active successful
parent checkpoint for non-ingest stages, marks selected/downstream attempts and
delivery intents invalidated, removes the current mart row, and rewinds lifecycle
state to the selected boundary. Repeated attempts caused by this operation are
classified `reprocess`. History is retained. A higher source version uses the
separate `source_revision` cause, while replacing an expired lease uses
`reclaim`; none inflate the retry metric. Migration v5 backfills only causes
provable from old audit rows: first attempts and atomic lease reclaims. Every
other repeated historical attempt is `legacy`, including a source-version
boundary, because a queued retry, revision, or reprocess could have been
superseded before the next claim. New v5 executions record their exact cause at
claim time.

## 7. Fail-closed quality gate

Input types and required event IDs are validated before metric calculation. The
validate stage then checks identity, revision, event-ID uniqueness, non-empty
facts, complete-round bounds, event-round bounds, and kill/headshot invariants.

Failure commits the DQ report, artifact catalog entry, attempt failure, and job
failure metadata. It does not create `mart_match_performance`, a published state,
or a deliverable outbox intent. Diagnostics survive precisely because invalid
data never masquerades as success.

The failure transaction also persists a typed `failure_kind` on the job and
attempt. Only an explicit `DataQualityError` is `data_quality`; an exception in
the validate handler itself is `execution`, so operational crashes cannot
inflate the DQ-blocked KPI. Migration labels only failures proven by a false DQ
receipt and leaves ambiguous historical causes as `legacy`.

## 8. Publication and outbox boundary

After a green DQ receipt and verified inputs, the serving row, `published` job
state, and deterministic outbox intent are committed in one SQLite transaction.
Re-executing the same publish attempt is idempotent. A deliberate reprocess can
create a new intent for its new published artifact; the old intent is retained
as invalidated history, and only the current intent remains deliverable.

A partial unique index owns the `(match_id, player_id)` serving grain. If two
logical source keys race to publish the same pair, SQLite admits one winner. The
loser becomes a failed publish attempt with a readable `ServingGrainConflict`
receipt; it cannot create a duplicate mart row or outbox intent. Legacy migration
placeholders are excluded from that index and rejected for all new inputs.

The table is a durable handoff, not network delivery. The demo has no notifier,
retry/backoff policy, or exactly-once claim for an external consumer.
`outbox --ack` only simulates a consumer acknowledgement.

## 9. Observable contracts

The operational model can answer, without parsing logs:

- current jobs by lifecycle/execution state;
- all attempts and their terminal status;
- actual failed-stage retries, deliberate reprocessing, source corrections,
  lease reclaims, abandoned attempts, and invalidated work;
- average and p95 completed-stage duration;
- active source revision and superseded history;
- input/output checksums and computation fingerprints;
- pending versus acknowledged delivery intents.

The deterministic showcase exercises success, blocking DQ failure, transient
failure followed by retry, and expired-lease reclaim. The resulting dashboard
and marts are evidence of queryable control-plane state, not production SLAs.

Within each export or dashboard command, all required mart rows are materialized
inside one explicit SQLite read snapshot. The snapshot is released before CSV
or SVG writes, so concurrent publication cannot mix query states within that
command and no transaction is held during filesystem I/O. The nine CSV files
are replaced sequentially, not as one atomic dataset: a production BI consumer
would need a generation manifest or atomic directory swap to avoid reading
between file replacements. CSV export and dashboard render are separate commands
and may intentionally observe different snapshots.

CSV is a spreadsheet-facing trust boundary. Every string whose first non-space
character is `=`, `+`, `-`, or `@` is prefixed with an apostrophe during export;
source-controlled text therefore remains inert when a reviewer opens a mart in
formula-capable software. Stored source values and SQL query results are not
mutated.

The local reference implementation also bounds one CLI input file, jobs per
invocation, canonical payload bytes, events per job, text length, match rounds,
and accepted event timestamps. The fixed 2000–2100 timestamp contract prevents
the contiguous date dimension from expanding across Python's full datetime
range. These are safety limits for the demo, not production capacity claims.

## Verification scope

Focused tests cover migrations, source revision rules, strict contracts, total
round semantics, conditional claim, heartbeat, reclaim, fencing, retry,
reprocessing, invalidation, artifact relocation/checksum checks, fail-closed DQ,
idempotent publication, outbox behavior, revision-versus-claim races, and
snapshot-consistent fixed-schema exports. CI repeats the
suite on Windows and Linux with Python 3.11 and 3.12, builds a wheel, installs it
in a clean temporary environment, and smoke-tests the installed CLI.

This does not test the complete private production system, a distributed
deployment, or a live FACEIT adapter; none of those are included here.
