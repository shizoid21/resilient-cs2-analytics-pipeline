# Architecture

## Purpose and scope

This repository isolates the data-platform core of a private, single-node
production workflow. The public implementation receives synthetic event-level
match data and demonstrates four concerns end to end:

1. durable orchestration state;
2. verifiable data transformation and quality;
3. recovery from source, code, and worker failures;
4. BI serving and operational observability.

It deliberately excludes live APIs, media processing, schedulers, notifications,
and private operator data. SQLite is both the control-plane store and local
serving database; JSON files model immutable data-plane artifacts.

## Components

| Component | Responsibility | Source of truth |
|---|---|---|
| CLI | register payloads, run, retry, reprocess, inspect, export | no state of its own |
| Pipeline runner | execute ordered stages and renew worker leases | committed control-plane state |
| SQLite control plane | jobs, revisions, attempts, leases, artifacts, outbox | authoritative metadata |
| Artifact store | attempt-scoped raw, curated, DQ, and publish JSON | bytes verified against catalog checksum |
| Analytics exporter | execute packaged SQL contracts and write fixed-schema CSV | current SQLite serving state |
| Showcase generator | build a deterministic workload and SVG dashboard | synthetic seed and generated database |

## Successful path

```mermaid
sequenceDiagram
    participant CLI
    participant DB as SQLite control plane
    participant W as Worker
    participant FS as Artifact store
    participant BI as Serving layer

    CLI->>DB: register(source_key, source_version, payload hash)
    DB-->>CLI: stable job_id, created/no-op
    W->>DB: BEGIN IMMEDIATE + claim(stage, version, source, input, lease)
    loop while work is active
        W->>DB: conditional lease heartbeat
    end
    W->>FS: temp write + fsync + os.replace
    W->>DB: attempt receipt + catalog row + next state
    Note over DB: one SQLite transaction
    W->>DB: evaluate blocking DQ contract
    W->>FS: materialize published JSON
    W->>DB: serving row + outbox intent + published state
    BI->>DB: materialize marts in one read snapshot
```

The four lifecycle transitions are explicit:

```text
registered --ingest--> raw --transform--> transformed --validate--> validated --publish--> published
```

A failure sets `lifecycle_state=failed`, records `failed_stage`, clears the live
stage/lease fields, and preserves the attempt evidence.

## Worker-loss path

```mermaid
sequenceDiagram
    participant A as Worker A
    participant DB as SQLite
    participant B as Worker B

    A->>DB: claim transform (owner A, version N)
    A->>DB: heartbeat while healthy
    A--xDB: process and heartbeat stop
    B->>DB: claim while lease is live
    DB-->>B: busy
    Note over DB: lease expires
    B->>DB: claim transform
    DB->>DB: prior attempt = abandoned
    DB-->>B: new attempt (owner B, version N+1)
    A-->>DB: late commit with old version
    DB-->>A: rejected by fencing
```

An expired attempt is marked `abandoned` when the next worker claims that stage;
there is no background daemon that changes it merely because wall-clock time
passes. The version/owner checks prevent the old worker from committing after a
reclaim.

## Corrections and recomputation

`source_key` identifies one logical source and retains a stable `job_id`.
`source_version` identifies an immutable payload revision:

- replaying the same key/version/hash is a no-op;
- reusing a version with different bytes is rejected;
- a higher version is accepted only while the job is not running;
- the prior source revision, attempts, and artifacts remain in audit history;
- prior attempts and delivery intents are marked invalidated, the current mart
  row is removed, and the job returns to `registered`.

`retry` rewinds only the failed stage and marks only that next failed-stage
execution as `retry`; downstream first attempts are not retries. `reprocess
--from-stage` is a deliberate code/config/contract correction with its own
attempt cause: it invalidates the selected stage and downstream attempts while
requiring an active successful parent checkpoint. Source revisions and expired
lease reclaims also have separate causes. Every new attempt records its cause,
source, code, config, schema, and combined pipeline fingerprints plus a cache key.

## Storage consistency boundary

The artifact store and SQLite are separate resources and are not claimed to
participate in one transaction.

1. A worker writes an attempt-specific temporary file, flushes it, and uses
   `os.replace` to expose a complete file.
2. It then commits the artifact catalog row, receipt, and lifecycle transition in
   one SQLite transaction.
3. A downstream stage resolves the workdir-relative URI and recomputes SHA-256
   before reading.

A crash between steps 1 and 2 can leave an unreferenced file. It cannot make the
database report a successful stage. The DB is authoritative; orphan cleanup is
a separate maintenance concern. New artifacts use portable relative URIs;
absolute and UNC catalog paths are rejected before access. Older private
catalogs require an explicit path migration rather than an implicit trust bypass.

BI commands use a separate consistency boundary: every requested mart is copied
from one SQLite read snapshot, the transaction is released, and only then are
CSV or SVG files written. Concurrent publishers remain available under WAL, but
one command cannot mix their before/after query states. Multi-file publication
is not atomic; a production consumer would require a generation manifest or
atomic directory swap, and a separately invoked dashboard may see a later state.

## Why SQLite here

The workload is intentionally single-node with a small number of writers and
large work performed outside the metadata database. SQLite provides constraints,
WAL, transactional claims, and simple local recovery without operating a server.
`BEGIN IMMEDIATE` plus conditional updates serializes the short claim/commit
boundaries; it does not pretend to make CPU-heavy work single-threaded.

Scale-out would change the boundaries rather than only the product names:

1. move operational metadata to PostgreSQL;
2. move artifacts to versioned object storage;
3. separate workers and use a queue/orchestrator;
4. export runtime metrics to an observability backend;
5. define delivery semantics for a real outbox consumer.

Airflow, Kafka, or a cloud warehouse are not included merely for portfolio
keywords; the current architecture is sized to the demonstrated workload.
