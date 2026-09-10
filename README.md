# CS2 Match Analytics Pipeline

**Languages:** **English** · [Русский](README.ru.md)

[![Python 3.11–3.12](https://img.shields.io/badge/Python-3.11%E2%80%933.12-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![MIT License](https://img.shields.io/badge/License-MIT-22C55E.svg)](LICENSE)
[![CI](https://github.com/shizoid21/resilient-cs2-analytics-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/shizoid21/resilient-cs2-analytics-pipeline/actions/workflows/ci.yml)
![Data: synthetic](https://img.shields.io/badge/Data-synthetic%20only-A78BFA)

**A failure-aware data and analytics pipeline that turns event-level match data
into trusted, Power BI-ready marts—with source revisions, quality gates,
lineage, and restart-safe orchestration.**

This is a reproducible reference implementation distilled from reliability
patterns used in a private production system. It shows how I approach Data and
Analytics Engineering: define the grain, make state explicit, reject bad data,
preserve evidence, and recover without silently duplicating results.

Portfolio case by [Anton Soltan](https://github.com/shizoid21) · Target roles:
**Data Engineer** · Analytics Engineer · BI Developer

**Python · SQL · SQLite · DAX · GitHub Actions**

[Evidence](docs/evidence.md) · [Architecture](docs/architecture.md) · [Data
model](docs/data-model.md) · [Reliability](docs/reliability.md)

> **Public evidence boundary:** this standalone case runs offline on synthetic
> data and needs no FACEIT token. Every result below is reproducible here and is
> not a private production claim. [See the evidence ledger](docs/evidence.md).

## What a recruiter can verify in 20 seconds

| Signal | Evidence in the repository |
|---|---|
| End-to-end data product ownership | a typed [Python pipeline](src/content_pipeline/pipeline.py), transactional [control plane](src/content_pipeline/db.py), nine SQL marts, and a [Power BI-ready semantic layer](bi/model.md) |
| Trusted BI metrics | explicit player-match grain, declared denominators, [dimensional modelling](docs/data-model.md), and [weighted DAX](bi/measures.dax) |
| Data quality by design | [named blocking checks](src/content_pipeline/pipeline.py) preserve diagnostics while preventing bad serving rows and delivery intents |
| Reliable, restart-safe operations | idempotency, source revisions, leases, stale-worker fencing, retry, and targeted [`reprocess`](src/content_pipeline/cli.py) are covered by [failure-path tests](tests/test_correctness_recovery.py) |
| Auditable delivery | [attempt-scoped artifacts, SHA-256 checksums, and lineage](docs/reliability.md) connect every accepted source revision to its output |
| Reproducible proof | [commands and observed results](docs/evidence.md), cross-platform [CI](.github/workflows/ci.yml), and a clean-wheel smoke test can be rerun without credentials |

The domain is CS2 content analytics; the patterns transfer directly to DWH
loads, local ELT jobs, report refresh pipelines, and other batch systems where
correctness and recovery matter more than fashionable infrastructure.

![Dashboard built from the deterministic synthetic workload](docs/assets/pipeline-dashboard.svg)

> **Reproducible showcase (seed 42):** 1,000 logical player-match jobs · 924
> published · 76 blocked by DQ · 54 recovered by a successful controlled retry · 34
> expired attempts reclaimed. These are deterministic demo results, not
> production claims.

## 60-second demo

The repository ships with synthetic data. **No FACEIT token, Steam account,
game installation, private database, or runtime network call is required.**

Inside a Python 3.11 or 3.12 environment:

```bash
python -m pip install -e .
content-pipeline run --input examples/events.json --db var/control.db --workdir var
content-pipeline status --db var/control.db
content-pipeline outbox --db var/control.db
content-pipeline export --db var/control.db --output var/exports
```

This creates a SQLite control plane, attempt-level audit history, checksummed JSON
artifacts, published player-match rows, durable outbox intents, and fixed-schema
CSV marts. Running the same input again is a no-op rather than a duplicate load.

Generate the complete deterministic BI showcase:

```bash
python -m content_pipeline.showcase --output var/showcase --count 1000 --seed 42
```

It writes `showcase.db`, `synthetic-input.json`, `showcase-manifest.json`, nine
analytics exports, `dashboard.svg`, and the checksummed `work/artifacts/` and
`work/published/` trees under `var/showcase/`. The tracked dashboard above is a
reviewed synthetic documentation artifact built from the same generator.

> Installation may contact PyPI when build tooling is not already cached. Once
> installed, the demo itself is local and offline.

<details>
<summary>Virtual-environment setup</summary>

Windows PowerShell:

```powershell
python -m venv .venv
. .\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
```

macOS / Linux:

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e ".[dev]"
```

</details>

## Tech stack

| Layer | Technology used | Portfolio signal |
|---|---|---|
| Pipeline and CLI | Python 3.11–3.12, standard library | typed contracts, deterministic ETL/ELT, recovery tooling |
| Control plane | SQLite, WAL, transactional SQL | schema migrations, idempotency, leases, optimistic concurrency |
| Analytics | SQL, dimensional modelling, fixed-schema CSV | facts/dimensions, grain control, DQ, lineage, operational marts |
| BI semantic layer | Power BI-ready model notes and DAX | additive measures, weighted KPR/HS%, pipeline KPIs |
| Delivery and quality | pytest, GitHub Actions, Dependabot | failure-path tests, Windows/Linux matrix, clean-wheel verification |
| Evidence | JSON receipts, SHA-256, generated SVG dashboard | auditable artifacts and a reproducible recruiter-facing result |

## Architecture

```mermaid
flowchart LR
    A[Synthetic event payload] --> B[Contract validation]
    B --> C[(SQLite control plane)]
    C --> D[Transform]
    D --> E{DQ gate}
    E -->|fail| F[Failure receipt]
    E -->|pass| G[Verified publish]
    G --> H[(Serving marts)]
    G --> I[(Durable outbox intent)]
    H --> J[CSV / BI dashboard]
    C --> K[Status · retry · reprocess]
```

The control plane is authoritative. A file existing on disk does not make a
stage successful: a worker must commit the expected owner, version, checksum,
receipt, and state transition.

- **Data plane:** raw and curated artifacts, DQ reports, serving rows, and CSVs.
- **Control plane:** jobs, source revisions, attempts, leases, lineage, recovery,
  and outbox intents.

See [Architecture](docs/architecture.md) for success/failure sequences and the
deliberate single-node trade-offs.

## Reliability contracts

| Risk | Implemented contract |
|---|---|
| Duplicate ingestion | stable business key and idempotent current source revision |
| Corrected source data | monotonic revision history and downstream invalidation |
| Wrong rate denominator | declared total match rounds, never only rounds containing events |
| Duplicate source events | required event IDs and a blocking uniqueness check before publication |
| Concurrent first startup | busy timeout plus one serialized, version-rechecked migration transaction |
| Concurrent workers | transactional claim, source-version/input fence, renewable lease, stale-worker fencing |
| Partial/corrupt output | attempt-scoped write, atomic file replacement, cataloged checksum, verified read |
| Bad analytical data | typed DQ failure with a persisted report; validator crashes remain operational failures |
| Spreadsheet formula text | centralized neutralization of formula-prefixed strings in every CSV export |
| Runaway local input | bounded file/job/payload/event/text/date contracts before expensive processing |
| Code/config correction | targeted `reprocess --from-stage` and auditable fingerprints |
| Duplicate delivery request | deterministic outbox identity committed with serving state |
| Mixed query snapshots | each export/render command materializes its required marts from one SQLite read snapshot |
| Moved or hostile catalog | portable relative artifact URIs; absolute and UNC checkpoint paths are rejected |

The filesystem and SQLite are **not** presented as one distributed transaction.
Files are replaced atomically on the filesystem; their catalog entry and stage
transition are committed in SQLite. The database remains authoritative, and a
downstream stage verifies the cataloged checksum before reading an artifact.

### Revision and recovery semantics

A logical source keeps one stable job identity. Each accepted payload has a
monotonic `source_version` and immutable hash in revision history. A correction
does not overwrite its predecessor; it becomes current and invalidates dependent
materialization.

`retry` repeats and counts only the failed stage. Manual reprocessing, source
revision recomputation, and expired-lease reclaim are persisted as separate
attempt causes. After a code or contract change, recompute from
an explicit upstream boundary:

```bash
content-pipeline reprocess 1 --from-stage transform --db var/control.db --workdir var
```

See [Reliability](docs/reliability.md) for claim, lease, fencing, artifact, DQ,
publication, and outbox semantics.

## Analytics layer

The showcase produces a reviewable star schema and operational marts. Its
durations are post-generated from a deterministic synthetic timing model so the
p95 is reproducible; they are **not runtime benchmarks or production SLAs**.

- `dim_date`, `dim_player`, and `dim_map`;
- `fact_content_performance` at player-match grain;
- `fact_pipeline_stage_attempt` at job-stage-attempt grain;
- `content_performance` with additive kills, headshots and rounds plus row-level ratios;
- `pipeline_health`, `pipeline_daily_summary`, and `stage_reliability` with
  throughput, failures, true failed-stage retries, reprocessing, source
  revisions, lease reclaims, average and p95 duration.

CSV headers are stable even for an empty result. DAX measures calculate ratios
from additive numerators and denominators instead of averaging pre-aggregated
percentages. Exact keys and DQ rules are in [Data model](docs/data-model.md);
runnable SQL is packaged under `src/content_pipeline/sql/` (indexed from `sql/`),
and Power BI notes are in `bi/`.

## FACEIT API and secrets

There is **no live FACEIT connector in this repository**. The pipeline consumes
an event-level analytical contract; pretending that a match-metadata endpoint
provides equivalent kill-event facts would make the demo misleading.

The fixture and showcase therefore always work without a token. The empty
`.env.example` documents a future credential boundary only. Any future adapter
must be optional, read `FACEIT_API_TOKEN` from the process environment, redact it
from logs, and use mocked HTTP responses in CI. No private-system credential or
data is included.

## What is proven—and what is not

**Executable coverage:** migrations and schema-version guard; deduplication and
source revisions; strict input validation and event-ID uniqueness; DB-enforced player-match grain; declared-total-round metric semantics; worker
claim, heartbeat, expiry, reclaim, and fencing; retry and targeted reprocessing;
fail-closed DQ; checksum lineage; idempotent publication; outbox intent;
fixed-schema analytics exports; clean wheel installation.

**Deliberate boundaries:** this is not a distributed platform, hosted service,
or the complete private production repository. It does not claim global
exactly-once delivery, a cross-resource filesystem/database transaction, live
FACEIT ingestion, or invented business-impact percentages. `outbox --ack` only
simulates acknowledgement by an external consumer.

SQLite fits this single-node workload and its small number of writers. A real
scale-out would move metadata to PostgreSQL, artifacts to object storage, and
scheduling/queueing to dedicated services only when concurrency and operations
justify them.

## Reviewer checks

```bash
python -m pip install -e ".[dev]"
python scripts/verify_public_repo.py
python -m pytest
python -m build --wheel
python scripts/smoke_wheel.py
```

The boundary verifier checks required files, local documentation links, UTF-8,
forbidden internal paths, local absolute paths, and common credential patterns.
CI runs the focused suite and built-wheel smoke on Ubuntu and Windows with Python
3.11 and 3.12. Exact release evidence and result interpretation are recorded in
[Release evidence](docs/evidence.md).

## Repository map

```text
.
├── src/content_pipeline/   # orchestration, contracts, control plane, marts, CLI
├── sql/                    # index of packaged serving-layer SQL contracts
├── bi/                     # Power BI model notes and DAX measures
├── examples/               # synthetic input only
├── tests/                  # behavior and failure-path tests
├── docs/                   # architecture, model, reliability, visual proof
├── scripts/                # public-boundary and built-wheel verification
└── .github/workflows/      # cross-platform CI
```

Designed and implemented by [Anton Soltan](https://github.com/shizoid21) —
**Data Engineer** · Analytics Engineer · BI Developer. Released under the [MIT
License](LICENSE). See [Trademarks and non-affiliation](TRADEMARKS.md).
