# Data model and analytical contracts

## Operational model

Schema version 6 separates logical jobs, immutable source revisions, execution
attempts, physical artifacts, current serving state, and delivery intent.

```mermaid
erDiagram
    PIPELINE_JOBS ||--|{ SOURCE_REVISIONS : versions
    PIPELINE_JOBS ||--o{ STAGE_RUNS : executes
    STAGE_RUNS ||--o| ARTIFACTS : materializes
    PIPELINE_JOBS ||--o| MART_MATCH_PERFORMANCE : currently_publishes
    PIPELINE_JOBS ||--o{ OUTBOX_EVENTS : emits

    PIPELINE_JOBS {
        int job_id PK
        string source_key UK
        int source_version
        string payload_sha256
        string lifecycle_state
        string execution_state
        string current_stage
        string failed_stage
        string failure_kind
        string run_cause
        string run_from_stage
        string retry_stage
        int version
        string lease_owner
        datetime lease_until
    }
    SOURCE_REVISIONS {
        string source_key PK
        int source_version PK
        int job_id FK
        string payload_sha256
        datetime registered_at
        datetime superseded_at
    }
    STAGE_RUNS {
        int job_id PK_FK
        string stage PK
        int attempt PK
        int source_version
        string attempt_cause
        string status
        string failure_kind
        string input_sha256
        string output_sha256
        string pipeline_fingerprint
        string cache_key
        datetime invalidated_at
    }
    ARTIFACTS {
        int artifact_id PK
        int job_id FK
        string stage
        int attempt
        string uri
        string sha256
        int row_count
    }
    MART_MATCH_PERFORMANCE {
        int job_id PK_FK
        string source_key UK
        int source_version
        string match_id
        string player_id
        string map_name
        datetime played_at
        int round_count
        int kills
        int headshots
    }
    OUTBOX_EVENTS {
        string event_id PK
        int job_id FK
        string status
        datetime invalidated_at
    }
```

## Grain and ownership

| Relation | Grain | Purpose |
|---|---|---|
| `pipeline_jobs` | one row per logical `source_key` | current orchestration and source pointer |
| `source_revisions` | `source_key × source_version` | immutable payload/hash history |
| `stage_runs` | `job_id × stage × attempt` | attempt-level evidence; trigger cause, typed failure, terminal status and invalidation are explicit metadata |
| `artifacts` | `job_id × stage × attempt` | cataloged output for exactly one execution attempt |
| `mart_match_performance` | one current published player-match per logical job | BI-facing current-state fact |
| `outbox_events` | `job_id × successful publish attempt` | deterministic handoff per published artifact; invalidated history is retained |

`artifacts` has a composite foreign key to `stage_runs(job_id, stage, attempt)`.
An attempt can catalog at most one artifact. Historical artifacts remain
addressable, but downstream selection considers only successful, non-invalidated
attempts through the dedicated successful-artifact query. The general latest
artifact query intentionally remains available for persisted failure diagnostics.

`failure_kind` is written at failure time rather than inferred from
`failed_stage`: `data_quality` means an explicit `DataQualityError`, while
`execution` covers code or infrastructure failures. Migrated failures without
proof are `legacy`. A validator crash therefore cannot inflate the DQ-blocked
KPI.

The serving table additionally enforces a unique `(match_id, player_id)` index.
This is the physical player-match grain: two different source keys cannot publish
the same player in the same match. Placeholder identifiers inherited while
migrating older schemas are excluded from the index, but the current input
contract reserves and rejects those placeholder values.

## Input contract

Each JSON object is one logical player-match source:

| Field | Contract |
|---|---|
| `source_key` | stable non-empty business key |
| `source_version` | positive, monotonically increasing integer per source key |
| `match_id` | non-empty string; the migration placeholder is reserved |
| `player_id` | non-empty stable player identifier; the migration placeholder is reserved |
| `player` | non-empty display name |
| `map` | non-empty map name |
| `played_at` | ISO-8601 timestamp, normalized to UTC |
| `match_round_count` | positive integer declared by the source contract for the complete match |
| `events` | list of strict event objects |

Each event requires a stable, non-empty `event_id`, a positive integer
`round`, an allowed `type`, and a real boolean `headshot`. Python truthy coercion
is not accepted: the string `"false"` is invalid. Duplicate event IDs and an
event round greater than `match_round_count` remain diagnosable source issues:
they reach the blocking DQ gate and prevent publication.

The curated player-match record keeps both:

- `round_count`: the declared total match rounds, used as the KPR denominator;
- `observed_round_count`: distinct rounds that contain an event, used for
  completeness diagnostics rather than as the denominator.

## Lineage

```text
source revision payload + SHA-256
  -> ingest artifact + receipt
  -> transform artifact + receipt
  -> DQ report + receipt
       |-- failed: diagnostic remains; serving/outbox stay absent
       `-- passed: published artifact
                     -> current serving row
                     -> durable outbox intent
```

Successful receipts contain job, stage, attempt, attempt cause, source version, input/output
checksums, row count, code/config/schema/pipeline fingerprints, and cache key.
The publish artifact links the curated and quality checksums. Before any
downstream read, the file checksum must match the catalog.

## Blocking data-quality rules

Publication requires all of the following:

- curated source key and revision equal the job's current source;
- event count and declared match round count are positive;
- event IDs are unique within the player-match payload;
- observed round count is between zero and total match rounds;
- maximum event round does not exceed total match rounds;
- kills are non-negative;
- headshots are between zero and kills.

The DQ report lists every named check and its boolean result. A failed report is
an artifact and attempt receipt, then the job becomes `failed`; it does not create
a serving row or deliverable outbox event. SQLite `CHECK` constraints provide a
second guard on the serving table.

## Analytical model

The SQL files packaged under `src/content_pipeline/sql/` are the executable
single source of truth. `sql/README.md` indexes their grains for review.

| Export | Grain / use |
|---|---|
| `dim_date` | one calendar day with calendar attributes plus ISO week-year keys across match and orchestration activity |
| `dim_player` | one player in current published facts |
| `dim_map` | one normalized map in current published facts |
| `fact_content_performance` | one current published player-match revision |
| `fact_pipeline_stage_attempt` | one job-stage-attempt with its current audit attributes |
| `content_performance` | serving-friendly player-match projection |
| `pipeline_health` | one current logical job with attempt rollups |
| `pipeline_daily_summary` | one registration cohort date |
| `stage_reliability` | one pipeline stage across observed attempts |

`kills_per_round = SUM(kills) / SUM(round_count)` and headshot percentage uses
the same additive-ratio principle. Averaging already-computed row percentages
would weight small matches incorrectly. Operational duration metrics include
average and nearest-rank p95 for completed attempts. Attempt causes are mutually
exclusive: `initial`, actual failed-stage `retry`, deliberate `reprocess`,
`source_revision`, lease `reclaim`, or migration-only `legacy`. The marts expose
each category separately; an attempt number greater than one is not itself a
retry.

Exports always write the declared UTF-8 CSV header, including when a mart returns
zero rows. That keeps the downstream BI import contract stable. All mart rows in
one export are read from a single SQLite snapshot. Source-controlled string
cells with a formula prefix are neutralized at the CSV boundary; facts in SQLite
and SQL query results keep their original value. The files themselves are
replaced sequentially, so atomic dataset publication remains a downstream
deployment concern.
