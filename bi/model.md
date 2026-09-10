# Analytical model contract

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_CONTENT_PERFORMANCE : played_date_key
    DIM_DATE ||--o{ FACT_PIPELINE_STAGE_ATTEMPT : started_date_key
    DIM_PLAYER ||--o{ FACT_CONTENT_PERFORMANCE : player_id
    DIM_MAP ||--o{ FACT_CONTENT_PERFORMANCE : map_key

    FACT_CONTENT_PERFORMANCE {
        int job_id
        string source_key
        int source_version
        string match_id
        string player_id
        string map_key
        date played_date_key
        int round_count
        int kills
        int headshots
        string artifact_sha256
    }

    FACT_PIPELINE_STAGE_ATTEMPT {
        int job_id
        int source_version
        string stage
        int attempt
        string attempt_cause
        string status
        string failure_kind
        bool is_initial
        bool is_retry
        bool is_reprocess
        bool is_source_revision
        bool is_reclaim
        bool is_abandoned
        decimal duration_seconds
        string pipeline_fingerprint
    }
```

`fact_content_performance` deliberately contains only the current successfully
published revision. `fact_pipeline_stage_attempt` retains execution history,
including failed, abandoned and invalidated attempts. This separates business
state from worker history and prevents retry counts from inflating content KPIs.
`attempt_cause` is a persisted, mutually exclusive category: a retry is only the
failed stage restarted by `retry`; manual recomputation, source correction, and
lease reclaim remain separate operational workloads.
`failure_kind` is persisted separately: DQ blocks do not rely on the stage name,
so a validate-stage runtime crash remains an execution failure.
`recovered_via_retry` is true only when a published job still depends on a
successful, non-invalidated retry; historical failed or superseded retries do
not inflate recovery.

All sample identities and metrics are synthetic. The model demonstrates grain,
relationships and calculation semantics; it does not claim to reproduce a
third-party API schema.
