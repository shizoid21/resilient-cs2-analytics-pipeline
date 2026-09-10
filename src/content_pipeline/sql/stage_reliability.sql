-- Grain: one pipeline stage over all observed attempts.
WITH measured AS (
  SELECT
    stage,
    (julianday(finished_at) - julianday(started_at)) * 86400.0
      AS duration_seconds,
    ROW_NUMBER() OVER (
      PARTITION BY stage
      ORDER BY (julianday(finished_at) - julianday(started_at)) * 86400.0
    ) AS duration_rank,
    COUNT(*) OVER (PARTITION BY stage) AS duration_count
  FROM stage_runs
  WHERE finished_at IS NOT NULL
),
durations AS (
  SELECT
    stage,
    ROUND(AVG(duration_seconds), 3) AS average_duration_seconds,
    ROUND(MAX(CASE
      WHEN duration_rank = CAST((95 * duration_count + 99) / 100 AS INTEGER)
      THEN duration_seconds
    END), 3) AS p95_duration_seconds
  FROM measured
  GROUP BY stage
),
attempts AS (
  SELECT
    stage,
    COUNT(*) AS attempts,
    SUM(CASE WHEN status = 'succeeded' THEN 1 ELSE 0 END) AS succeeded_attempts,
    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_attempts,
    SUM(CASE WHEN status = 'abandoned' THEN 1 ELSE 0 END) AS abandoned_attempts,
    SUM(CASE WHEN attempt_cause = 'initial' THEN 1 ELSE 0 END)
      AS initial_attempts,
    SUM(CASE WHEN attempt_cause = 'retry' THEN 1 ELSE 0 END)
      AS retry_attempts,
    SUM(CASE WHEN attempt_cause = 'reprocess' THEN 1 ELSE 0 END)
      AS reprocess_attempts,
    SUM(CASE WHEN attempt_cause = 'source_revision' THEN 1 ELSE 0 END)
      AS source_revision_attempts,
    SUM(CASE WHEN attempt_cause = 'reclaim' THEN 1 ELSE 0 END)
      AS reclaim_attempts,
    SUM(CASE WHEN attempt_cause = 'legacy' THEN 1 ELSE 0 END)
      AS legacy_attempts,
    SUM(CASE WHEN invalidated_at IS NOT NULL THEN 1 ELSE 0 END)
      AS invalidated_attempts
  FROM stage_runs
  GROUP BY stage
)
SELECT
  a.stage,
  CASE a.stage
    WHEN 'ingest' THEN 1 WHEN 'transform' THEN 2
    WHEN 'validate' THEN 3 WHEN 'publish' THEN 4
  END AS stage_order,
  a.attempts,
  a.succeeded_attempts,
  a.failed_attempts,
  a.abandoned_attempts,
  a.initial_attempts,
  a.retry_attempts,
  a.reprocess_attempts,
  a.source_revision_attempts,
  a.reclaim_attempts,
  a.legacy_attempts,
  a.invalidated_attempts,
  ROUND(100.0 * a.failed_attempts / NULLIF(a.attempts, 0), 1)
    AS failure_rate_pct,
  ROUND(100.0 * a.abandoned_attempts / NULLIF(a.attempts, 0), 1)
    AS abandonment_rate_pct,
  ROUND(100.0 * a.retry_attempts / NULLIF(a.attempts, 0), 1)
    AS retry_rate_pct,
  ROUND(100.0 * a.reclaim_attempts / NULLIF(a.attempts, 0), 1)
    AS reclaim_rate_pct,
  d.average_duration_seconds,
  d.p95_duration_seconds
FROM attempts AS a
LEFT JOIN durations AS d USING (stage)
ORDER BY stage_order;
