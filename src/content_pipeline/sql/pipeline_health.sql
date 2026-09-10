-- Grain: one current logical pipeline job with execution-history rollups.
WITH attempts AS (
  SELECT
    job_id,
    COUNT(*) AS stage_attempts,
    SUM(CASE WHEN attempt_cause = 'initial' THEN 1 ELSE 0 END)
      AS initial_attempts,
    SUM(CASE WHEN attempt_cause = 'retry' THEN 1 ELSE 0 END)
      AS retry_attempts,
    SUM(CASE
      WHEN attempt_cause = 'retry'
       AND status = 'succeeded'
       AND invalidated_at IS NULL THEN 1
      ELSE 0
    END) AS successful_active_retry_attempts,
    SUM(CASE WHEN attempt_cause = 'reprocess' THEN 1 ELSE 0 END)
      AS reprocess_attempts,
    SUM(CASE WHEN attempt_cause = 'source_revision' THEN 1 ELSE 0 END)
      AS source_revision_attempts,
    SUM(CASE WHEN attempt_cause = 'reclaim' THEN 1 ELSE 0 END)
      AS reclaim_attempts,
    SUM(CASE WHEN attempt_cause = 'legacy' THEN 1 ELSE 0 END)
      AS legacy_attempts,
    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_attempts,
    SUM(CASE WHEN status = 'abandoned' THEN 1 ELSE 0 END) AS abandoned_attempts,
    SUM(CASE WHEN invalidated_at IS NOT NULL THEN 1 ELSE 0 END)
      AS invalidated_attempts,
    ROUND(SUM(CASE WHEN finished_at IS NOT NULL THEN
      (julianday(finished_at) - julianday(started_at)) * 86400.0
      ELSE 0 END), 3) AS observed_stage_seconds
  FROM stage_runs
  GROUP BY job_id
)
SELECT
  j.job_id,
  j.source_key,
  j.source_version,
  j.lifecycle_state,
  j.execution_state,
  j.failed_stage,
  j.failure_kind,
  COALESCE(a.stage_attempts, 0) AS stage_attempts,
  COALESCE(a.initial_attempts, 0) AS initial_attempts,
  COALESCE(a.retry_attempts, 0) AS retry_attempts,
  COALESCE(a.successful_active_retry_attempts, 0)
    AS successful_active_retry_attempts,
  CASE
    WHEN j.lifecycle_state = 'published'
     AND COALESCE(a.successful_active_retry_attempts, 0) > 0 THEN 1
    ELSE 0
  END AS recovered_via_retry,
  COALESCE(a.reprocess_attempts, 0) AS reprocess_attempts,
  COALESCE(a.source_revision_attempts, 0) AS source_revision_attempts,
  COALESCE(a.reclaim_attempts, 0) AS reclaim_attempts,
  COALESCE(a.legacy_attempts, 0) AS legacy_attempts,
  COALESCE(a.failed_attempts, 0) AS failed_attempts,
  COALESCE(a.abandoned_attempts, 0) AS abandoned_attempts,
  COALESCE(a.invalidated_attempts, 0) AS invalidated_attempts,
  COALESCE(a.observed_stage_seconds, 0) AS observed_stage_seconds,
  j.created_at,
  j.updated_at,
  j.published_at
FROM pipeline_jobs AS j
LEFT JOIN attempts AS a USING (job_id)
ORDER BY j.job_id;
