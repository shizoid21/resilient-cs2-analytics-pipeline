-- Grain: one registration cohort date with outcome and attempt aggregates.
WITH job_cohorts AS (
  SELECT
    date(created_at) AS date_key,
    COUNT(*) AS jobs_registered,
    SUM(CASE WHEN lifecycle_state = 'published' THEN 1 ELSE 0 END)
      AS jobs_published,
    SUM(CASE WHEN lifecycle_state = 'failed' THEN 1 ELSE 0 END) AS jobs_failed,
    SUM(CASE
      WHEN lifecycle_state = 'failed' AND failure_kind = 'data_quality' THEN 1
      ELSE 0
    END) AS jobs_dq_blocked,
    SUM(CASE
      WHEN lifecycle_state = 'failed'
       AND COALESCE(failure_kind, 'legacy') <> 'data_quality' THEN 1
      ELSE 0
    END) AS jobs_other_failed
  FROM pipeline_jobs
  GROUP BY date(created_at)
),
attempts AS (
  SELECT
    date(j.created_at) AS date_key,
    COUNT(sr.job_id) AS stage_attempts,
    SUM(CASE WHEN sr.attempt_cause = 'initial' THEN 1 ELSE 0 END)
      AS initial_attempts,
    SUM(CASE WHEN sr.attempt_cause = 'retry' THEN 1 ELSE 0 END)
      AS retry_attempts,
    SUM(CASE WHEN sr.attempt_cause = 'reprocess' THEN 1 ELSE 0 END)
      AS reprocess_attempts,
    SUM(CASE WHEN sr.attempt_cause = 'source_revision' THEN 1 ELSE 0 END)
      AS source_revision_attempts,
    SUM(CASE WHEN sr.attempt_cause = 'reclaim' THEN 1 ELSE 0 END)
      AS reclaim_attempts,
    SUM(CASE WHEN sr.attempt_cause = 'legacy' THEN 1 ELSE 0 END)
      AS legacy_attempts,
    SUM(CASE WHEN sr.status = 'failed' THEN 1 ELSE 0 END) AS failed_attempts,
    SUM(CASE WHEN sr.status = 'abandoned' THEN 1 ELSE 0 END)
      AS abandoned_attempts
  FROM pipeline_jobs AS j
  LEFT JOIN stage_runs AS sr USING (job_id)
  GROUP BY date(j.created_at)
)
SELECT
  j.date_key,
  j.jobs_registered,
  j.jobs_published,
  j.jobs_failed,
  j.jobs_dq_blocked,
  j.jobs_other_failed,
  ROUND(100.0 * j.jobs_published / NULLIF(j.jobs_registered, 0), 1)
    AS publish_rate_pct,
  COALESCE(a.stage_attempts, 0) AS stage_attempts,
  COALESCE(a.initial_attempts, 0) AS initial_attempts,
  COALESCE(a.retry_attempts, 0) AS retry_attempts,
  COALESCE(a.reprocess_attempts, 0) AS reprocess_attempts,
  COALESCE(a.source_revision_attempts, 0) AS source_revision_attempts,
  COALESCE(a.reclaim_attempts, 0) AS reclaim_attempts,
  COALESCE(a.legacy_attempts, 0) AS legacy_attempts,
  COALESCE(a.failed_attempts, 0) AS failed_attempts,
  COALESCE(a.abandoned_attempts, 0) AS abandoned_attempts
FROM job_cohorts AS j
LEFT JOIN attempts AS a USING (date_key)
ORDER BY j.date_key;
