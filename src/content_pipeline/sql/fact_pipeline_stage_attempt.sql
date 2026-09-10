-- Grain: one persisted execution attempt; lifecycle fields can reach a terminal
-- state or later receive explicit source-revision invalidation metadata.
SELECT
  sr.job_id,
  j.source_key,
  sr.source_version,
  sr.stage,
  sr.attempt,
  sr.attempt_cause,
  sr.status,
  sr.failure_kind,
  CASE WHEN sr.attempt_cause = 'initial' THEN 1 ELSE 0 END AS is_initial,
  CASE WHEN sr.attempt_cause = 'retry' THEN 1 ELSE 0 END AS is_retry,
  CASE WHEN sr.attempt_cause = 'reprocess' THEN 1 ELSE 0 END AS is_reprocess,
  CASE WHEN sr.attempt_cause = 'source_revision' THEN 1 ELSE 0 END
    AS is_source_revision,
  CASE WHEN sr.attempt_cause = 'reclaim' THEN 1 ELSE 0 END AS is_reclaim,
  CASE WHEN sr.attempt_cause = 'legacy' THEN 1 ELSE 0 END AS is_legacy,
  CASE WHEN sr.status = 'failed' THEN 1 ELSE 0 END AS is_failed,
  CASE WHEN sr.status = 'abandoned' THEN 1 ELSE 0 END AS is_abandoned,
  CASE WHEN sr.invalidated_at IS NOT NULL THEN 1 ELSE 0 END AS is_invalidated,
  sr.row_count,
  CASE WHEN sr.finished_at IS NOT NULL THEN
    ROUND((julianday(sr.finished_at) - julianday(sr.started_at)) * 86400.0, 3)
  END AS duration_seconds,
  date(sr.started_at) AS started_date_key,
  sr.started_at,
  sr.finished_at,
  sr.pipeline_fingerprint,
  sr.cache_key,
  sr.invalidated_at,
  sr.invalidation_reason
FROM stage_runs AS sr
JOIN pipeline_jobs AS j USING (job_id)
ORDER BY sr.started_at, sr.job_id, sr.stage, sr.attempt;
