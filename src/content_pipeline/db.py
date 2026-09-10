"""SQLite control plane for the public pipeline sample.

The database stores orchestration metadata plus the sample's canonical JSON
payload revisions; larger derived payloads live in the artifact store. Business
state, stage attempts, artifact lineage and delivery intents are separate grains
so recovery and audit queries stay explicit.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 6
STAGES = ("ingest", "transform", "validate", "publish")
FAILURE_KINDS = ("data_quality", "execution")
ATTEMPT_CAUSES = (
    "initial",
    "retry",
    "reprocess",
    "source_revision",
    "reclaim",
    "legacy",
)
RUN_CAUSES = ("initial", "reprocess", "source_revision", "legacy")
FINGERPRINT_FIELDS = ("code", "config", "schema", "pipeline")
MAX_CANONICAL_PAYLOAD_BYTES = 2 * 1024 * 1024
MAX_SOURCE_KEY_LENGTH = 512
MAX_SQLITE_INTEGER = 2**63 - 1
STAGE_TRANSITIONS = {
    "ingest": ("registered", "raw"),
    "transform": ("raw", "transformed"),
    "validate": ("transformed", "validated"),
    "publish": ("validated", "published"),
}

MIGRATION_1 = """
CREATE TABLE IF NOT EXISTS pipeline_jobs (
    job_id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_key TEXT NOT NULL UNIQUE,
    payload_json TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    lifecycle_state TEXT NOT NULL DEFAULT 'registered'
      CHECK(lifecycle_state IN (
        'registered','raw','transformed','validated','published','failed'
      )),
    execution_state TEXT NOT NULL DEFAULT 'idle'
      CHECK(execution_state IN ('idle','running','failed')),
    current_stage TEXT
      CHECK(current_stage IS NULL OR current_stage IN (
        'ingest','transform','validate','publish'
      )),
    failed_stage TEXT
      CHECK(failed_stage IS NULL OR failed_stage IN (
        'ingest','transform','validate','publish'
      )),
    last_error TEXT,
    lease_owner TEXT,
    lease_until TEXT,
    version INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    published_at TEXT,
    CHECK(
      execution_state <> 'running'
      OR (current_stage IS NOT NULL AND lease_owner IS NOT NULL AND lease_until IS NOT NULL)
    ),
    CHECK(execution_state = 'running' OR (lease_owner IS NULL AND lease_until IS NULL)),
    CHECK(lifecycle_state = 'failed' OR execution_state <> 'failed')
);

CREATE TABLE IF NOT EXISTS stage_runs (
    job_id INTEGER NOT NULL REFERENCES pipeline_jobs(job_id) ON DELETE CASCADE,
    stage TEXT NOT NULL CHECK(stage IN ('ingest','transform','validate','publish')),
    attempt INTEGER NOT NULL,
    status TEXT NOT NULL
      CHECK(status IN ('running','succeeded','failed','abandoned')),
    input_sha256 TEXT NOT NULL,
    output_sha256 TEXT,
    row_count INTEGER,
    receipt_json TEXT,
    error TEXT,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    PRIMARY KEY (job_id, stage, attempt)
);

CREATE TABLE IF NOT EXISTS artifacts (
    artifact_id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL REFERENCES pipeline_jobs(job_id) ON DELETE CASCADE,
    stage TEXT NOT NULL CHECK(stage IN ('ingest','transform','validate','publish')),
    uri TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(job_id, stage, uri, sha256)
);

CREATE TABLE IF NOT EXISTS outbox_events (
    event_id TEXT PRIMARY KEY,
    job_id INTEGER NOT NULL REFERENCES pipeline_jobs(job_id) ON DELETE CASCADE,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending'
      CHECK(status IN ('pending','sent')),
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    sent_at TEXT
);

CREATE TABLE IF NOT EXISTS mart_match_performance (
    job_id INTEGER PRIMARY KEY REFERENCES pipeline_jobs(job_id) ON DELETE CASCADE,
    source_key TEXT NOT NULL UNIQUE,
    player TEXT NOT NULL,
    map_name TEXT NOT NULL,
    event_count INTEGER NOT NULL CHECK(event_count > 0),
    round_count INTEGER NOT NULL CHECK(round_count > 0),
    kills INTEGER NOT NULL CHECK(kills >= 0),
    headshots INTEGER NOT NULL CHECK(headshots BETWEEN 0 AND kills),
    artifact_sha256 TEXT NOT NULL,
    published_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobs_state
  ON pipeline_jobs(lifecycle_state, execution_state);
CREATE INDEX IF NOT EXISTS idx_stage_runs_status
  ON stage_runs(status, started_at);
CREATE INDEX IF NOT EXISTS idx_outbox_pending
  ON outbox_events(status, created_at);
"""

MIGRATION_2 = """
CREATE TABLE artifacts_v2 (
    artifact_id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL,
    stage TEXT NOT NULL CHECK(stage IN ('ingest','transform','validate','publish')),
    attempt INTEGER NOT NULL,
    uri TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(job_id, stage, attempt),
    FOREIGN KEY(job_id) REFERENCES pipeline_jobs(job_id) ON DELETE CASCADE,
    FOREIGN KEY(job_id, stage, attempt)
      REFERENCES stage_runs(job_id, stage, attempt) ON DELETE CASCADE
);

CREATE TEMP TABLE artifact_migration_map AS
WITH ranked_artifacts AS (
  SELECT
    a.*,
    ROW_NUMBER() OVER (
      PARTITION BY a.job_id,a.stage,a.sha256 ORDER BY a.artifact_id
    ) AS hash_ordinal
  FROM artifacts AS a
),
ranked_stage_runs AS (
  SELECT
    sr.job_id,
    sr.stage,
    sr.attempt,
    sr.output_sha256,
    ROW_NUMBER() OVER (
      PARTITION BY sr.job_id,sr.stage,sr.output_sha256 ORDER BY sr.attempt
    ) AS hash_ordinal
  FROM stage_runs AS sr
  WHERE sr.output_sha256 IS NOT NULL
)
SELECT
  a.artifact_id,
  a.job_id,
  a.stage,
  sr.attempt,
  a.uri,
  a.sha256,
  a.row_count,
  a.created_at
FROM ranked_artifacts AS a
LEFT JOIN ranked_stage_runs AS sr
  ON sr.job_id=a.job_id
 AND sr.stage=a.stage
 AND sr.output_sha256=a.sha256
 AND sr.hash_ordinal=a.hash_ordinal;

CREATE TEMP TABLE artifact_migration_guard (
  valid INTEGER NOT NULL CHECK(valid=1)
);
INSERT INTO artifact_migration_guard(valid)
SELECT CASE
  WHEN EXISTS(
    SELECT 1 FROM artifact_migration_map WHERE attempt IS NULL
  ) THEN 0
  ELSE 1
END;

INSERT INTO artifacts_v2(
  artifact_id,job_id,stage,attempt,uri,sha256,row_count,created_at
)
SELECT
  artifact_id,job_id,stage,attempt,uri,sha256,row_count,created_at
FROM artifact_migration_map;

DROP TABLE artifact_migration_guard;
DROP TABLE artifact_migration_map;

DROP TABLE artifacts;
ALTER TABLE artifacts_v2 RENAME TO artifacts;
CREATE INDEX idx_artifacts_job_stage
  ON artifacts(job_id, stage, attempt DESC);
"""

MIGRATION_3 = """
ALTER TABLE pipeline_jobs
  ADD COLUMN source_version INTEGER NOT NULL DEFAULT 1 CHECK(source_version > 0);

ALTER TABLE stage_runs
  ADD COLUMN source_version INTEGER NOT NULL DEFAULT 1 CHECK(source_version > 0);
ALTER TABLE stage_runs
  ADD COLUMN code_fingerprint TEXT NOT NULL DEFAULT 'legacy';
ALTER TABLE stage_runs
  ADD COLUMN config_fingerprint TEXT NOT NULL DEFAULT 'legacy';
ALTER TABLE stage_runs
  ADD COLUMN schema_fingerprint TEXT NOT NULL DEFAULT 'legacy';
ALTER TABLE stage_runs
  ADD COLUMN pipeline_fingerprint TEXT NOT NULL DEFAULT 'legacy';
ALTER TABLE stage_runs
  ADD COLUMN cache_key TEXT NOT NULL DEFAULT 'legacy';
ALTER TABLE stage_runs ADD COLUMN invalidated_at TEXT;
ALTER TABLE stage_runs ADD COLUMN invalidation_reason TEXT;

ALTER TABLE outbox_events ADD COLUMN invalidated_at TEXT;
ALTER TABLE outbox_events ADD COLUMN invalidation_reason TEXT;

ALTER TABLE mart_match_performance
  ADD COLUMN source_version INTEGER NOT NULL DEFAULT 1 CHECK(source_version > 0);
ALTER TABLE mart_match_performance
  ADD COLUMN match_id TEXT NOT NULL DEFAULT 'legacy-unknown';
ALTER TABLE mart_match_performance
  ADD COLUMN player_id TEXT NOT NULL DEFAULT 'legacy-unknown';
ALTER TABLE mart_match_performance
  ADD COLUMN played_at TEXT NOT NULL DEFAULT '1970-01-01T00:00:00+00:00';

CREATE TABLE source_revisions (
    source_key TEXT NOT NULL,
    source_version INTEGER NOT NULL CHECK(source_version > 0),
    job_id INTEGER NOT NULL REFERENCES pipeline_jobs(job_id) ON DELETE CASCADE,
    payload_json TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    registered_at TEXT NOT NULL,
    superseded_at TEXT,
    PRIMARY KEY(source_key, source_version),
    UNIQUE(job_id, source_version)
);

INSERT INTO source_revisions(
  source_key,source_version,job_id,payload_json,payload_sha256,registered_at
)
SELECT source_key,1,job_id,payload_json,payload_sha256,created_at
FROM pipeline_jobs;

UPDATE pipeline_jobs
SET current_stage=NULL
WHERE lifecycle_state='failed';

CREATE INDEX idx_source_revisions_job
  ON source_revisions(job_id, source_version DESC);
CREATE INDEX idx_stage_runs_current
  ON stage_runs(job_id, stage, invalidated_at, attempt DESC);
CREATE INDEX idx_outbox_deliverable
  ON outbox_events(status, invalidated_at, created_at);
"""

MIGRATION_4 = """
CREATE UNIQUE INDEX uq_mart_player_match_grain
  ON mart_match_performance(match_id, player_id)
  WHERE NOT (
    match_id='legacy-unknown' AND player_id='legacy-unknown'
  );
"""

MIGRATION_5 = """
ALTER TABLE pipeline_jobs
  ADD COLUMN run_cause TEXT NOT NULL DEFAULT 'legacy'
    CHECK(run_cause IN ('initial','reprocess','source_revision','legacy'));
ALTER TABLE pipeline_jobs
  ADD COLUMN run_from_stage TEXT
    CHECK(run_from_stage IS NULL OR run_from_stage IN (
      'ingest','transform','validate','publish'
    ));
ALTER TABLE pipeline_jobs
  ADD COLUMN retry_stage TEXT
    CHECK(retry_stage IS NULL OR retry_stage IN (
      'ingest','transform','validate','publish'
    ));

ALTER TABLE stage_runs
  ADD COLUMN attempt_cause TEXT NOT NULL DEFAULT 'legacy'
    CHECK(attempt_cause IN (
      'initial','retry','reprocess','source_revision','reclaim','legacy'
    ));

-- Recover only causes that are provable from v4 audit evidence. First attempts
-- and immediate abandoned-lease replacements are identifiable. Every other
-- repeated historical attempt stays `legacy`: before v5, a queued retry,
-- source revision, or reprocess could be superseded before the next claim.
UPDATE stage_runs AS current
SET attempt_cause = CASE
  WHEN current.attempt = 1 THEN 'initial'
  WHEN EXISTS (
    SELECT 1 FROM stage_runs AS previous
    WHERE previous.job_id=current.job_id
      AND previous.stage=current.stage
      AND previous.attempt=current.attempt-1
      AND previous.source_version=current.source_version
      AND previous.status='abandoned'
  ) THEN 'reclaim'
  ELSE 'legacy'
END;
"""

MIGRATION_6 = """
ALTER TABLE pipeline_jobs
  ADD COLUMN failure_kind TEXT
    CHECK(failure_kind IS NULL OR failure_kind IN (
      'data_quality','execution','legacy'
    ));
ALTER TABLE stage_runs
  ADD COLUMN failure_kind TEXT
    CHECK(failure_kind IS NULL OR failure_kind IN (
      'data_quality','execution','legacy'
    ));

-- A false DQ receipt proves a historical data-quality block. Other v5
-- failures did not persist a typed cause, so migration keeps them explicit as
-- `legacy` rather than inferring from the stage name or free-text error.
UPDATE stage_runs
SET failure_kind = CASE
  WHEN stage='validate'
    AND receipt_json IS NOT NULL
    AND CASE WHEN json_valid(receipt_json)
      THEN json_extract(receipt_json, '$.passed')
    END = 0
  THEN 'data_quality'
  ELSE 'legacy'
END
WHERE status='failed';

UPDATE pipeline_jobs AS job
SET failure_kind = COALESCE((
  SELECT run.failure_kind
  FROM stage_runs AS run
  WHERE run.job_id=job.job_id
    AND run.stage=job.failed_stage
    AND run.status='failed'
    AND run.invalidated_at IS NULL
  ORDER BY run.attempt DESC
  LIMIT 1
), 'legacy')
WHERE job.lifecycle_state='failed';
"""

MIGRATIONS = {
    1: MIGRATION_1,
    2: MIGRATION_2,
    3: MIGRATION_3,
    4: MIGRATION_4,
    5: MIGRATION_5,
    6: MIGRATION_6,
}


class ConcurrencyConflict(RuntimeError):
    """The job changed after a worker claimed it."""


class ServingGrainConflict(RuntimeError):
    """Another logical source already owns the player-match serving grain."""


@dataclass(frozen=True)
class StageClaim:
    job_id: int
    stage: str
    attempt: int
    attempt_cause: str
    owner: str
    version: int
    input_sha256: str
    source_version: int
    source_key: str
    payload_json: str
    payload_sha256: str
    code_fingerprint: str
    config_fingerprint: str
    schema_fingerprint: str
    pipeline_fingerprint: str
    cache_key: str


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def schema_fingerprint() -> str:
    """Fingerprint the executable SQLite contract, including every migration."""

    return sha256_text(
        canonical_json(
            {
                "schema_version": SCHEMA_VERSION,
                "migrations": [MIGRATIONS[version] for version in sorted(MIGRATIONS)],
            }
        )
    )


def _invalidate_attempts(
    conn: sqlite3.Connection,
    job_id: int,
    stages: tuple[str, ...],
    stamp: str,
    reason: str,
) -> None:
    placeholders = ",".join("?" for _ in stages)
    conn.execute(
        f"""
        UPDATE stage_runs
        SET invalidated_at=?,invalidation_reason=?
        WHERE job_id=? AND invalidated_at IS NULL
          AND stage IN ({placeholders})
        """,
        (stamp, reason[:500], int(job_id), *stages),
    )


def _invalidate_delivery(
    conn: sqlite3.Connection,
    job_id: int,
    stamp: str,
    reason: str,
) -> None:
    conn.execute(
        """
        UPDATE outbox_events
        SET invalidated_at=?,invalidation_reason=?
        WHERE job_id=? AND invalidated_at IS NULL
        """,
        (stamp, reason[:500], int(job_id)),
    )


def connect(path: str | Path) -> sqlite3.Connection:
    db_path = Path(path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=10)
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=10000")
        conn.execute("PRAGMA foreign_keys=ON")
        _enable_wal(conn)
        conn.execute("PRAGMA synchronous=NORMAL")
        migrate(conn)
        return conn
    except BaseException:
        conn.close()
        raise


def _enable_wal(conn: sqlite3.Connection) -> None:
    """Enable WAL despite SQLite's non-waiting journal-mode race on first open."""

    deadline = time.monotonic() + 10.0
    while True:
        try:
            mode = str(conn.execute("PRAGMA journal_mode=WAL").fetchone()[0])
            if mode.lower() != "wal":
                raise RuntimeError(f"SQLite refused WAL mode: {mode}")
            return
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                raise
            time.sleep(0.01)


def _execute_migration_script(conn: sqlite3.Connection, script: str) -> None:
    """Execute a semicolon-delimited migration without implicit commits."""

    pending = ""
    for line in script.splitlines(keepends=True):
        pending += line
        if not sqlite3.complete_statement(pending):
            continue
        statement = pending.strip()
        if statement:
            conn.execute(statement)
        pending = ""
    if pending.strip():
        raise RuntimeError("migration contains an incomplete SQL statement")


def migrate(conn: sqlite3.Connection) -> None:
    observed_version = int(conn.execute("PRAGMA user_version").fetchone()[0])
    if observed_version == SCHEMA_VERSION:
        return
    if observed_version > SCHEMA_VERSION:
        raise RuntimeError(
            f"database schema {observed_version} is newer than supported "
            f"{SCHEMA_VERSION}"
        )

    conn.execute("BEGIN IMMEDIATE")
    try:
        # Another process may have completed bootstrap while this connection
        # waited for the write lock. Re-read the version inside the transaction
        # that owns every remaining migration.
        version = int(conn.execute("PRAGMA user_version").fetchone()[0])
        if version > SCHEMA_VERSION:
            raise RuntimeError(
                f"database schema {version} is newer than supported {SCHEMA_VERSION}"
            )
        while version < SCHEMA_VERSION:
            target = version + 1
            script = MIGRATIONS.get(target)
            if script is None:
                raise RuntimeError(f"missing database migration {target}")
            _execute_migration_script(conn, script)
            conn.execute(f"PRAGMA user_version={target}")
            version = target
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def register_job(conn: sqlite3.Connection, source_key: str, payload: dict) -> tuple[int, bool]:
    """Register an idempotent logical source revision.

    ``source_key`` identifies the logical source and therefore keeps one stable
    ``job_id``.  ``source_version`` identifies immutable source data.  Replaying
    the same key/version/hash is a no-op; a higher version preserves the old
    payload and attempts, invalidates their serving checkpoints and restarts the
    logical job at ingest.
    """

    if not isinstance(source_key, str) or not source_key.strip():
        raise ValueError("source_key is required")
    if len(source_key) > MAX_SOURCE_KEY_LENGTH:
        raise ValueError(
            f"source_key must be at most {MAX_SOURCE_KEY_LENGTH} characters"
        )
    if not isinstance(payload, dict):
        raise ValueError("payload must be an object")
    if payload.get("source_key") != source_key:
        raise ValueError("payload source_key must match the registered source_key")
    source_version = payload.get("source_version")
    if (
        type(source_version) is not int
        or not 0 < source_version <= MAX_SQLITE_INTEGER
    ):
        raise ValueError(
            "source_version must be a positive signed 64-bit integer"
        )
    normalized = canonical_json(payload)
    payload_bytes = len(normalized.encode("utf-8"))
    if payload_bytes > MAX_CANONICAL_PAYLOAD_BYTES:
        raise ValueError(
            "canonical payload exceeds the "
            f"{MAX_CANONICAL_PAYLOAD_BYTES}-byte safety limit"
        )
    payload_sha = sha256_text(normalized)
    stamp = utc_now()
    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            """
            SELECT job_id,payload_sha256,source_version,execution_state
            FROM pipeline_jobs WHERE source_key=?
            """,
            (source_key,),
        ).fetchone()
        if existing is not None:
            revision = conn.execute(
                """
                SELECT payload_sha256 FROM source_revisions
                WHERE source_key=? AND source_version=?
                """,
                (source_key, source_version),
            ).fetchone()
            if revision is not None:
                if revision["payload_sha256"] != payload_sha:
                    raise ValueError(
                        f"source_key {source_key!r} version {source_version} "
                        "already exists with different payload"
                    )
                conn.commit()
                return int(existing["job_id"]), False
            current_version = int(existing["source_version"])
            if source_version <= current_version:
                raise ValueError(
                    f"source_version must be greater than current version "
                    f"{current_version} for source_key {source_key!r}"
                )
            if existing["execution_state"] == "running":
                raise ValueError(
                    f"cannot register a new revision while source_key "
                    f"{source_key!r} is running"
                )
            job_id = int(existing["job_id"])
            reason = f"superseded by source revision {source_version}"
            conn.execute(
                """
                UPDATE source_revisions SET superseded_at=?
                WHERE job_id=? AND superseded_at IS NULL
                """,
                (stamp, job_id),
            )
            conn.execute(
                """
                INSERT INTO source_revisions(
                  source_key,source_version,job_id,payload_json,payload_sha256,
                  registered_at
                ) VALUES(?,?,?,?,?,?)
                """,
                (source_key, source_version, job_id, normalized, payload_sha, stamp),
            )
            _invalidate_attempts(conn, job_id, STAGES, stamp, reason)
            _invalidate_delivery(conn, job_id, stamp, reason)
            conn.execute(
                "DELETE FROM mart_match_performance WHERE job_id=?", (job_id,)
            )
            updated = conn.execute(
                """
                UPDATE pipeline_jobs
                SET payload_json=?,payload_sha256=?,source_version=?,
                    lifecycle_state='registered',execution_state='idle',
                    current_stage=NULL,failed_stage=NULL,failure_kind=NULL,
                    last_error=NULL,
                    lease_owner=NULL,lease_until=NULL,published_at=NULL,
                    run_cause='source_revision',run_from_stage='ingest',
                    retry_stage=NULL,
                    version=version+1,updated_at=?
                WHERE job_id=? AND source_version=?
                """,
                (
                    normalized,
                    payload_sha,
                    source_version,
                    stamp,
                    job_id,
                    current_version,
                ),
            )
            if updated.rowcount != 1:
                raise ConcurrencyConflict(
                    f"source_key {source_key!r} changed while registering revision"
                )
            conn.commit()
            return job_id, True
        cursor = conn.execute(
            """
            INSERT INTO pipeline_jobs(
              source_key,payload_json,payload_sha256,source_version,
              run_cause,run_from_stage,created_at,updated_at
            ) VALUES(?,?,?,?,'initial','ingest',?,?)
            """,
            (source_key, normalized, payload_sha, source_version, stamp, stamp),
        )
        job_id = int(cursor.lastrowid)
        conn.execute(
            """
            INSERT INTO source_revisions(
              source_key,source_version,job_id,payload_json,payload_sha256,
              registered_at
            ) VALUES(?,?,?,?,?,?)
            """,
            (source_key, source_version, job_id, normalized, payload_sha, stamp),
        )
        conn.commit()
        return job_id, True
    except BaseException:
        conn.rollback()
        raise


def list_source_revisions(conn: sqlite3.Connection, job_id: int) -> list[dict]:
    return [
        dict(row)
        for row in conn.execute(
            """
            SELECT * FROM source_revisions
            WHERE job_id=? ORDER BY source_version
            """,
            (int(job_id),),
        ).fetchall()
    ]


def get_job(conn: sqlite3.Connection, job_id: int) -> dict:
    row = conn.execute(
        "SELECT * FROM pipeline_jobs WHERE job_id=?", (int(job_id),)
    ).fetchone()
    if row is None:
        raise KeyError(f"unknown job_id={job_id}")
    return dict(row)


def list_jobs(conn: sqlite3.Connection) -> list[dict]:
    return [dict(row) for row in conn.execute(
        "SELECT * FROM pipeline_jobs ORDER BY job_id"
    ).fetchall()]


def list_job_statuses(conn: sqlite3.Connection) -> list[dict]:
    """Return operational status without echoing canonical source payloads."""

    return [dict(row) for row in conn.execute(
        """
        SELECT
          job_id,source_key,source_version,payload_sha256,lifecycle_state,
          execution_state,current_stage,failed_stage,failure_kind,last_error,
          lease_owner,lease_until,version,created_at,updated_at,published_at,
          run_cause,run_from_stage,retry_stage
        FROM pipeline_jobs
        ORDER BY job_id
        """
    ).fetchall()]


def _lease_deadline(seconds: float) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat(
        timespec="milliseconds"
    )


def _validated_fingerprints(fingerprints: dict[str, str] | None) -> dict[str, str]:
    if not isinstance(fingerprints, dict):
        raise ValueError("fingerprints are required for every new stage attempt")
    missing = [field for field in FINGERPRINT_FIELDS if field not in fingerprints]
    extra = sorted(set(fingerprints) - set(FINGERPRINT_FIELDS))
    if missing or extra:
        details = []
        if missing:
            details.append(f"missing: {', '.join(missing)}")
        if extra:
            details.append(f"unknown: {', '.join(extra)}")
        raise ValueError("invalid fingerprint fields (" + "; ".join(details) + ")")
    validated: dict[str, str] = {}
    hexadecimal = frozenset("0123456789abcdef")
    for field in FINGERPRINT_FIELDS:
        value = fingerprints[field]
        if not isinstance(value, str) or len(value) != 64 or not set(value) <= hexadecimal:
            raise ValueError(f"{field} fingerprint must be a lowercase 64-hex SHA-256")
        validated[field] = value
    return validated


def claim_stage(
    conn: sqlite3.Connection,
    job_id: int,
    stage: str,
    owner: str,
    input_sha256: str,
    *,
    expected_job_version: int,
    expected_source_version: int,
    lease_seconds: float = 60,
    fingerprints: dict[str, str] | None = None,
) -> StageClaim | None:
    if stage not in STAGE_TRANSITIONS:
        raise ValueError(f"unknown stage: {stage}")
    expected_state, _ = STAGE_TRANSITIONS[stage]
    supplied = _validated_fingerprints(fingerprints)
    code_fingerprint = supplied["code"]
    config_fingerprint = supplied["config"]
    schema_fingerprint_value = supplied["schema"]
    pipeline_fingerprint = supplied["pipeline"]
    cache_key = sha256_text(
        canonical_json(
            {
                "stage": stage,
                "input_sha256": input_sha256,
                "pipeline_fingerprint": pipeline_fingerprint,
            }
        )
    )
    stamp = utc_now()
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT * FROM pipeline_jobs WHERE job_id=?", (int(job_id),)
        ).fetchone()
        if row is None:
            raise KeyError(f"unknown job_id={job_id}")
        if (
            int(row["version"]) != int(expected_job_version)
            or int(row["source_version"]) != int(expected_source_version)
        ):
            conn.commit()
            return None
        if row["lifecycle_state"] != expected_state:
            conn.commit()
            return None
        if stage == "ingest":
            current_input_sha256 = str(row["payload_sha256"])
        else:
            parent_stage = {
                "transform": "ingest",
                "validate": "transform",
                "publish": "validate",
            }[stage]
            current_input_sha256 = str(
                _latest_artifact(
                    conn,
                    int(job_id),
                    parent_stage,
                    succeeded_only=True,
                )["sha256"]
            )
        if input_sha256 != current_input_sha256:
            conn.commit()
            return None
        reclaimed_expired_lease = False
        if row["execution_state"] == "running":
            lease_until = str(row["lease_until"] or "")
            if lease_until > stamp:
                conn.commit()
                return None
            conn.execute(
                """
                UPDATE stage_runs SET status='abandoned',finished_at=?,
                  error='worker lease expired'
                WHERE job_id=? AND stage=? AND status='running'
                """,
                (stamp, int(job_id), row["current_stage"]),
            )
            reclaimed_expired_lease = True
        attempt = int(conn.execute(
            "SELECT COALESCE(MAX(attempt),0)+1 FROM stage_runs WHERE job_id=? AND stage=?",
            (int(job_id), stage),
        ).fetchone()[0])
        if reclaimed_expired_lease:
            attempt_cause = "reclaim"
        elif row["retry_stage"] == stage:
            attempt_cause = "retry"
        elif attempt == 1:
            attempt_cause = "initial"
        elif row["run_cause"] in {"reprocess", "source_revision"}:
            attempt_cause = str(row["run_cause"])
        else:
            attempt_cause = "legacy"
        new_version = int(row["version"]) + 1
        updated = conn.execute(
            """
            UPDATE pipeline_jobs
            SET execution_state='running',current_stage=?,lease_owner=?,
                lease_until=?,version=?,updated_at=?
            WHERE job_id=? AND lifecycle_state=? AND version=?
            """,
            (
                stage,
                owner,
                _lease_deadline(lease_seconds),
                new_version,
                stamp,
                int(job_id),
                expected_state,
                int(row["version"]),
            ),
        )
        if updated.rowcount != 1:
            raise ConcurrencyConflict(f"job {job_id} changed while claiming {stage}")
        conn.execute(
            """
            INSERT INTO stage_runs(
              job_id,stage,attempt,attempt_cause,status,input_sha256,started_at,
              source_version,code_fingerprint,config_fingerprint,
              schema_fingerprint,pipeline_fingerprint,cache_key
            ) VALUES(?,?,?,?,'running',?,?,?,?,?,?,?,?)
            """,
            (
                int(job_id),
                stage,
                attempt,
                attempt_cause,
                input_sha256,
                stamp,
                int(row["source_version"]),
                code_fingerprint,
                config_fingerprint,
                schema_fingerprint_value,
                pipeline_fingerprint,
                cache_key,
            ),
        )
        conn.commit()
        return StageClaim(
            job_id=int(job_id),
            stage=stage,
            attempt=attempt,
            attempt_cause=attempt_cause,
            owner=owner,
            version=new_version,
            input_sha256=input_sha256,
            source_version=int(row["source_version"]),
            source_key=str(row["source_key"]),
            payload_json=str(row["payload_json"]),
            payload_sha256=str(row["payload_sha256"]),
            code_fingerprint=code_fingerprint,
            config_fingerprint=config_fingerprint,
            schema_fingerprint=schema_fingerprint_value,
            pipeline_fingerprint=pipeline_fingerprint,
            cache_key=cache_key,
        )
    except BaseException:
        conn.rollback()
        raise


def renew_lease(
    conn: sqlite3.Connection,
    claim: StageClaim,
    *,
    lease_seconds: float = 60,
) -> bool:
    """Extend an owned lease without changing the optimistic-lock version."""
    if lease_seconds <= 0:
        raise ValueError("lease_seconds must be positive when renewing a lease")
    stamp = utc_now()
    conn.execute("BEGIN IMMEDIATE")
    try:
        updated = conn.execute(
            """
            UPDATE pipeline_jobs
            SET lease_until=?,updated_at=?
            WHERE job_id=? AND version=? AND execution_state='running'
              AND current_stage=? AND lease_owner=?
            """,
            (
                _lease_deadline(lease_seconds),
                stamp,
                claim.job_id,
                claim.version,
                claim.stage,
                claim.owner,
            ),
        )
        conn.commit()
        return updated.rowcount == 1
    except BaseException:
        conn.rollback()
        raise


def _assert_player_match_grain(
    conn: sqlite3.Connection, job_id: int, mart_row: dict
) -> None:
    match_id = mart_row.get("match_id")
    player_id = mart_row.get("player_id")
    if not isinstance(match_id, str) or not match_id.strip():
        raise ServingGrainConflict("match_id is missing from the serving row")
    if not isinstance(player_id, str) or not player_id.strip():
        raise ServingGrainConflict("player_id is missing from the serving row")
    match_id = match_id.strip()
    player_id = player_id.strip()
    if "legacy-unknown" in {match_id, player_id}:
        raise ServingGrainConflict(
            "legacy-unknown is reserved for rows upgraded from older schemas"
        )
    existing = conn.execute(
        """
        SELECT job_id,source_key
        FROM mart_match_performance
        WHERE match_id=? AND player_id=? AND job_id<>?
        """,
        (match_id, player_id, int(job_id)),
    ).fetchone()
    if existing is not None:
        raise ServingGrainConflict(
            f"player-match grain match_id={match_id!r}, player_id={player_id!r} "
            f"is already published by job {existing['job_id']} "
            f"({existing['source_key']!r})"
        )


def complete_stage(
    conn: sqlite3.Connection,
    claim: StageClaim,
    *,
    artifact_uri: str,
    output_sha256: str,
    row_count: int,
    receipt: dict,
    outbox_payload: dict | None = None,
    mart_row: dict | None = None,
) -> None:
    _, next_state = STAGE_TRANSITIONS[claim.stage]
    stamp = utc_now()
    conn.execute("BEGIN IMMEDIATE")
    try:
        if mart_row is not None:
            _assert_player_match_grain(conn, claim.job_id, mart_row)
        updated = conn.execute(
            """
            UPDATE pipeline_jobs
            SET lifecycle_state=?,execution_state='idle',current_stage=NULL,
                lease_owner=NULL,lease_until=NULL,version=version+1,updated_at=?,
                published_at=CASE WHEN ?='published' THEN ? ELSE published_at END,
                failed_stage=NULL,failure_kind=NULL,last_error=NULL,
                retry_stage=CASE WHEN retry_stage=? THEN NULL ELSE retry_stage END
            WHERE job_id=? AND version=? AND execution_state='running'
              AND current_stage=? AND lease_owner=?
            """,
            (
                next_state,
                stamp,
                next_state,
                stamp,
                claim.stage,
                claim.job_id,
                claim.version,
                claim.stage,
                claim.owner,
            ),
        )
        if updated.rowcount != 1:
            raise ConcurrencyConflict(
                f"job {claim.job_id} lost ownership during {claim.stage}"
            )
        stage_run = conn.execute(
            """
            UPDATE stage_runs
            SET status='succeeded',output_sha256=?,row_count=?,receipt_json=?,
                finished_at=?
            WHERE job_id=? AND stage=? AND attempt=? AND status='running'
            """,
            (
                output_sha256,
                int(row_count),
                canonical_json(receipt),
                stamp,
                claim.job_id,
                claim.stage,
                claim.attempt,
            ),
        )
        if stage_run.rowcount != 1:
            raise ConcurrencyConflict(
                f"stage attempt disappeared: job={claim.job_id}, "
                f"stage={claim.stage}, attempt={claim.attempt}"
            )
        conn.execute(
            """
            INSERT INTO artifacts(
              job_id,stage,attempt,uri,sha256,row_count,created_at
            ) VALUES(?,?,?,?,?,?,?)
            """,
            (
                claim.job_id,
                claim.stage,
                claim.attempt,
                artifact_uri,
                output_sha256,
                int(row_count),
                stamp,
            ),
        )
        if mart_row is not None:
            conn.execute(
                """
                INSERT INTO mart_match_performance(
                  job_id,source_key,source_version,match_id,player_id,player,
                  map_name,played_at,event_count,round_count,kills,headshots,
                  artifact_sha256,published_at
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(job_id) DO UPDATE SET
                  source_key=excluded.source_key,
                  source_version=excluded.source_version,
                  match_id=excluded.match_id,
                  player_id=excluded.player_id,
                  player=excluded.player,
                  map_name=excluded.map_name,
                  played_at=excluded.played_at,
                  event_count=excluded.event_count,
                  round_count=excluded.round_count,
                  kills=excluded.kills,
                  headshots=excluded.headshots,
                  artifact_sha256=excluded.artifact_sha256,
                  published_at=excluded.published_at
                """,
                (
                    claim.job_id,
                    mart_row["source_key"],
                    int(mart_row["source_version"]),
                    mart_row["match_id"],
                    mart_row["player_id"],
                    mart_row["player"],
                    mart_row["map"],
                    mart_row["played_at"],
                    int(mart_row["event_count"]),
                    int(mart_row["round_count"]),
                    int(mart_row["kills"]),
                    int(mart_row["headshots"]),
                    output_sha256,
                    stamp,
                ),
            )
        if outbox_payload is not None:
            payload_json = canonical_json(outbox_payload)
            event_id = sha256_text(
                f"{claim.job_id}:dataset.published:{payload_json}"
            )
            conn.execute(
                """
                INSERT OR IGNORE INTO outbox_events(
                  event_id,job_id,event_type,payload_json,created_at
                ) VALUES(?,?,'dataset.published',?,?)
                """,
                (event_id, claim.job_id, payload_json, stamp),
            )
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def fail_stage(
    conn: sqlite3.Connection,
    claim: StageClaim,
    error: str,
    *,
    artifact_uri: str | None = None,
    output_sha256: str | None = None,
    row_count: int | None = None,
    receipt: dict | None = None,
    failure_kind: str = "execution",
) -> None:
    if failure_kind not in FAILURE_KINDS:
        raise ValueError(f"unknown failure kind: {failure_kind}")
    artifact_fields = (artifact_uri, output_sha256, row_count, receipt)
    if any(value is not None for value in artifact_fields) and not all(
        value is not None for value in artifact_fields
    ):
        raise ValueError("failure artifact fields must be supplied together")
    stamp = utc_now()
    conn.execute("BEGIN IMMEDIATE")
    try:
        updated = conn.execute(
            """
            UPDATE pipeline_jobs
            SET lifecycle_state='failed',execution_state='failed',failed_stage=?,
                failure_kind=?,current_stage=NULL,last_error=?,
                lease_owner=NULL,lease_until=NULL,
                version=version+1,updated_at=?
            WHERE job_id=? AND version=? AND execution_state='running'
              AND current_stage=? AND lease_owner=?
            """,
            (
                claim.stage,
                failure_kind,
                error[:1000],
                stamp,
                claim.job_id,
                claim.version,
                claim.stage,
                claim.owner,
            ),
        )
        if updated.rowcount != 1:
            raise ConcurrencyConflict(
                f"job {claim.job_id} lost ownership during failure handling"
            )
        stage_run = conn.execute(
            """
            UPDATE stage_runs
            SET status='failed',output_sha256=?,row_count=?,receipt_json=?,
                failure_kind=?,error=?,finished_at=?
            WHERE job_id=? AND stage=? AND attempt=? AND status='running'
            """,
            (
                output_sha256,
                row_count,
                canonical_json(receipt) if receipt is not None else None,
                failure_kind,
                error[:1000],
                stamp,
                claim.job_id,
                claim.stage,
                claim.attempt,
            ),
        )
        if stage_run.rowcount != 1:
            raise ConcurrencyConflict(
                f"stage attempt disappeared: job={claim.job_id}, "
                f"stage={claim.stage}, attempt={claim.attempt}"
            )
        if artifact_uri is not None:
            conn.execute(
                """
                INSERT INTO artifacts(
                  job_id,stage,attempt,uri,sha256,row_count,created_at
                ) VALUES(?,?,?,?,?,?,?)
                """,
                (
                    claim.job_id,
                    claim.stage,
                    claim.attempt,
                    artifact_uri,
                    output_sha256,
                    int(row_count),
                    stamp,
                ),
            )
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def _rewind_job(
    conn: sqlite3.Connection,
    job_id: int,
    from_stage: str,
    *,
    require_failed: bool,
    reason: str,
    run_cause: str | None,
    retry_stage: str | None,
) -> str:
    if from_stage not in STAGE_TRANSITIONS:
        raise ValueError(f"unknown stage: {from_stage}")
    if run_cause is not None and run_cause not in RUN_CAUSES:
        raise ValueError(f"unknown run cause: {run_cause}")
    if retry_stage is not None and retry_stage not in STAGE_TRANSITIONS:
        raise ValueError(f"unknown retry stage: {retry_stage}")
    row = conn.execute(
        "SELECT * FROM pipeline_jobs WHERE job_id=?", (int(job_id),)
    ).fetchone()
    if row is None:
        raise KeyError(f"unknown job_id={job_id}")
    if row["execution_state"] == "running":
        raise ValueError(f"job {job_id} is running and cannot be rewound")
    if require_failed and (
        row["lifecycle_state"] != "failed" or row["failed_stage"] != from_stage
    ):
        raise ValueError(f"job {job_id} is not retryable")

    stage_index = STAGES.index(from_stage)
    invalidated_stages = STAGES[stage_index:]
    if stage_index:
        parent_stage = STAGES[stage_index - 1]
        parent = conn.execute(
            """
            SELECT 1
            FROM artifacts AS a
            JOIN stage_runs AS sr
              ON sr.job_id=a.job_id AND sr.stage=a.stage AND sr.attempt=a.attempt
            WHERE a.job_id=? AND a.stage=? AND sr.status='succeeded'
              AND sr.invalidated_at IS NULL
            LIMIT 1
            """,
            (int(job_id), parent_stage),
        ).fetchone()
        if parent is None:
            raise ValueError(
                f"cannot reprocess from {from_stage}: "
                f"no active successful {parent_stage} checkpoint"
            )

    stamp = utc_now()
    _invalidate_attempts(
        conn, int(job_id), invalidated_stages, stamp, reason
    )
    _invalidate_delivery(conn, int(job_id), stamp, reason)
    conn.execute("DELETE FROM mart_match_performance WHERE job_id=?", (int(job_id),))
    resume_state, _ = STAGE_TRANSITIONS[from_stage]
    updated = conn.execute(
        """
        UPDATE pipeline_jobs
        SET lifecycle_state=?,execution_state='idle',current_stage=NULL,
            failed_stage=NULL,failure_kind=NULL,last_error=NULL,
            lease_owner=NULL,lease_until=NULL,
            published_at=NULL,run_cause=COALESCE(?,run_cause),
            run_from_stage=COALESCE(?,run_from_stage),retry_stage=?,
            version=version+1,updated_at=?
        WHERE job_id=? AND version=?
        """,
        (
            resume_state,
            run_cause,
            from_stage if run_cause is not None else None,
            retry_stage,
            stamp,
            int(job_id),
            int(row["version"]),
        ),
    )
    if updated.rowcount != 1:
        raise ConcurrencyConflict(f"job {job_id} changed while being rewound")
    return resume_state


def retry_failed_job(conn: sqlite3.Connection, job_id: int) -> str:
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT lifecycle_state,failed_stage FROM pipeline_jobs WHERE job_id=?",
            (int(job_id),),
        ).fetchone()
        if row is None:
            raise KeyError(f"unknown job_id={job_id}")
        if row["lifecycle_state"] != "failed" or row["failed_stage"] not in STAGE_TRANSITIONS:
            raise ValueError(f"job {job_id} is not retryable")
        failed_stage = str(row["failed_stage"])
        resume_state = _rewind_job(
            conn,
            int(job_id),
            failed_stage,
            require_failed=True,
            reason=f"retry failed {failed_stage} stage",
            run_cause=None,
            retry_stage=failed_stage,
        )
        conn.commit()
        return resume_state
    except BaseException:
        conn.rollback()
        raise


def reprocess_job(conn: sqlite3.Connection, job_id: int, from_stage: str) -> str:
    """Rewind a non-running job while retaining invalidated audit history."""

    conn.execute("BEGIN IMMEDIATE")
    try:
        resume_state = _rewind_job(
            conn,
            int(job_id),
            from_stage,
            require_failed=False,
            reason=f"manual reprocess from {from_stage}",
            run_cause="reprocess",
            retry_stage=None,
        )
        conn.commit()
        return resume_state
    except BaseException:
        conn.rollback()
        raise


def _latest_artifact(
    conn: sqlite3.Connection,
    job_id: int,
    stage: str,
    *,
    succeeded_only: bool,
) -> dict:
    row = conn.execute(
        """
        SELECT a.*
        FROM artifacts AS a
        JOIN stage_runs AS sr
          ON sr.job_id=a.job_id AND sr.stage=a.stage AND sr.attempt=a.attempt
        WHERE a.job_id=? AND a.stage=? AND sr.invalidated_at IS NULL
          AND (?=0 OR sr.status='succeeded')
        ORDER BY a.attempt DESC,a.artifact_id DESC LIMIT 1
        """,
        (int(job_id), stage, int(succeeded_only)),
    ).fetchone()
    if row is None:
        kind = "successful artifact" if succeeded_only else "artifact"
        raise KeyError(f"{kind} not found: job={job_id}, stage={stage}")
    return dict(row)


def latest_artifact(conn: sqlite3.Connection, job_id: int, stage: str) -> dict:
    """Return the latest active artifact, including a persisted failure report."""

    return _latest_artifact(conn, job_id, stage, succeeded_only=False)


def latest_successful_artifact(
    conn: sqlite3.Connection, job_id: int, stage: str
) -> dict:
    """Return only an active artifact owned by a successful stage attempt."""

    return _latest_artifact(conn, job_id, stage, succeeded_only=True)


def list_stage_runs(conn: sqlite3.Connection, job_id: int) -> list[dict]:
    return [dict(row) for row in conn.execute(
        "SELECT * FROM stage_runs WHERE job_id=? ORDER BY rowid", (int(job_id),)
    ).fetchall()]


def pending_outbox(conn: sqlite3.Connection) -> list[dict]:
    return [dict(row) for row in conn.execute(
        """
        SELECT * FROM outbox_events
        WHERE status='pending' AND invalidated_at IS NULL
        ORDER BY created_at,event_id
        """
    ).fetchall()]


def mark_event_sent(conn: sqlite3.Connection, event_id: str) -> bool:
    cursor = conn.execute(
        """
        UPDATE outbox_events
        SET status='sent',attempts=attempts+1,sent_at=?
        WHERE event_id=? AND status='pending' AND invalidated_at IS NULL
        """,
        (utc_now(), event_id),
    )
    conn.commit()
    return cursor.rowcount == 1
