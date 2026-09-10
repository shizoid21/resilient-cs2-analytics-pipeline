from pathlib import Path
import sqlite3
from xml.etree import ElementTree

from content_pipeline import analytics, db
from content_pipeline.pipeline import PipelineRunner
from content_pipeline.showcase import _materialize_outputs


def payload(source_key: str, *, source_version: int = 1) -> dict:
    return {
        "source_key": source_key,
        "source_version": source_version,
        "match_id": source_key,
        "player_id": "player-a",
        "player": "player-a",
        "map": "de_mirage",
        "played_at": "2026-04-12T18:30:00+00:00",
        "match_round_count": 2,
        "events": [
            {
                "event_id": f"{source_key}-event-1",
                "round": 1,
                "type": "kill",
                "headshot": True,
            }
        ],
    }


def causes(conn, job_id: int) -> list[tuple[str, int, str]]:
    return [
        (str(row["stage"]), int(row["attempt"]), str(row["attempt_cause"]))
        for row in db.list_stage_runs(conn, job_id)
    ]


def health(conn, job_id: int) -> dict:
    return next(
        row
        for row in analytics.query_mart(conn, "pipeline_health")
        if int(row["job_id"]) == job_id
    )


def test_clean_source_revision_is_not_counted_as_retry(tmp_path: Path):
    conn = db.connect(tmp_path / "control.db")
    try:
        runner = PipelineRunner(conn, tmp_path / "work", owner="revision-test")
        job_id, _ = runner.register(payload("revision-match"))
        assert runner.run(job_id)["status"] == "published"

        revised = payload("revision-match", source_version=2)
        revised["events"].append(
            {
                "event_id": "revision-match-event-2",
                "round": 2,
                "type": "assist",
                "headshot": False,
            }
        )
        assert runner.register(revised) == (job_id, True)
        assert runner.run(job_id)["status"] == "published"

        revision_causes = [
            run["attempt_cause"]
            for run in db.list_stage_runs(conn, job_id)
            if int(run["source_version"]) == 2
        ]
        assert revision_causes == ["source_revision"] * 4
        rollup = health(conn, job_id)
        assert rollup["retry_attempts"] == 0
        assert rollup["source_revision_attempts"] == 4
        assert rollup["reprocess_attempts"] == 0
        assert rollup["reclaim_attempts"] == 0
    finally:
        conn.close()


def test_manual_reprocess_has_its_own_attempt_category(tmp_path: Path):
    conn = db.connect(tmp_path / "control.db")
    try:
        runner = PipelineRunner(conn, tmp_path / "work", owner="reprocess-test")
        job_id, _ = runner.register(payload("reprocess-match"))
        assert runner.run(job_id)["status"] == "published"
        assert runner.reprocess(job_id, "transform")["status"] == "published"

        assert causes(conn, job_id) == [
            ("ingest", 1, "initial"),
            ("transform", 1, "initial"),
            ("validate", 1, "initial"),
            ("publish", 1, "initial"),
            ("transform", 2, "reprocess"),
            ("validate", 2, "reprocess"),
            ("publish", 2, "reprocess"),
        ]
        rollup = health(conn, job_id)
        assert rollup["retry_attempts"] == 0
        assert rollup["reprocess_attempts"] == 3
        assert rollup["source_revision_attempts"] == 0
        assert rollup["reclaim_attempts"] == 0
    finally:
        conn.close()


def test_retry_marks_only_the_stage_that_actually_failed(tmp_path: Path):
    conn = db.connect(tmp_path / "control.db")
    try:
        runner = PipelineRunner(conn, tmp_path / "work", owner="retry-test")
        job_id, _ = runner.register(payload("retry-match"))
        transform = runner.handlers["transform"]
        failed_once = False

        def fail_once(job, claim):
            nonlocal failed_once
            if not failed_once:
                failed_once = True
                raise RuntimeError("transient transform failure")
            return transform(job, claim)

        runner.handlers["transform"] = fail_once
        assert runner.run(job_id)["failed_stage"] == "transform"
        assert runner.retry(job_id)["status"] == "published"

        assert causes(conn, job_id) == [
            ("ingest", 1, "initial"),
            ("transform", 1, "initial"),
            ("transform", 2, "retry"),
            ("validate", 1, "initial"),
            ("publish", 1, "initial"),
        ]
        rollup = health(conn, job_id)
        assert rollup["retry_attempts"] == 1
        assert rollup["successful_active_retry_attempts"] == 1
        assert rollup["recovered_via_retry"] == 1
        assert rollup["reprocess_attempts"] == 0
        assert rollup["source_revision_attempts"] == 0
        assert rollup["reclaim_attempts"] == 0

        fact = analytics.query_mart(conn, "fact_pipeline_stage_attempt")
        retry_rows = [row for row in fact if row["is_retry"] == 1]
        assert [(row["stage"], row["attempt"]) for row in retry_rows] == [
            ("transform", 2)
        ]
        category_fields = (
            "is_initial",
            "is_retry",
            "is_reprocess",
            "is_source_revision",
            "is_reclaim",
            "is_legacy",
        )
        assert all(sum(int(row[field]) for field in category_fields) == 1 for row in fact)
    finally:
        conn.close()


def test_expired_lease_reclaim_is_not_a_retry(tmp_path: Path):
    conn = db.connect(tmp_path / "control.db")
    try:
        runner = PipelineRunner(conn, tmp_path / "work", owner="reclaim-test")
        job_id, _ = runner.register(payload("reclaim-match"))
        job = db.get_job(conn, job_id)
        stale = db.claim_stage(
            conn,
            job_id,
            "ingest",
            "expired-worker",
            str(job["payload_sha256"]),
            expected_job_version=int(job["version"]),
            expected_source_version=int(job["source_version"]),
            lease_seconds=-1,
            fingerprints=runner.fingerprints,
        )
        assert stale is not None
        assert stale.attempt_cause == "initial"
        assert runner.run(job_id)["status"] == "published"

        assert causes(conn, job_id) == [
            ("ingest", 1, "initial"),
            ("ingest", 2, "reclaim"),
            ("transform", 1, "initial"),
            ("validate", 1, "initial"),
            ("publish", 1, "initial"),
        ]
        rollup = health(conn, job_id)
        assert rollup["retry_attempts"] == 0
        assert rollup["reclaim_attempts"] == 1
        assert rollup["abandoned_attempts"] == 1

        ingest = next(
            row
            for row in analytics.query_mart(conn, "stage_reliability")
            if row["stage"] == "ingest"
        )
        assert ingest["retry_attempts"] == 0
        assert ingest["reclaim_attempts"] == 1
        daily = analytics.query_mart(conn, "pipeline_daily_summary")[0]
        assert daily["retry_attempts"] == 0
        assert daily["reclaim_attempts"] == 1
    finally:
        conn.close()


def test_source_revision_after_failure_is_not_reported_as_retry_recovery(
    tmp_path: Path,
):
    conn = db.connect(tmp_path / "control.db")
    try:
        runner = PipelineRunner(conn, tmp_path / "work", owner="recovery-semantics")
        job_id, _ = runner.register(payload("corrected-after-failure"))
        transform = runner.handlers["transform"]

        def fail_transform(job, claim):
            raise RuntimeError("bad v1 transform")

        runner.handlers["transform"] = fail_transform
        assert runner.run(job_id)["failed_stage"] == "transform"

        runner.handlers["transform"] = transform
        revised = payload("corrected-after-failure", source_version=2)
        assert runner.register(revised) == (job_id, True)
        assert runner.run(job_id)["status"] == "published"

        rollup = health(conn, job_id)
        assert rollup["failed_attempts"] == 1
        assert rollup["retry_attempts"] == 0
        assert rollup["successful_active_retry_attempts"] == 0
        assert rollup["recovered_via_retry"] == 0
        assert rollup["source_revision_attempts"] == 2

        result = _materialize_outputs(
            conn,
            tmp_path / "summary",
            tmp_path / "synthetic-input.json",
            count=1,
            seed=0,
        )
        assert result.recovered_jobs == 0
        texts = [
            element.text or ""
            for element in ElementTree.parse(result.dashboard).getroot().iter()
            if element.tag.endswith("text")
        ]
        recovered_label = texts.index("RECOVERED")
        assert texts[recovered_label + 1] == "0"
    finally:
        conn.close()


def test_failed_retry_superseded_by_reprocess_is_not_reported_as_recovered(
    tmp_path: Path,
):
    conn = db.connect(tmp_path / "control.db")
    try:
        runner = PipelineRunner(conn, tmp_path / "work", owner="failed-retry")
        job_id, _ = runner.register(payload("failed-retry-then-reprocess"))
        transform = runner.handlers["transform"]

        def fail_transform(job, claim):
            raise RuntimeError("transform remains broken")

        runner.handlers["transform"] = fail_transform
        assert runner.run(job_id)["failed_stage"] == "transform"
        assert runner.retry(job_id)["failed_stage"] == "transform"

        runner.handlers["transform"] = transform
        assert runner.reprocess(job_id, "transform")["status"] == "published"

        rollup = health(conn, job_id)
        assert rollup["retry_attempts"] == 1
        assert rollup["successful_active_retry_attempts"] == 0
        assert rollup["recovered_via_retry"] == 0

        retry_attempt = next(
            row
            for row in db.list_stage_runs(conn, job_id)
            if row["attempt_cause"] == "retry"
        )
        assert retry_attempt["status"] == "failed"
        assert retry_attempt["invalidated_at"] is not None

        result = _materialize_outputs(
            conn,
            tmp_path / "summary",
            tmp_path / "synthetic-input.json",
            count=1,
            seed=0,
        )
        assert result.recovered_jobs == 0
        texts = [
            element.text or ""
            for element in ElementTree.parse(result.dashboard).getroot().iter()
            if element.tag.endswith("text")
        ]
        recovered_label = texts.index("RECOVERED")
        assert texts[recovered_label + 1] == "0"
    finally:
        conn.close()


def test_v4_backfill_keeps_unprovable_repeated_attempts_legacy(tmp_path: Path):
    database = tmp_path / "v4-history.db"
    legacy = sqlite3.connect(database)
    legacy.row_factory = sqlite3.Row
    legacy.execute("PRAGMA foreign_keys=ON")
    for version in range(1, 5):
        legacy.executescript(
            "BEGIN IMMEDIATE;\n"
            + db.MIGRATIONS[version]
            + f"\nPRAGMA user_version={version};\nCOMMIT;"
        )

    stamp = db.utc_now()
    legacy.execute(
        """
        INSERT INTO pipeline_jobs(
          source_key,payload_json,payload_sha256,source_version,
          lifecycle_state,execution_state,created_at,updated_at
        ) VALUES('v4-history','{}','current-sha',2,'published','idle',?,?)
        """,
        (stamp, stamp),
    )
    sha = db.sha256_text("migration-fixture")
    rows = (
        ("ingest", 1, 1, "abandoned", None),
        ("ingest", 2, 1, "succeeded", None),
        ("transform", 1, 1, "failed", "retry failed transform stage"),
        ("transform", 2, 1, "succeeded", None),
        ("validate", 1, 1, "succeeded", "manual reprocess from validate"),
        ("validate", 2, 1, "succeeded", None),
        # A source revision can be queued and then superseded by a manual
        # reprocess before the next claim. The lower source_version boundary
        # therefore does not prove which operation caused attempt 2.
        ("publish", 1, 1, "succeeded", "manual reprocess from transform"),
        ("publish", 2, 2, "succeeded", None),
    )
    for stage, attempt, source_version, status, invalidation_reason in rows:
        legacy.execute(
            """
            INSERT INTO stage_runs(
              job_id,stage,attempt,status,input_sha256,output_sha256,row_count,
              receipt_json,started_at,finished_at,source_version,
              code_fingerprint,config_fingerprint,schema_fingerprint,
              pipeline_fingerprint,cache_key,invalidated_at,invalidation_reason
            ) VALUES(1,?,?,?,?,?,1,'{}',?,?,?,?,?,?,?,?,?,?)
            """,
            (
                stage,
                attempt,
                status,
                sha,
                sha,
                stamp,
                stamp,
                source_version,
                sha,
                sha,
                sha,
                sha,
                sha,
                stamp if invalidation_reason else None,
                invalidation_reason,
            ),
        )
    legacy.commit()
    legacy.close()

    upgraded = db.connect(database)
    try:
        causes_by_stage = {
            (row["stage"], row["attempt"]): row["attempt_cause"]
            for row in upgraded.execute(
                "SELECT stage,attempt,attempt_cause FROM stage_runs"
            ).fetchall()
        }
        assert causes_by_stage[("ingest", 2)] == "reclaim"
        assert causes_by_stage[("transform", 2)] == "legacy"
        assert causes_by_stage[("validate", 2)] == "legacy"
        assert causes_by_stage[("publish", 2)] == "legacy"
    finally:
        upgraded.close()
