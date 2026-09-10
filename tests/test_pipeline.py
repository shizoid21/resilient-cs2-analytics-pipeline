import json
import sqlite3
import threading
import time
from pathlib import Path

import pytest

from content_pipeline import analytics, cli, db
from content_pipeline.cli import main
from content_pipeline.pipeline import PipelineRunner


@pytest.fixture
def control_plane(tmp_path: Path):
    conn = db.connect(tmp_path / "control.db")
    try:
        yield conn, PipelineRunner(conn, tmp_path / "work", owner="test-worker")
    finally:
        conn.close()


def payload(source_key: str = "match-1:player-a") -> dict:
    return {
        "source_key": source_key,
        "source_version": 1,
        "match_id": source_key.split(":", 1)[0],
        "player_id": "player-id-a",
        "player": "player-a",
        "map": "de_mirage",
        "played_at": "2026-01-15T12:00:00Z",
        "match_round_count": 2,
        "events": [
            {"event_id": "event-1", "round": 1, "type": "kill", "headshot": True},
            {
                "event_id": "event-2",
                "round": 2,
                "type": "assist",
                "headshot": False,
            },
        ],
    }


def fingerprints() -> dict[str, str]:
    return {
        field: db.sha256_text(f"test-{field}") for field in db.FINGERPRINT_FIELDS
    }


def test_schema_migration_is_idempotent(tmp_path: Path):
    path = tmp_path / "control.db"
    first = db.connect(path)
    first.close()
    second = db.connect(path)
    try:
        assert second.execute("PRAGMA user_version").fetchone()[0] == db.SCHEMA_VERSION
        tables = {
            row[0]
            for row in second.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {
            "pipeline_jobs",
            "stage_runs",
            "artifacts",
            "outbox_events",
            "mart_match_performance",
            "source_revisions",
        } <= tables
    finally:
        second.close()


def test_first_database_bootstrap_is_safe_for_concurrent_connects(tmp_path: Path):
    for round_number in range(20):
        path = tmp_path / f"concurrent-bootstrap-{round_number}.db"
        barrier = threading.Barrier(3)
        errors: list[BaseException] = []
        versions: list[int] = []

        def connect_once() -> None:
            try:
                barrier.wait(timeout=5)
                connection = db.connect(path)
                try:
                    versions.append(
                        int(connection.execute("PRAGMA user_version").fetchone()[0])
                    )
                finally:
                    connection.close()
            except BaseException as exc:
                errors.append(exc)

        workers = [threading.Thread(target=connect_once) for _ in range(2)]
        for worker in workers:
            worker.start()
        barrier.wait(timeout=5)
        for worker in workers:
            worker.join(timeout=10)

        assert all(not worker.is_alive() for worker in workers)
        assert errors == []
        assert versions == [db.SCHEMA_VERSION, db.SCHEMA_VERSION]

        check = db.connect(path)
        try:
            assert check.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
            assert check.execute("PRAGMA foreign_key_check").fetchall() == []
        finally:
            check.close()


def test_migration_plan_rolls_back_as_one_transaction(tmp_path: Path, monkeypatch):
    path = tmp_path / "migration-rollback.db"
    connection = sqlite3.connect(path)
    try:
        connection.execute("BEGIN IMMEDIATE")
        for version in range(1, db.SCHEMA_VERSION):
            db._execute_migration_script(connection, db.MIGRATIONS[version])
            connection.execute(f"PRAGMA user_version={version}")
        connection.commit()

        broken_final_step = """
        ALTER TABLE pipeline_jobs ADD COLUMN must_rollback TEXT;
        THIS IS NOT VALID SQL;
        """
        monkeypatch.setitem(db.MIGRATIONS, db.SCHEMA_VERSION, broken_final_step)

        with pytest.raises(sqlite3.OperationalError):
            db.migrate(connection)

        assert (
            connection.execute("PRAGMA user_version").fetchone()[0]
            == db.SCHEMA_VERSION - 1
        )
        columns = {
            row[1] for row in connection.execute("PRAGMA table_info(pipeline_jobs)")
        }
        assert "must_rollback" not in columns
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    finally:
        connection.close()


def test_v5_failure_migration_only_labels_proven_dq_receipts(tmp_path: Path):
    path = tmp_path / "v5-failures.db"
    legacy = sqlite3.connect(path)
    try:
        legacy.execute("BEGIN IMMEDIATE")
        for version in range(1, 6):
            db._execute_migration_script(legacy, db.MIGRATIONS[version])
            legacy.execute(f"PRAGMA user_version={version}")
        legacy.commit()

        stamp = db.utc_now()
        fixtures = (
            ("proven-dq", db.canonical_json({"passed": False})),
            ("ambiguous-validator-crash", None),
            ("malformed-receipt", "not-json"),
        )
        for source_key, receipt in fixtures:
            cursor = legacy.execute(
                """
                INSERT INTO pipeline_jobs(
                  source_key,payload_json,payload_sha256,lifecycle_state,
                  execution_state,failed_stage,created_at,updated_at
                ) VALUES(?, '{}', ?, 'failed', 'failed', 'validate', ?, ?)
                """,
                (source_key, db.sha256_text(source_key), stamp, stamp),
            )
            legacy.execute(
                """
                INSERT INTO stage_runs(
                  job_id,stage,attempt,status,input_sha256,receipt_json,error,
                  started_at,finished_at
                ) VALUES(?, 'validate', 1, 'failed', ?, ?, 'legacy error', ?, ?)
                """,
                (cursor.lastrowid, db.sha256_text("input"), receipt, stamp, stamp),
            )
        legacy.commit()
    finally:
        legacy.close()

    upgraded = db.connect(path)
    try:
        rows = upgraded.execute(
            """
            SELECT job.source_key,job.failure_kind,run.failure_kind
            FROM pipeline_jobs AS job
            JOIN stage_runs AS run USING (job_id)
            ORDER BY job.source_key
            """
        ).fetchall()
        assert [tuple(row) for row in rows] == [
            ("ambiguous-validator-crash", "legacy", "legacy"),
            ("malformed-receipt", "legacy", "legacy"),
            ("proven-dq", "data_quality", "data_quality"),
        ]
    finally:
        upgraded.close()


def test_newer_database_version_is_rejected(tmp_path: Path):
    path = tmp_path / "future.db"
    raw = sqlite3.connect(path)
    raw.execute(f"PRAGMA user_version={db.SCHEMA_VERSION + 1}")
    raw.close()

    with pytest.raises(RuntimeError, match="newer than supported"):
        db.connect(path)


def test_version_one_database_is_upgraded_to_attempt_scoped_artifacts(tmp_path: Path):
    path = tmp_path / "legacy.db"
    legacy = sqlite3.connect(path)
    legacy.executescript(db.MIGRATION_1)
    legacy.execute(
        """
        INSERT INTO pipeline_jobs(
          source_key,payload_json,payload_sha256,lifecycle_state,
          execution_state,failed_stage,created_at,updated_at
        ) VALUES('legacy-source','{}','input-sha','failed','failed','validate',?,?)
        """,
        (db.utc_now(), db.utc_now()),
    )
    legacy.execute(
        """
        INSERT INTO stage_runs(
          job_id,stage,attempt,status,input_sha256,output_sha256,row_count,
          receipt_json,started_at,finished_at
        ) VALUES(1,'ingest',1,'succeeded','input-sha','output-sha',2,'{}',?,?)
        """,
        (db.utc_now(), db.utc_now()),
    )
    legacy.execute(
        """
        INSERT INTO artifacts(job_id,stage,uri,sha256,row_count,created_at)
        VALUES(1,'ingest','legacy.json','output-sha',2,?)
        """,
        (db.utc_now(),),
    )
    for attempt, uri in ((1, "dq-attempt-1.json"), (2, "dq-attempt-2.json")):
        legacy.execute(
            """
            INSERT INTO stage_runs(
              job_id,stage,attempt,status,input_sha256,output_sha256,row_count,
              receipt_json,error,started_at,finished_at
            ) VALUES(1,'validate',?,'failed','curated-sha','same-dq-sha',5,
                     '{}','quality failed',?,?)
            """,
            (attempt, db.utc_now(), db.utc_now()),
        )
        legacy.execute(
            """
            INSERT INTO artifacts(job_id,stage,uri,sha256,row_count,created_at)
            VALUES(1,'validate',?,'same-dq-sha',5,?)
            """,
            (uri, db.utc_now()),
        )
    legacy.execute("PRAGMA user_version=1")
    legacy.commit()
    legacy.close()

    upgraded = db.connect(path)
    try:
        assert upgraded.execute("PRAGMA user_version").fetchone()[0] == db.SCHEMA_VERSION
        columns = {
            row[1] for row in upgraded.execute("PRAGMA table_info(artifacts)").fetchall()
        }
        assert "attempt" in columns
        migrated = upgraded.execute(
            "SELECT * FROM artifacts WHERE stage='ingest'"
        ).fetchone()
        assert migrated["job_id"] == 1
        assert migrated["stage"] == "ingest"
        assert migrated["attempt"] == 1
        assert migrated["uri"] == "legacy.json"
        assert migrated["sha256"] == "output-sha"
        assert migrated["row_count"] == 2
        validate_attempts = [
            row["attempt"]
            for row in upgraded.execute(
                "SELECT attempt FROM artifacts WHERE stage='validate' ORDER BY attempt"
            ).fetchall()
        ]
        assert validate_attempts == [1, 2]
        assert upgraded.execute("PRAGMA foreign_key_check").fetchall() == []
        revision = upgraded.execute(
            "SELECT source_key,source_version FROM source_revisions WHERE job_id=1"
        ).fetchone()
        assert dict(revision) == {"source_key": "legacy-source", "source_version": 1}
        migrated_causes = [
            tuple(row)
            for row in upgraded.execute(
                """
                SELECT stage,attempt,attempt_cause FROM stage_runs
                ORDER BY rowid
                """
            ).fetchall()
        ]
        assert migrated_causes == [
            ("ingest", 1, "initial"),
            ("validate", 1, "initial"),
            ("validate", 2, "legacy"),
        ]
        migrated_job = upgraded.execute(
            "SELECT run_cause,run_from_stage,retry_stage FROM pipeline_jobs"
        ).fetchone()
        assert dict(migrated_job) == {
            "run_cause": "legacy",
            "run_from_stage": None,
            "retry_stage": None,
        }
    finally:
        upgraded.close()


def test_registration_is_idempotent_and_rejects_source_drift(control_plane):
    _, runner = control_plane
    first_id, first_created = runner.register(payload())
    second_id, second_created = runner.register(payload())
    assert (first_id, first_created) == (second_id, True)
    assert second_created is False

    changed = payload()
    changed["map"] = "de_dust2"
    with pytest.raises(ValueError, match="different payload"):
        runner.register(changed)


def test_pipeline_publishes_lineage_and_outbox_atomically(control_plane):
    conn, runner = control_plane
    job_id, _ = runner.register(payload())
    result = runner.run(job_id)

    assert result == {
        "job_id": job_id,
        "status": "published",
        "executed": ["ingest", "transform", "validate", "publish"],
    }
    job = db.get_job(conn, job_id)
    assert job["lifecycle_state"] == "published"
    assert job["execution_state"] == "idle"
    assert [row["status"] for row in db.list_stage_runs(conn, job_id)] == [
        "succeeded",
        "succeeded",
        "succeeded",
        "succeeded",
    ]
    event = db.pending_outbox(conn)[0]
    published = json.loads(event["payload_json"])
    assert not Path(published["artifact_uri"]).is_absolute()
    assert runner.resolve_artifact_uri(published["artifact_uri"]).is_file()
    assert len(published["artifact_sha256"]) == 64
    mart = analytics.content_performance(conn)
    assert mart[0]["source_key"] == "match-1:player-a"
    assert mart[0]["kills_per_round"] == 0.5
    artifacts = conn.execute(
        "SELECT stage,attempt FROM artifacts WHERE job_id=? ORDER BY artifact_id",
        (job_id,),
    ).fetchall()
    assert [(row["stage"], row["attempt"]) for row in artifacts] == [
        ("ingest", 1),
        ("transform", 1),
        ("validate", 1),
        ("publish", 1),
    ]


def test_repeated_run_does_not_duplicate_work_or_delivery(control_plane):
    conn, runner = control_plane
    job_id, _ = runner.register(payload())
    runner.run(job_id)
    repeated = runner.run(job_id)

    assert repeated["executed"] == []
    assert len(db.list_stage_runs(conn, job_id)) == 4
    assert len(db.pending_outbox(conn)) == 1


def test_second_worker_cannot_claim_a_live_stage(tmp_path: Path):
    database = tmp_path / "control.db"
    first = db.connect(database)
    second = db.connect(database)
    try:
        job_id, _ = db.register_job(first, "source-1", payload("source-1"))
        row = db.get_job(first, job_id)
        claim = db.claim_stage(
            first,
            job_id,
            "ingest",
            "worker-a",
            row["payload_sha256"],
            expected_job_version=int(row["version"]),
            expected_source_version=int(row["source_version"]),
            lease_seconds=60,
            fingerprints=fingerprints(),
        )
        competing = db.claim_stage(
            second,
            job_id,
            "ingest",
            "worker-b",
            row["payload_sha256"],
            expected_job_version=int(row["version"]),
            expected_source_version=int(row["source_version"]),
            lease_seconds=60,
            fingerprints=fingerprints(),
        )
        assert claim is not None
        assert competing is None
    finally:
        first.close()
        second.close()


def test_new_attempt_rejects_missing_or_non_sha_fingerprints(tmp_path: Path):
    conn = db.connect(tmp_path / "control.db")
    try:
        job_id, _ = db.register_job(conn, "source-1", payload("source-1"))
        row = db.get_job(conn, job_id)
        with pytest.raises(ValueError, match="fingerprints are required"):
            db.claim_stage(
                conn,
                job_id,
                "ingest",
                "worker-a",
                row["payload_sha256"],
                expected_job_version=int(row["version"]),
                expected_source_version=int(row["source_version"]),
            )
        malformed = fingerprints()
        malformed["code"] = "legacy"
        with pytest.raises(ValueError, match="code fingerprint.*64-hex"):
            db.claim_stage(
                conn,
                job_id,
                "ingest",
                "worker-a",
                row["payload_sha256"],
                expected_job_version=int(row["version"]),
                expected_source_version=int(row["source_version"]),
                fingerprints=malformed,
            )
        assert db.get_job(conn, job_id)["execution_state"] == "idle"
        assert db.list_stage_runs(conn, job_id) == []
    finally:
        conn.close()


def test_expired_lease_is_reclaimed_as_a_new_attempt(tmp_path: Path):
    database = tmp_path / "control.db"
    first = db.connect(database)
    second = db.connect(database)
    try:
        job_id, _ = db.register_job(first, "source-1", payload("source-1"))
        row = db.get_job(first, job_id)
        stale = db.claim_stage(
            first,
            job_id,
            "ingest",
            "worker-a",
            row["payload_sha256"],
            expected_job_version=int(row["version"]),
            expected_source_version=int(row["source_version"]),
            lease_seconds=-1,
            fingerprints=fingerprints(),
        )
        reclaimed_row = db.get_job(second, job_id)
        reclaimed = db.claim_stage(
            second,
            job_id,
            "ingest",
            "worker-b",
            reclaimed_row["payload_sha256"],
            expected_job_version=int(reclaimed_row["version"]),
            expected_source_version=int(reclaimed_row["source_version"]),
            lease_seconds=60,
            fingerprints=fingerprints(),
        )
        assert stale is not None
        assert reclaimed is not None
        assert reclaimed.attempt == 2
        assert [run["status"] for run in db.list_stage_runs(second, job_id)] == [
            "abandoned",
            "running",
        ]
        active_before = db.get_job(second, job_id)
        with pytest.raises(db.ConcurrencyConflict, match="lost ownership"):
            db.complete_stage(
                first,
                stale,
                artifact_uri="stale.json",
                output_sha256="stale-output",
                row_count=1,
                receipt={"worker": "stale"},
            )
        with pytest.raises(db.ConcurrencyConflict, match="lost ownership"):
            db.fail_stage(first, stale, "late failure")
        active_after = db.get_job(second, job_id)
        assert active_after["version"] == active_before["version"]
        assert active_after["lease_owner"] == "worker-b"
        assert [run["status"] for run in db.list_stage_runs(second, job_id)] == [
            "abandoned",
            "running",
        ]
    finally:
        first.close()
        second.close()


def test_running_stage_renews_its_lease(tmp_path: Path):
    database = tmp_path / "control.db"
    setup = db.connect(database)
    job_id, _ = db.register_job(setup, "slow-source", payload("slow-source"))
    setup.close()

    entered = threading.Event()
    finished: dict = {}

    def run_slow_worker() -> None:
        worker_conn = db.connect(database)
        try:
            runner = PipelineRunner(
                worker_conn,
                tmp_path / "work",
                owner="slow-worker",
                lease_seconds=0.3,
                heartbeat_interval=0.05,
            )
            ingest = runner.handlers["ingest"]

            def slow_ingest(job, claim):
                entered.set()
                time.sleep(0.75)
                return ingest(job, claim)

            runner.handlers["ingest"] = slow_ingest
            finished.update(runner.run(job_id))
        finally:
            worker_conn.close()

    thread = threading.Thread(target=run_slow_worker)
    thread.start()
    assert entered.wait(timeout=2)
    time.sleep(0.45)

    contender = db.connect(database)
    try:
        job = db.get_job(contender, job_id)
        competing = db.claim_stage(
            contender,
            job_id,
            "ingest",
            "other-worker",
            job["payload_sha256"],
            expected_job_version=int(job["version"]),
            expected_source_version=int(job["source_version"]),
            lease_seconds=1,
            fingerprints=fingerprints(),
        )
        assert competing is None
    finally:
        contender.close()
    thread.join(timeout=3)

    assert not thread.is_alive()
    assert finished["status"] == "published"


def test_quality_gate_fails_closed_without_publication(control_plane):
    conn, runner = control_plane
    invalid = payload("empty-events")
    invalid["events"] = []
    job_id, _ = runner.register(invalid)
    result = runner.run(job_id)

    assert result["status"] == "failed"
    assert result["failed_stage"] == "validate"
    assert result["failure_kind"] == "data_quality"
    assert "event_count_positive" in result["error"]
    assert db.get_job(conn, job_id)["lifecycle_state"] == "failed"
    assert db.pending_outbox(conn) == []
    assert list((runner.workdir / "published").glob("*.json")) == []
    failed_run = db.list_stage_runs(conn, job_id)[-1]
    assert failed_run["status"] == "failed"
    assert failed_run["output_sha256"]
    assert json.loads(failed_run["receipt_json"])["passed"] is False
    assert failed_run["failure_kind"] == "data_quality"
    failure_artifact = db.latest_artifact(conn, job_id, "validate")
    assert failure_artifact["attempt"] == failed_run["attempt"]
    assert runner.resolve_artifact_uri(failure_artifact["uri"]).is_file()
    with pytest.raises(KeyError, match="successful artifact not found"):
        db.latest_successful_artifact(conn, job_id, "validate")


def test_invalid_event_types_fail_before_derivation(control_plane):
    conn, runner = control_plane
    invalid = payload("bad-types")
    invalid["events"] = [
        {
            "event_id": "invalid-event",
            "round": "not-an-integer",
            "type": "kill",
            "headshot": "false",
        }
    ]
    job_id, _ = runner.register(invalid)

    result = runner.run(job_id)

    assert result["status"] == "failed"
    assert result["failed_stage"] == "ingest"
    assert "round must be a positive integer" in result["error"]
    assert analytics.content_performance(conn) == []
    assert db.pending_outbox(conn) == []
    assert not (runner.workdir / "published").exists()


def test_retry_resumes_from_the_failed_stage(control_plane):
    conn, runner = control_plane
    job_id, _ = runner.register(payload())
    transform = runner.handlers["transform"]
    calls = 0

    def fail_once(job, claim):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("transient transform failure")
        return transform(job, claim)

    runner.handlers["transform"] = fail_once
    first = runner.run(job_id)
    resumed = runner.retry(job_id)

    assert first["failed_stage"] == "transform"
    assert resumed["status"] == "published"
    assert resumed["executed"] == ["transform", "validate", "publish"]
    assert [run["status"] for run in db.list_stage_runs(conn, job_id)] == [
        "succeeded",
        "failed",
        "succeeded",
        "succeeded",
        "succeeded",
    ]


def test_outbox_ack_is_one_way(control_plane):
    conn, runner = control_plane
    job_id, _ = runner.register(payload())
    runner.run(job_id)
    event_id = db.pending_outbox(conn)[0]["event_id"]

    assert db.mark_event_sent(conn, event_id) is True
    assert db.mark_event_sent(conn, event_id) is False
    assert db.pending_outbox(conn) == []


def test_checkpoint_checksum_is_verified_before_transform(control_plane):
    conn, runner = control_plane
    job_id, _ = runner.register(payload("checksum-source"))
    transform = runner.handlers["transform"]

    def corrupt_checkpoint(job, claim):
        raw = db.latest_artifact(conn, job_id, "ingest")
        runner.resolve_artifact_uri(raw["uri"]).write_text("{}\n", encoding="utf-8")
        return transform(job, claim)

    runner.handlers["transform"] = corrupt_checkpoint
    result = runner.run(job_id)

    assert result["status"] == "failed"
    assert result["failed_stage"] == "transform"
    assert "checkpoint checksum mismatch" in result["error"]


def test_published_paths_do_not_collide_for_similar_source_keys(control_plane):
    conn, runner = control_plane
    first_id, _ = runner.register(payload("a/b"))
    second_id, _ = runner.register(payload("a?b"))

    assert runner.run(first_id)["status"] == "published"
    assert runner.run(second_id)["status"] == "published"
    first = db.latest_artifact(conn, first_id, "publish")
    second = db.latest_artifact(conn, second_id, "publish")
    assert first["uri"] != second["uri"]
    assert json.loads(
        runner.resolve_artifact_uri(first["uri"]).read_text(encoding="utf-8")
    )["source_key"] == "a/b"
    assert json.loads(
        runner.resolve_artifact_uri(second["uri"]).read_text(encoding="utf-8")
    )["source_key"] == "a?b"


def test_bi_exports_are_utf8_csv(control_plane, tmp_path: Path):
    conn, runner = control_plane
    job_id, _ = runner.register(payload())
    runner.run(job_id)

    outputs = analytics.export_marts(conn, tmp_path / "exports")
    content = outputs["content_performance"].read_text(encoding="utf-8-sig")
    health = outputs["pipeline_health"].read_text(encoding="utf-8-sig")
    assert "kills_per_round" in content
    assert "published" in health


def test_cli_rejects_oversized_or_overlong_input_before_processing(
    tmp_path: Path,
    monkeypatch,
):
    input_path = tmp_path / "input.json"
    input_path.write_text(
        json.dumps([payload("one"), payload("two")]),
        encoding="utf-8",
    )

    monkeypatch.setattr(cli, "MAX_INPUT_BYTES", 1)
    with pytest.raises(ValueError, match="input exceeds"):
        cli._load_rows(input_path)

    monkeypatch.setattr(cli, "MAX_INPUT_BYTES", 1024 * 1024)
    monkeypatch.setattr(cli, "MAX_JOBS_PER_RUN", 1)
    with pytest.raises(ValueError, match="at most 1 jobs"):
        cli._load_rows(input_path)


@pytest.mark.parametrize("value", ["0", "-1", str(2**63)])
def test_cli_rejects_job_ids_outside_sqlite_integer_domain(value):
    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(
            ["retry", value, "--db", "control.db", "--workdir", "work"]
        )


def test_cli_status_does_not_echo_canonical_payload(
    control_plane,
    capsys,
):
    conn, runner = control_plane
    job_id, _ = runner.register(payload("status-redaction"))
    assert runner.run(job_id)["status"] == "published"
    database = Path(conn.execute("PRAGMA database_list").fetchone()[2])

    assert main(["status", "--db", str(database)]) == 0
    status = json.loads(capsys.readouterr().out)
    assert status[0]["job_id"] == job_id
    assert "payload_json" not in status[0]
    assert status[0]["payload_sha256"]


def test_cli_returns_nonzero_for_failed_and_busy_jobs(tmp_path: Path, capsys):
    failed_input = tmp_path / "failed.json"
    invalid = payload("cli-failed")
    invalid["events"] = []
    failed_input.write_text(json.dumps([invalid]), encoding="utf-8")
    failed_code = main(
        [
            "run",
            "--input",
            str(failed_input),
            "--db",
            str(tmp_path / "failed.db"),
            "--workdir",
            str(tmp_path / "failed-work"),
        ]
    )
    assert failed_code == 2
    capsys.readouterr()

    busy_db = tmp_path / "busy.db"
    setup = db.connect(busy_db)
    busy_payload = payload("cli-busy")
    job_id, _ = db.register_job(setup, "cli-busy", busy_payload)
    job = db.get_job(setup, job_id)
    assert db.claim_stage(
        setup,
        job_id,
        "ingest",
        "existing-worker",
        job["payload_sha256"],
        expected_job_version=int(job["version"]),
        expected_source_version=int(job["source_version"]),
        lease_seconds=60,
        fingerprints=fingerprints(),
    )
    setup.close()
    busy_input = tmp_path / "busy.json"
    busy_input.write_text(json.dumps([busy_payload]), encoding="utf-8")

    busy_code = main(
        [
            "run",
            "--input",
            str(busy_input),
            "--db",
            str(busy_db),
            "--workdir",
            str(tmp_path / "busy-work"),
        ]
    )
    assert busy_code == 3


def test_cli_ack_reports_post_update_outbox_state(control_plane, tmp_path: Path, capsys):
    conn, runner = control_plane
    job_id, _ = runner.register(payload("cli-ack"))
    runner.run(job_id)
    database = Path(conn.execute("PRAGMA database_list").fetchone()[2])
    capsys.readouterr()

    assert main(["outbox", "--ack", "--db", str(database)]) == 0
    output = json.loads(capsys.readouterr().out)
    assert len(output["acknowledged"]) == 1
    assert output["pending"] == []
