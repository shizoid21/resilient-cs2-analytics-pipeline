import json
import os
import sqlite3
import threading
from pathlib import Path

import pytest

from content_pipeline import db, pipeline as pipeline_module
from content_pipeline.cli import main
from content_pipeline.pipeline import (
    ArtifactIntegrityError,
    PipelineRunner,
    StageOutput,
    _atomic_json,
)


def source_payload(
    source_key: str = "match-42:player-a",
    *,
    source_version: int = 1,
    match_round_count: int = 23,
) -> dict:
    return {
        "source_key": source_key,
        "source_version": source_version,
        "match_id": "match-42",
        "player_id": "player-id-a",
        "player": "player-a",
        "map": "de_mirage",
        "played_at": "2026-02-03T18:15:00+03:00",
        "match_round_count": match_round_count,
        "events": [
            {
                "event_id": "event-1",
                "round": match_round_count,
                "type": "kill",
                "headshot": True,
            }
        ],
    }


@pytest.fixture
def runner_and_connection(tmp_path: Path):
    conn = db.connect(tmp_path / "control.db")
    try:
        yield conn, PipelineRunner(conn, tmp_path / "work", owner="correctness-test")
    finally:
        conn.close()


def test_true_match_round_count_is_the_kpr_denominator(runner_and_connection):
    conn, runner = runner_and_connection
    job_id, _ = runner.register(source_payload(match_round_count=23))

    assert runner.run(job_id)["status"] == "published"
    mart = dict(
        conn.execute(
            "SELECT round_count,kills FROM mart_match_performance WHERE job_id=?",
            (job_id,),
        ).fetchone()
    )

    assert mart == {"round_count": 23, "kills": 1}
    assert mart["kills"] / mart["round_count"] == pytest.approx(1 / 23)


def test_event_round_cannot_exceed_true_match_round_count(runner_and_connection):
    conn, runner = runner_and_connection
    invalid = source_payload("round-out-of-range", match_round_count=12)
    invalid["events"][0]["round"] = 13
    job_id, _ = runner.register(invalid)

    result = runner.run(job_id)

    assert result["status"] == "failed"
    assert result["failed_stage"] == "validate"
    assert "max_event_round_lte_match_round_count" in result["error"]
    job = db.get_job(conn, job_id)
    assert job["current_stage"] is None
    assert job["failed_stage"] == "validate"


@pytest.mark.parametrize("bad_event_id", ["", "   ", None, 42])
def test_event_id_must_be_a_non_empty_string(
    runner_and_connection, bad_event_id
):
    _, runner = runner_and_connection
    invalid = source_payload(f"invalid-event-id-{bad_event_id!r}")
    invalid["events"][0]["event_id"] = bad_event_id
    job_id, _ = runner.register(invalid)

    result = runner.run(job_id)

    assert result["failed_stage"] == "ingest"
    assert "event_id must be a non-empty string" in result["error"]


def test_duplicate_event_ids_fail_closed_with_a_quality_receipt(
    runner_and_connection,
):
    conn, runner = runner_and_connection
    duplicated = source_payload("duplicate-event-id")
    duplicated["events"].append(
        {
            "event_id": "event-1",
            "round": 2,
            "type": "assist",
            "headshot": False,
        }
    )
    job_id, _ = runner.register(duplicated)

    result = runner.run(job_id)

    assert result["status"] == "failed"
    assert result["failed_stage"] == "validate"
    assert "event_ids_unique" in result["error"]
    quality_run = db.list_stage_runs(conn, job_id)[-1]
    receipt = json.loads(quality_run["receipt_json"])
    assert receipt["checks"]["event_ids_unique"] is False
    assert receipt["metrics"]["event_count"] == 2
    assert receipt["metrics"]["unique_event_count"] == 1
    assert receipt["metrics"]["duplicate_event_count"] == 1
    assert db.pending_outbox(conn) == []
    assert conn.execute(
        "SELECT 1 FROM mart_match_performance WHERE job_id=?", (job_id,)
    ).fetchone() is None


@pytest.mark.parametrize(
    ("field", "bad_value", "message"),
    [
        ("match_id", "", "match_id must be a non-empty string"),
        ("match_id", "legacy-unknown", "match_id value legacy-unknown is reserved"),
        ("player_id", None, "player_id must be a non-empty string"),
        (
            "player_id",
            "legacy-unknown",
            "player_id value legacy-unknown is reserved",
        ),
        ("played_at", "2026-02-03T18:15:00", "played_at must include a UTC offset"),
        ("match_round_count", 0, "match_round_count must be a positive integer"),
    ],
)
def test_explicit_match_contract_fails_fast_at_ingest(
    runner_and_connection, field, bad_value, message
):
    _, runner = runner_and_connection
    invalid = source_payload(f"invalid-{field}")
    invalid[field] = bad_value
    job_id, _ = runner.register(invalid)

    result = runner.run(job_id)

    assert result["failed_stage"] == "ingest"
    assert message in result["error"]


@pytest.mark.parametrize(
    ("field", "bad_value", "message"),
    [
        ("played_at", "9999-12-31T00:00:00+00:00", "must be between"),
        ("match_round_count", 101, "no greater than 100"),
        ("player", "x" * 513, "at most 512 characters"),
    ],
)
def test_demo_resource_contract_rejects_extreme_values(
    runner_and_connection,
    field,
    bad_value,
    message,
):
    _, runner = runner_and_connection
    invalid = source_payload(f"resource-limit-{field}")
    invalid[field] = bad_value
    job_id, _ = runner.register(invalid)

    result = runner.run(job_id)

    assert result["status"] == "failed"
    assert result["failed_stage"] == "ingest"
    assert message in result["error"]


def test_event_and_canonical_payload_limits_are_enforced_before_heavy_work(
    runner_and_connection,
    monkeypatch,
):
    _, runner = runner_and_connection
    too_many_events = source_payload("event-limit")
    too_many_events["events"].append(
        {
            "event_id": "event-2",
            "round": 1,
            "type": "assist",
            "headshot": False,
        }
    )
    monkeypatch.setattr(pipeline_module, "MAX_EVENTS_PER_JOB", 1)
    job_id, _ = runner.register(too_many_events)
    result = runner.run(job_id)
    assert result["failed_stage"] == "ingest"
    assert "at most 1 records" in result["error"]

    monkeypatch.setattr(db, "MAX_CANONICAL_PAYLOAD_BYTES", 64)
    with pytest.raises(ValueError, match="canonical payload exceeds"):
        runner.register(source_payload("payload-byte-limit"))


def test_source_version_must_fit_sqlite_integer_before_any_row_is_written(
    runner_and_connection,
):
    conn, runner = runner_and_connection
    invalid = source_payload("source-version-overflow", source_version=2**63)

    with pytest.raises(ValueError, match="positive signed 64-bit integer"):
        runner.register(invalid)

    assert conn.execute("SELECT COUNT(*) FROM pipeline_jobs").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM source_revisions").fetchone()[0] == 0


def test_corrected_source_revision_preserves_history_and_republishes(
    runner_and_connection,
):
    conn, runner = runner_and_connection
    first = source_payload("corrected-source")
    first["events"] = []
    job_id, _ = runner.register(first)
    assert runner.run(job_id)["status"] == "failed"

    corrected = source_payload("corrected-source", source_version=2)
    revised_id, created = runner.register(corrected)

    assert (revised_id, created) == (job_id, True)
    revisions = db.list_source_revisions(conn, job_id)
    assert [row["source_version"] for row in revisions] == [1, 2]
    assert revisions[0]["superseded_at"] is not None
    assert revisions[1]["superseded_at"] is None
    assert all(run["invalidated_at"] for run in db.list_stage_runs(conn, job_id))
    assert runner.run(job_id)["status"] == "published"
    mart = conn.execute(
        "SELECT source_version,round_count FROM mart_match_performance WHERE job_id=?",
        (job_id,),
    ).fetchone()
    assert dict(mart) == {"source_version": 2, "round_count": 23}

    assert runner.register(corrected) == (job_id, False)
    assert runner.register(first) == (job_id, False)
    conflicting = {**corrected, "map": "de_dust2"}
    with pytest.raises(ValueError, match="version 2.*different payload"):
        runner.register(conflicting)


def test_source_revision_between_read_and_claim_cannot_publish_stale_payload(
    tmp_path: Path,
    monkeypatch,
):
    database = tmp_path / "control.db"
    worker_conn = db.connect(database)
    revision_conn = db.connect(database)
    try:
        runner = PipelineRunner(
            worker_conn,
            tmp_path / "work",
            owner="stale-reader",
        )
        first = source_payload("claim-fenced-source")
        job_id, _ = runner.register(first)
        revised = source_payload("claim-fenced-source", source_version=2)
        revised["map"] = "de_dust2"

        original_claim = db.claim_stage
        revision_injected = False

        def claim_after_revision(*args, **kwargs):
            nonlocal revision_injected
            if not revision_injected:
                revision_injected = True
                assert db.register_job(
                    revision_conn,
                    revised["source_key"],
                    revised,
                ) == (job_id, True)
            return original_claim(*args, **kwargs)

        monkeypatch.setattr(db, "claim_stage", claim_after_revision)
        stale_result = runner.run(job_id)

        assert stale_result == {"job_id": job_id, "status": "busy", "executed": []}
        assert db.list_stage_runs(worker_conn, job_id) == []

        monkeypatch.setattr(db, "claim_stage", original_claim)
        assert runner.run(job_id)["status"] == "published"
        artifact = db.latest_successful_artifact(worker_conn, job_id, "ingest")
        ingested = json.loads(
            runner.resolve_artifact_uri(artifact["uri"]).read_text(encoding="utf-8")
        )
        assert ingested["source_version"] == 2
        assert ingested["map"] == "de_dust2"
        assert {
            (row["source_version"], row["input_sha256"])
            for row in db.list_stage_runs(worker_conn, job_id)
        } >= {(2, db.get_job(worker_conn, job_id)["payload_sha256"])}
    finally:
        worker_conn.close()
        revision_conn.close()


def test_reprocess_from_transform_recomputes_bad_derived_checkpoint(
    runner_and_connection,
):
    conn, runner = runner_and_connection
    job_id, _ = runner.register(source_payload("reprocess-transform"))
    good_transform = runner.handlers["transform"]

    def bad_transform(job, claim):
        output = good_transform(job, claim)
        row = json.loads(output.path.read_text(encoding="utf-8"))
        row["round_count"] = 0
        output_sha = _atomic_json(output.path, row, root=runner.workdir)
        return StageOutput(
            path=output.path,
            sha256=output_sha,
            row_count=output.row_count,
            receipt=output.receipt,
        )

    runner.handlers["transform"] = bad_transform
    first = runner.run(job_id)
    runner.handlers["transform"] = good_transform

    assert first["failed_stage"] == "validate"
    assert runner.retry(job_id)["status"] == "failed"
    recovered = runner.reprocess(job_id, "transform")

    assert recovered["status"] == "published"
    assert recovered["executed"] == ["transform", "validate", "publish"]
    runs = db.list_stage_runs(conn, job_id)
    old_transform = next(
        run for run in runs if run["stage"] == "transform" and run["attempt"] == 1
    )
    assert old_transform["invalidated_at"] is not None
    assert db.latest_artifact(conn, job_id, "transform")["attempt"] == 2
    assert len(db.pending_outbox(conn)) == 1


def test_reprocess_hides_invalidated_mart_and_delivery_until_republish(
    runner_and_connection,
):
    conn, runner = runner_and_connection
    job_id, _ = runner.register(source_payload("fail-closed-reprocess"))
    assert runner.run(job_id)["status"] == "published"
    old_event_id = db.pending_outbox(conn)[0]["event_id"]

    resume_state = db.reprocess_job(conn, job_id, "transform")

    assert resume_state == "raw"
    assert conn.execute(
        "SELECT 1 FROM mart_match_performance WHERE job_id=?", (job_id,)
    ).fetchone() is None
    assert db.pending_outbox(conn) == []
    old_event = conn.execute(
        "SELECT invalidated_at FROM outbox_events WHERE event_id=?", (old_event_id,)
    ).fetchone()
    assert old_event["invalidated_at"] is not None
    assert runner.run(job_id)["status"] == "published"
    assert len(db.pending_outbox(conn)) == 1


def test_receipts_identify_code_config_schema_and_cache_key(runner_and_connection):
    conn, runner = runner_and_connection
    job_id, _ = runner.register(source_payload("fingerprinted-source"))
    assert runner.run(job_id)["status"] == "published"

    runs = db.list_stage_runs(conn, job_id)
    for run in runs:
        receipt = json.loads(run["receipt_json"])
        for field in (
            "code_fingerprint",
            "config_fingerprint",
            "schema_fingerprint",
            "pipeline_fingerprint",
            "cache_key",
        ):
            assert len(receipt[field]) == 64
            assert receipt[field] == run[field]
        assert receipt["attempt_cause"] == run["attempt_cause"]
        assert receipt["source_version"] == 1

    quality_receipt = json.loads(
        next(run for run in runs if run["stage"] == "validate")["receipt_json"]
    )
    assert quality_receipt["checks"] == {
        "event_count_positive": True,
        "event_ids_unique": True,
        "headshots_lte_kills": True,
        "kills_non_negative": True,
        "map_non_empty": True,
        "match_id_non_empty": True,
        "max_event_round_lte_match_round_count": True,
        "min_event_round_gte_one": True,
        "observed_round_count_lte_match_round_count": True,
        "played_at_is_normalised_utc": True,
        "player_id_non_empty": True,
        "player_non_empty": True,
        "round_count_positive": True,
        "source_key_matches": True,
        "source_version_matches": True,
    }

    assert len({run["cache_key"] for run in runs}) == 4


def test_atomic_json_does_not_reuse_predictable_temporary_name(tmp_path: Path):
    root = tmp_path / "work"
    target = root / "artifacts" / "result.json"
    predictable = target.with_suffix(".json.tmp")
    predictable.parent.mkdir(parents=True)
    predictable.write_text("sentinel", encoding="utf-8")

    checksum = _atomic_json(target, {"safe": True}, root=root)

    assert predictable.read_text(encoding="utf-8") == "sentinel"
    assert len(checksum) == 64
    assert json.loads(target.read_text(encoding="utf-8")) == {"safe": True}


def test_atomic_json_rejects_preexisting_symlink_parent(tmp_path: Path):
    root = tmp_path / "work"
    outside = tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    linked_parent = root / "artifacts"
    try:
        os.symlink(outside, linked_parent, target_is_directory=True)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"directory symlinks unavailable: {exc}")

    with pytest.raises(ArtifactIntegrityError, match="symbolic link"):
        _atomic_json(
            linked_parent / "job-1" / "result.json",
            {"must_not_escape": True},
            root=root,
        )
    assert list(outside.iterdir()) == []


@pytest.mark.parametrize(
    "uri",
    [
        "/outside/artifact.json",
        "C" + r":\outside\artifact.json",
        "C" + r":outside\artifact.json",
        r"\outside\artifact.json",
        r"\\server\share\artifact.json",
    ],
)
def test_artifact_uri_rejects_host_and_windows_absolute_forms(
    runner_and_connection,
    uri,
):
    _, runner = runner_and_connection
    with pytest.raises(ArtifactIntegrityError, match="absolute checkpoint"):
        runner.resolve_artifact_uri(uri)


@pytest.mark.parametrize(
    "uri",
    [
        "NUL",
        "nul.json",
        "CON",
        "prn.txt",
        "AUX",
        "CLOCK$",
        "COM1",
        "lpt9.log",
        "COM¹.txt",
        "LPT³",
        "CONIN$",
        "CONOUT$",
        "artifacts/file.json:stream",
        "artifacts/NUL /result.json",
        "artifacts/trailing-dot./result.json",
    ],
)
def test_artifact_uri_rejects_windows_devices_aliases_and_ads(
    runner_and_connection,
    uri,
):
    _, runner = runner_and_connection
    with pytest.raises(ArtifactIntegrityError, match="unsafe Windows component"):
        runner.resolve_artifact_uri(uri)


def test_artifact_uri_rejects_relative_traversal(runner_and_connection):
    _, runner = runner_and_connection
    with pytest.raises(ArtifactIntegrityError, match="escapes workdir"):
        runner.resolve_artifact_uri("../outside/artifact.json")


def test_relative_artifacts_survive_workdir_move_and_absolute_uri_is_rejected(
    tmp_path: Path,
):
    database = tmp_path / "control.db"
    workdir = tmp_path / "original-work"
    conn = db.connect(database)
    try:
        runner = PipelineRunner(conn, workdir, owner="portable-test")
        job_id, _ = runner.register(source_payload("portable-source"))
        assert runner.run(job_id)["status"] == "published"
        artifacts = conn.execute(
            "SELECT uri FROM artifacts WHERE job_id=?", (job_id,)
        ).fetchall()
        assert all(not Path(row["uri"]).is_absolute() for row in artifacts)

        moved = tmp_path / "moved work с пробелом"
        workdir.rename(moved)
        moved_runner = PipelineRunner(conn, moved, owner="portable-test")
        assert moved_runner.reprocess(job_id, "transform")["status"] == "published"

        ingest = db.latest_artifact(conn, job_id, "ingest")
        absolute_ingest = moved_runner.resolve_artifact_uri(ingest["uri"])
        conn.execute(
            "UPDATE artifacts SET uri=? WHERE artifact_id=?",
            (str(absolute_ingest), ingest["artifact_id"]),
        )
        conn.commit()
        blocked = moved_runner.reprocess(job_id, "transform")
        assert blocked["status"] == "failed"
        assert "absolute checkpoint URIs are not supported" in blocked["error"]
    finally:
        conn.close()


def test_cli_reprocess_requires_and_uses_explicit_stage(
    runner_and_connection, tmp_path: Path, capsys
):
    conn, runner = runner_and_connection
    job_id, _ = runner.register(source_payload("cli-reprocess"))
    assert runner.run(job_id)["status"] == "published"
    database = Path(conn.execute("PRAGMA database_list").fetchone()[2])
    capsys.readouterr()

    code = main(
        [
            "reprocess",
            str(job_id),
            "--from-stage",
            "validate",
            "--db",
            str(database),
            "--workdir",
            str(runner.workdir),
        ]
    )
    result = json.loads(capsys.readouterr().out)

    assert code == 0
    assert result["status"] == "published"
    assert result["executed"] == ["validate", "publish"]


def test_concurrent_duplicate_player_match_publish_has_one_winner(tmp_path: Path):
    database = tmp_path / "control.db"
    setup = db.connect(database)
    try:
        registrar = PipelineRunner(setup, tmp_path / "work", owner="registrar")
        first_id, _ = registrar.register(source_payload("grain-race-a"))
        second_id, _ = registrar.register(source_payload("grain-race-b"))
    finally:
        setup.close()

    barrier = threading.Barrier(2)
    results: dict[str, dict] = {}

    def publish(job_id: int, worker_name: str) -> None:
        conn = db.connect(database)
        try:
            runner = PipelineRunner(
                conn, tmp_path / "work", owner=worker_name, lease_seconds=10
            )
            original_publish = runner.handlers["publish"]

            def racing_publish(job, claim):
                output = original_publish(job, claim)
                barrier.wait(timeout=5)
                return output

            runner.handlers["publish"] = racing_publish
            results[worker_name] = runner.run(job_id)
        finally:
            conn.close()

    threads = [
        threading.Thread(target=publish, args=(first_id, "grain-worker-a")),
        threading.Thread(target=publish, args=(second_id, "grain-worker-b")),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)

    assert all(not thread.is_alive() for thread in threads)
    assert sorted(result["status"] for result in results.values()) == [
        "failed",
        "published",
    ]
    failed = next(result for result in results.values() if result["status"] == "failed")
    assert failed["failed_stage"] == "publish"
    assert "ServingGrainConflict" in failed["error"]
    assert "already published by job" in failed["error"]

    check = db.connect(database)
    try:
        assert check.execute("SELECT COUNT(*) FROM mart_match_performance").fetchone()[0] == 1
        assert len(db.pending_outbox(check)) == 1
        failed_job = db.get_job(check, failed["job_id"])
        assert failed_job["current_stage"] is None
        failed_publish = next(
            run
            for run in db.list_stage_runs(check, failed["job_id"])
            if run["stage"] == "publish"
        )
        receipt = json.loads(failed_publish["receipt_json"])
        assert "already published by job" in receipt["grain_conflict"]
    finally:
        check.close()


def test_grain_index_upgrade_allows_multiple_legacy_placeholders(tmp_path: Path):
    database = tmp_path / "legacy-v3.db"
    legacy = sqlite3.connect(database)
    legacy.row_factory = sqlite3.Row
    legacy.execute("PRAGMA foreign_keys=ON")
    for version in range(1, 4):
        legacy.executescript(
            "BEGIN IMMEDIATE;\n"
            + db.MIGRATIONS[version]
            + f"\nPRAGMA user_version={version};\nCOMMIT;"
        )
    stamp = db.utc_now()
    for ordinal in (1, 2):
        cursor = legacy.execute(
            """
            INSERT INTO pipeline_jobs(
              source_key,payload_json,payload_sha256,source_version,
              lifecycle_state,created_at,updated_at
            ) VALUES(?,?,?,?,?,?,?)
            """,
            (
                f"legacy-source-{ordinal}",
                "{}",
                f"legacy-sha-{ordinal}",
                1,
                "published",
                stamp,
                stamp,
            ),
        )
        legacy.execute(
            """
            INSERT INTO mart_match_performance(
              job_id,source_key,player,map_name,event_count,round_count,kills,
              headshots,artifact_sha256,published_at,source_version,match_id,
              player_id,played_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                int(cursor.lastrowid),
                f"legacy-source-{ordinal}",
                f"legacy-player-{ordinal}",
                "de_mirage",
                1,
                1,
                1,
                0,
                f"legacy-artifact-{ordinal}",
                stamp,
                1,
                "legacy-unknown",
                "legacy-unknown",
                "1970-01-01T00:00:00+00:00",
            ),
        )
    legacy.commit()
    legacy.close()

    upgraded = db.connect(database)
    try:
        assert upgraded.execute("PRAGMA user_version").fetchone()[0] == db.SCHEMA_VERSION
        assert upgraded.execute(
            "SELECT COUNT(*) FROM mart_match_performance"
        ).fetchone()[0] == 2
        index_sql = upgraded.execute(
            "SELECT sql FROM sqlite_master WHERE name='uq_mart_player_match_grain'"
        ).fetchone()[0]
        assert "WHERE NOT" in index_sql
        job_ids = [
            row[0]
            for row in upgraded.execute(
                "SELECT job_id FROM mart_match_performance ORDER BY job_id"
            ).fetchall()
        ]
        upgraded.execute(
            """
            UPDATE mart_match_performance
            SET match_id='real-match',player_id='real-player'
            WHERE job_id=?
            """,
            (job_ids[0],),
        )
        with pytest.raises(sqlite3.IntegrityError, match="UNIQUE constraint failed"):
            upgraded.execute(
                """
                UPDATE mart_match_performance
                SET match_id='real-match',player_id='real-player'
                WHERE job_id=?
                """,
                (job_ids[1],),
            )
    finally:
        upgraded.close()
