import csv
from pathlib import Path
from xml.etree import ElementTree

import pytest

from content_pipeline import analytics, db
from content_pipeline.dashboard import _weekly_cohort_windows, render_dashboard
from content_pipeline.pipeline import PipelineRunner
from content_pipeline.showcase import generate_payloads


def test_empty_exports_keep_every_declared_csv_header(tmp_path: Path):
    conn = db.connect(tmp_path / "control.db")
    try:
        outputs = analytics.export_marts(conn, tmp_path / "marts")
    finally:
        conn.close()

    assert set(outputs) == set(analytics.MARTS)
    for name, path in outputs.items():
        with path.open(encoding="utf-8-sig", newline="") as stream:
            rows = list(csv.reader(stream))
        assert rows == [list(analytics.MARTS[name].columns)]


def test_export_marts_materializes_one_snapshot_during_concurrent_publish(
    tmp_path: Path,
    monkeypatch,
):
    database = tmp_path / "control.db"
    setup = db.connect(database)
    try:
        items = list(generate_payloads(2, seed=23))
        setup_runner = PipelineRunner(setup, tmp_path / "setup-work", owner="setup")
        first_job, _ = setup_runner.register(items[0])
        assert setup_runner.run(first_job)["status"] == "published"
        second_job, _ = setup_runner.register(items[1])
    finally:
        setup.close()

    reader = db.connect(database)
    writer = db.connect(database)
    try:
        publishing_runner = PipelineRunner(
            writer,
            tmp_path / "writer",
            owner="concurrent-publisher",
        )
        original_rows = analytics._rows
        published_between_reads = False

        def interleaved_rows(conn, spec):
            nonlocal published_between_reads
            rows = original_rows(conn, spec)
            if spec.sql_name == "dim_player.sql" and not published_between_reads:
                published_between_reads = True
                assert publishing_runner.run(second_job)["status"] == "published"
            return rows

        monkeypatch.setattr(analytics, "_rows", interleaved_rows)
        outputs = analytics.export_marts(reader, tmp_path / "marts")

        with outputs["dim_player"].open(
            encoding="utf-8-sig", newline=""
        ) as stream:
            player_ids = {row["player_id"] for row in csv.DictReader(stream)}
        with outputs["fact_content_performance"].open(
            encoding="utf-8-sig", newline=""
        ) as stream:
            fact_player_ids = {
                row["player_id"] for row in csv.DictReader(stream)
            }

        assert published_between_reads
        assert player_ids == {items[0]["player_id"]}
        assert fact_player_ids == player_ids
        assert len(analytics.query_mart(writer, "fact_content_performance")) == 2
    finally:
        reader.close()
        writer.close()


def test_packaged_sql_is_the_executable_source_of_truth():
    for spec in analytics.MARTS.values():
        sql = analytics.load_sql(spec.sql_name)
        assert "SELECT" in sql.upper()
        assert "Grain:" in sql

    with pytest.raises(ValueError, match="invalid SQL resource"):
        analytics.load_sql("../outside.sql")


def test_csv_exports_neutralize_spreadsheet_formula_prefixes(tmp_path: Path):
    assert analytics._spreadsheet_safe_cell("\x00=1").startswith("'")
    assert analytics._spreadsheet_safe_cell("\u200b@value").startswith("'")
    assert analytics._spreadsheet_safe_cell(-1) == -1

    conn = db.connect(tmp_path / "control.db")
    try:
        runner = PipelineRunner(conn, tmp_path / "work", owner="csv-safety")
        item = next(generate_payloads(1, seed=31))
        item.update(
            {
                "source_key": "=source-formula",
                "match_id": "=WEBSERVICE(\"https://invalid.example\")",
                "player_id": "\t@player-formula",
                "player": " +player-formula",
                "map": "\r-formula-map",
            }
        )
        job_id, _ = runner.register(item)
        assert runner.run(job_id)["status"] == "published"
        outputs = analytics.export_marts(conn, tmp_path / "marts")
    finally:
        conn.close()

    with outputs["content_performance"].open(
        encoding="utf-8-sig", newline=""
    ) as stream:
        row = next(csv.DictReader(stream))
    assert row["source_key"].startswith("'=")
    assert row["match_id"].startswith("'=")
    assert row["player_id"].startswith("'@")
    assert row["player"].startswith("'+")
    assert row["map_name"].startswith("'-")

    for path in outputs.values():
        with path.open(encoding="utf-8-sig", newline="") as stream:
            for exported in csv.DictReader(stream):
                for value in exported.values():
                    assert not (value or "").lstrip().startswith(
                        ("=", "+", "-", "@")
                    )


def test_star_schema_uses_true_rounds_and_exposes_lineage(tmp_path: Path):
    conn = db.connect(tmp_path / "control.db")
    try:
        runner = PipelineRunner(conn, tmp_path / "work", owner="analytics-test")
        item = next(generate_payloads(1, seed=7))
        item["match_round_count"] = 24
        item["events"] = [
            {"event_id": "e1", "round": 3, "type": "kill", "headshot": True},
            {"event_id": "e2", "round": 11, "type": "kill", "headshot": False},
        ]
        job_id, _ = runner.register(item)
        assert runner.run(job_id)["status"] == "published"

        fact = analytics.query_mart(conn, "fact_content_performance")
        assert len(fact) == 1
        assert fact[0]["round_count"] == 24
        assert fact[0]["kills_per_round"] == pytest.approx(0.083)
        assert fact[0]["artifact_sha256"]
        assert analytics.query_mart(conn, "dim_player")[0]["player_id"] == item["player_id"]
        assert analytics.query_mart(conn, "dim_map")[0]["map_key"] == item["map"]
        assert analytics.query_mart(conn, "dim_date")
        attempts = analytics.query_mart(conn, "fact_pipeline_stage_attempt")
        assert len(attempts) == 4
        assert all(row["pipeline_fingerprint"] for row in attempts)
    finally:
        conn.close()


def test_dax_uses_weighted_ratios_not_average_of_averages():
    dax_path = Path(__file__).parents[1] / "bi" / "measures.dax"
    dax = dax_path.read_text(encoding="utf-8")
    assert "Weighted Kills per Round" in dax
    assert "SUM(fact_content_performance[kills])" in dax
    assert "SUM(fact_content_performance[round_count])" in dax
    assert "AVERAGE(content_performance[kills_per_round])" not in dax
    assert 'pipeline_health[failure_kind] = "data_quality"' in dax
    assert 'pipeline_health[failed_stage] = "validate"' not in dax
    assert "NearestRank = CEILING(0.95 * CompletedCount, 1)" in dax
    assert "TOPN(" in dax
    assert "PERCENTILEX.INC" not in dax


def test_dim_date_uses_iso_monday_week_numbers_at_year_boundaries(tmp_path: Path):
    conn = db.connect(tmp_path / "control.db")
    try:
        runner = PipelineRunner(conn, tmp_path / "work", owner="date-test")
        for index, played_at in enumerate(
            ("2024-01-01T12:00:00Z", "2024-12-31T12:00:00Z"),
            start=1,
        ):
            item = next(generate_payloads(1, seed=40 + index))
            item.update(
                {
                    "source_key": f"iso-week-{index}",
                    "match_id": f"iso-week-match-{index}",
                    "player_id": f"iso-week-player-{index}",
                    "played_at": played_at,
                }
            )
            job_id, _ = runner.register(item)
            assert runner.run(job_id)["status"] == "published"

        dates = {
            row["date_key"]: (
                row["year_number"],
                row["iso_week_year"],
                row["week_number_monday"],
                row["iso_year_week"],
            )
            for row in analytics.query_mart(conn, "dim_date")
        }
        assert dates["2024-01-01"] == (2024, 2024, "01", "2024-W01")
        assert dates["2024-12-31"] == (2024, 2025, "01", "2025-W01")
    finally:
        conn.close()


def test_dashboard_calendar_weeks_do_not_merge_sparse_dates():
    rows = [
        {
            "date_key": "2026-01-01",
            "jobs_registered": 2,
            "jobs_published": 1,
            "jobs_dq_blocked": 1,
            "jobs_other_failed": 0,
        },
        {
            "date_key": "2026-01-08",
            "jobs_registered": 3,
            "jobs_published": 3,
            "jobs_dq_blocked": 0,
            "jobs_other_failed": 0,
        },
    ]

    windows = _weekly_cohort_windows(rows)

    assert [window["label"] for window in windows] == ["12-29", "01-05"]
    assert [window["registered"] for window in windows] == [2, 3]


def test_daily_summary_separates_dq_blocks_from_other_terminal_failures(tmp_path: Path):
    conn = db.connect(tmp_path / "control.db")
    try:
        runner = PipelineRunner(conn, tmp_path / "work", owner="failure-semantics")

        invalid = next(generate_payloads(1, seed=11))
        invalid["source_key"] = "dq-blocked"
        invalid["match_id"] = "dq-blocked"
        invalid["events"] = []
        dq_job, _ = runner.register(invalid)
        assert runner.run(dq_job)["failed_stage"] == "validate"

        ingest_failure = next(generate_payloads(1, seed=12))
        ingest_failure["source_key"] = "ingest-failure"
        ingest_failure["match_id"] = "ingest-failure"
        failed_job, _ = runner.register(ingest_failure)

        def fail_ingest(job, claim):
            raise RuntimeError("synthetic infrastructure failure")

        runner.handlers["ingest"] = fail_ingest
        ingest_result = runner.run(failed_job)
        assert ingest_result["failed_stage"] == "ingest"
        assert ingest_result["failure_kind"] == "execution"

        validate_failure = next(generate_payloads(1, seed=13))
        validate_failure["source_key"] = "validator-crash"
        validate_failure["match_id"] = "validator-crash"
        crash_job, _ = runner.register(validate_failure)
        crash_runner = PipelineRunner(
            conn, tmp_path / "work", owner="validator-crash-worker"
        )

        def crash_validator(job, claim):
            raise RuntimeError("validator service crashed")

        crash_runner.handlers["validate"] = crash_validator
        crash_result = crash_runner.run(crash_job)
        assert crash_result["failed_stage"] == "validate"
        assert crash_result["failure_kind"] == "execution"

        summary = analytics.query_mart(conn, "pipeline_daily_summary")
        assert len(summary) == 1
        assert summary[0]["jobs_failed"] == 3
        assert summary[0]["jobs_dq_blocked"] == 1
        assert summary[0]["jobs_other_failed"] == 2

        health = {
            row["source_key"]: row
            for row in analytics.query_mart(conn, "pipeline_health")
        }
        assert health["dq-blocked"]["failure_kind"] == "data_quality"
        assert health["validator-crash"]["failure_kind"] == "execution"
        crash_attempt = next(
            row
            for row in analytics.query_mart(conn, "fact_pipeline_stage_attempt")
            if row["job_id"] == crash_job and row["stage"] == "validate"
        )
        assert crash_attempt["failure_kind"] == "execution"

        dashboard = render_dashboard(
            conn, tmp_path / "failure-semantics.svg", seed=0, requested_jobs=3
        )
        texts = [
            element.text or ""
            for element in ElementTree.parse(dashboard).getroot().iter()
            if element.tag.endswith("text")
        ]
        dq_label = texts.index("BLOCKED BY DQ")
        assert texts[dq_label + 1] == "1"
        assert "other failed" in texts
    finally:
        conn.close()
