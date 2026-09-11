import csv
import hashlib
import json
import re
from pathlib import Path

import pytest

from content_pipeline import analytics, db
from content_pipeline.showcase import build_showcase, generate_payloads


REVIEWED_DASHBOARD_SHA256 = (
    "85959bb5ac4c41535eb7c47e7d84c3fafaf3ef37afade87c7d9d633d400428bc"
)


def test_payload_generator_is_deterministic_and_contract_complete():
    first = list(generate_payloads(3, seed=42))
    second = list(generate_payloads(3, seed=42))

    assert first == second
    assert first != list(generate_payloads(3, seed=43))
    for item in first:
        assert item["source_version"] == 1
        assert item["match_id"] in item["source_key"]
        assert item["player_id"] in item["source_key"]
        assert item["played_at"].endswith("+00:00")
        assert item["match_round_count"] > 0
        assert all(
            event["round"] <= item["match_round_count"] for event in item["events"]
        )


def test_showcase_exercises_success_failure_retry_and_lease_recovery(tmp_path: Path):
    result = build_showcase(tmp_path / "showcase", count=130, seed=42)

    assert result.jobs == 130
    assert result.published_jobs == 120
    assert result.dq_failed_jobs == 10
    assert result.recovered_jobs == 7
    assert result.abandoned_attempts == 4
    assert len(result.csv_marts) == 9

    conn = db.connect(result.database)
    try:
        published = conn.execute(
            "SELECT COUNT(*) FROM pipeline_jobs WHERE lifecycle_state='published'"
        ).fetchone()[0]
        outbox = conn.execute(
            "SELECT COUNT(*) FROM outbox_events WHERE invalidated_at IS NULL"
        ).fetchone()[0]
        assert outbox == published == 120
        assert conn.execute(
            "SELECT COUNT(*) FROM stage_runs WHERE status='failed'"
        ).fetchone()[0] == 17
        assert dict(
            conn.execute(
                """
                SELECT failure_kind,COUNT(*)
                FROM stage_runs
                WHERE status='failed'
                GROUP BY failure_kind
                """
            ).fetchall()
        ) == {"data_quality": 10, "execution": 7}
        assert conn.execute(
            """
            SELECT COUNT(*) FROM pipeline_jobs
            WHERE lifecycle_state='failed' AND failure_kind='data_quality'
            """
        ).fetchone()[0] == 10
        assert sum(
            int(row["recovered_via_retry"])
            for row in analytics.query_mart(conn, "pipeline_health")
        ) == 7
        assert conn.execute(
            "SELECT COUNT(*) FROM stage_runs WHERE status='abandoned'"
        ).fetchone()[0] == 4
        attempts = conn.execute(
            """
            SELECT stage,input_sha256,code_fingerprint,config_fingerprint,
                   schema_fingerprint,pipeline_fingerprint,cache_key
            FROM stage_runs
            """
        ).fetchall()
        identity_fields = (
            "code_fingerprint",
            "config_fingerprint",
            "schema_fingerprint",
            "pipeline_fingerprint",
            "cache_key",
        )
        assert attempts
        assert all(
            re.fullmatch(r"[0-9a-f]{64}", str(row[field]))
            for row in attempts
            for field in identity_fields
        )
        assert all(
            row[field] != "legacy"
            for row in attempts
            for field in identity_fields
        )
        assert all(
            row["cache_key"]
            == db.sha256_text(
                db.canonical_json(
                    {
                        "stage": row["stage"],
                        "input_sha256": row["input_sha256"],
                        "pipeline_fingerprint": row["pipeline_fingerprint"],
                    }
                )
            )
            for row in attempts
        )
    finally:
        conn.close()

    dashboard = Path(result.dashboard).read_text(encoding="utf-8")
    assert "Synthetic pipeline observability dashboard" in dashboard
    assert "NO PRODUCTION DATA" in dashboard
    assert "120 / 130" in dashboard
    assert "p95" in dashboard

    manifest = json.loads(
        (Path(result.output_dir) / "showcase-manifest.json").read_text(
            encoding="utf-8"
        )
    )
    assert manifest["jobs"] == 130
    assert manifest["published_jobs"] == 120
    assert manifest["seed"] == 42

    second = build_showcase(tmp_path / "showcase", count=130, seed=42)
    assert second == result

    with pytest.raises(FileExistsError, match="different parameters"):
        build_showcase(tmp_path / "showcase", count=130, seed=43)

    for filename in result.csv_marts:
        with (Path(result.output_dir) / "marts" / filename).open(
            encoding="utf-8-sig", newline=""
        ) as stream:
            assert next(csv.reader(stream))


def test_reviewed_dashboard_matches_generator_bytes_and_sha256(tmp_path: Path):
    result = build_showcase(tmp_path / "showcase", count=1000, seed=42)
    generated = Path(result.dashboard).read_bytes()
    reviewed = (
        Path(__file__).resolve().parents[1]
        / "docs"
        / "assets"
        / "pipeline-dashboard.svg"
    ).read_bytes()

    assert generated == reviewed
    assert hashlib.sha256(generated).hexdigest() == REVIEWED_DASHBOARD_SHA256
    assert hashlib.sha256(reviewed).hexdigest() == REVIEWED_DASHBOARD_SHA256
