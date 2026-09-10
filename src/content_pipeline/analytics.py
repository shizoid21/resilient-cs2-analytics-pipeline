"""Serving-layer queries and stable CSV contracts for analytics tools.

SQL lives in :mod:`content_pipeline.sql` and is loaded as package data. Keeping
queries out of this module makes the files useful both to the runtime and to a
reviewer who wants to inspect the analytical model directly.
"""

from __future__ import annotations

import csv
import unicodedata
from dataclasses import dataclass
from importlib import resources
from pathlib import Path


@dataclass(frozen=True)
class MartSpec:
    """One exported dataset and its public, order-stable CSV contract."""

    sql_name: str
    columns: tuple[str, ...]


MARTS: dict[str, MartSpec] = {
    "dim_date": MartSpec(
        "dim_date.sql",
        (
            "date_key",
            "calendar_date",
            "year_number",
            "quarter_number",
            "month_number",
            "month_name",
            "iso_week_year",
            "week_number_monday",
            "iso_year_week",
            "day_of_week_number",
            "day_name",
        ),
    ),
    "dim_player": MartSpec(
        "dim_player.sql",
        ("player_id", "player_name", "first_played_at", "last_played_at"),
    ),
    "dim_map": MartSpec(
        "dim_map.sql",
        ("map_key", "map_name", "published_player_matches"),
    ),
    "fact_content_performance": MartSpec(
        "fact_content_performance.sql",
        (
            "job_id",
            "source_key",
            "source_version",
            "match_id",
            "player_id",
            "map_key",
            "played_date_key",
            "played_at",
            "event_count",
            "round_count",
            "kills",
            "headshots",
            "kills_per_round",
            "headshot_pct",
            "artifact_sha256",
            "published_at",
        ),
    ),
    "fact_pipeline_stage_attempt": MartSpec(
        "fact_pipeline_stage_attempt.sql",
        (
            "job_id",
            "source_key",
            "source_version",
            "stage",
            "attempt",
            "attempt_cause",
            "status",
            "failure_kind",
            "is_initial",
            "is_retry",
            "is_reprocess",
            "is_source_revision",
            "is_reclaim",
            "is_legacy",
            "is_failed",
            "is_abandoned",
            "is_invalidated",
            "row_count",
            "duration_seconds",
            "started_date_key",
            "started_at",
            "finished_at",
            "pipeline_fingerprint",
            "cache_key",
            "invalidated_at",
            "invalidation_reason",
        ),
    ),
    "content_performance": MartSpec(
        "content_performance.sql",
        (
            "source_key",
            "source_version",
            "match_id",
            "player_id",
            "player",
            "map_name",
            "played_at",
            "event_count",
            "round_count",
            "kills",
            "headshots",
            "kills_per_round",
            "headshot_pct",
            "published_at",
        ),
    ),
    "pipeline_health": MartSpec(
        "pipeline_health.sql",
        (
            "job_id",
            "source_key",
            "source_version",
            "lifecycle_state",
            "execution_state",
            "failed_stage",
            "failure_kind",
            "stage_attempts",
            "initial_attempts",
            "retry_attempts",
            "successful_active_retry_attempts",
            "recovered_via_retry",
            "reprocess_attempts",
            "source_revision_attempts",
            "reclaim_attempts",
            "legacy_attempts",
            "failed_attempts",
            "abandoned_attempts",
            "invalidated_attempts",
            "observed_stage_seconds",
            "created_at",
            "updated_at",
            "published_at",
        ),
    ),
    "pipeline_daily_summary": MartSpec(
        "pipeline_daily_summary.sql",
        (
            "date_key",
            "jobs_registered",
            "jobs_published",
            "jobs_failed",
            "jobs_dq_blocked",
            "jobs_other_failed",
            "publish_rate_pct",
            "stage_attempts",
            "initial_attempts",
            "retry_attempts",
            "reprocess_attempts",
            "source_revision_attempts",
            "reclaim_attempts",
            "legacy_attempts",
            "failed_attempts",
            "abandoned_attempts",
        ),
    ),
    "stage_reliability": MartSpec(
        "stage_reliability.sql",
        (
            "stage",
            "stage_order",
            "attempts",
            "succeeded_attempts",
            "failed_attempts",
            "abandoned_attempts",
            "initial_attempts",
            "retry_attempts",
            "reprocess_attempts",
            "source_revision_attempts",
            "reclaim_attempts",
            "legacy_attempts",
            "invalidated_attempts",
            "failure_rate_pct",
            "abandonment_rate_pct",
            "retry_rate_pct",
            "reclaim_rate_pct",
            "average_duration_seconds",
            "p95_duration_seconds",
        ),
    ),
}


def load_sql(name: str) -> str:
    """Load a canonical query from packaged resources."""

    if Path(name).name != name or not name.endswith(".sql"):
        raise ValueError(f"invalid SQL resource name: {name!r}")
    return (
        resources.files("content_pipeline")
        .joinpath("sql", name)
        .read_text(encoding="utf-8")
    )


def _rows(conn, spec: MartSpec) -> list[dict]:
    cursor = conn.execute(load_sql(spec.sql_name))
    actual = tuple(column[0] for column in cursor.description or ())
    if actual != spec.columns:
        raise RuntimeError(
            f"{spec.sql_name} returned {actual!r}; expected {spec.columns!r}"
        )
    return [dict(row) for row in cursor.fetchall()]


def query_mart(conn, name: str) -> list[dict]:
    """Return one named mart while enforcing its declared grain contract."""

    try:
        spec = MARTS[name]
    except KeyError as exc:
        raise ValueError(f"unknown mart: {name!r}") from exc
    return _rows(conn, spec)


def materialize_marts(
    conn,
    names: tuple[str, ...] | None = None,
) -> dict[str, list[dict]]:
    """Read several marts from one SQLite snapshot.

    SQLite does not start a read transaction for a lone ``SELECT`` in the
    default Python connection mode.  Without the explicit savepoint, a concurrent
    publisher could therefore make dimensions and facts describe different
    database states.  Rows are copied in the snapshot and filesystem work is
    deliberately left until after it is released.
    """

    requested = tuple(MARTS) if names is None else names
    unknown = [name for name in requested if name not in MARTS]
    if unknown:
        raise ValueError(f"unknown mart: {unknown[0]!r}")

    conn.execute("SAVEPOINT analytics_read_snapshot")
    try:
        snapshot = {name: _rows(conn, MARTS[name]) for name in requested}
        conn.execute("RELEASE SAVEPOINT analytics_read_snapshot")
        return snapshot
    except BaseException:
        conn.execute("ROLLBACK TO SAVEPOINT analytics_read_snapshot")
        conn.execute("RELEASE SAVEPOINT analytics_read_snapshot")
        raise


def content_performance(conn) -> list[dict]:
    """Backward-compatible player-match serving view."""

    return query_mart(conn, "content_performance")


def pipeline_health(conn) -> list[dict]:
    """Backward-compatible one-row-per-job operational view."""

    return query_mart(conn, "pipeline_health")


def _spreadsheet_safe_cell(value):
    """Keep source-controlled text inert in formula-capable CSV readers."""

    if isinstance(value, str):
        first_visible = next(
            (
                character
                for character in value
                if not character.isspace()
                and not unicodedata.category(character).startswith("C")
            ),
            "",
        )
        if first_visible in {"=", "+", "-", "@"}:
            return "'" + value
    return value


def _write_csv(path: Path, rows: list[dict], columns: tuple[str, ...]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns, extrasaction="raise")
        writer.writeheader()
        writer.writerows(
            {key: _spreadsheet_safe_cell(value) for key, value in row.items()}
            for row in rows
        )


def export_marts(conn, output_dir: str | Path) -> dict[str, Path]:
    """Export all facts, dimensions and serving aggregates as UTF-8 CSV.

    Headers are written even for an empty database. BI refreshes therefore see
    a stable schema rather than a zero-byte file whose shape depends on data.
    """

    snapshot = materialize_marts(conn)
    root = Path(output_dir)
    outputs: dict[str, Path] = {}
    for name, spec in MARTS.items():
        path = root / f"{name}.csv"
        _write_csv(path, snapshot[name], spec.columns)
        outputs[name] = path
    return outputs
