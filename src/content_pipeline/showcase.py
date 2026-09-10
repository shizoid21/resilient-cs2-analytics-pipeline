"""Build a deterministic, offline portfolio dataset and its BI dashboard.

The workload deliberately includes clean publications, blocking DQ failures,
controlled retries and reclaimed leases.  It is generated locally and contains
no FACEIT identifiers, production payloads or credentials.
"""

from __future__ import annotations

import argparse
import json
import random
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator

from . import analytics, db
from .dashboard import render_dashboard
from .pipeline import PipelineRunner


PLAYERS = tuple(f"synthetic-player-{index:02d}" for index in range(1, 17))
MAPS = (
    "de_ancient",
    "de_anubis",
    "de_dust2",
    "de_inferno",
    "de_mirage",
    "de_nuke",
    "de_vertigo",
)
STAGE_BASE_SECONDS = {
    "ingest": 0.35,
    "transform": 1.75,
    "validate": 0.55,
    "publish": 0.80,
}


@dataclass(frozen=True)
class ShowcaseResult:
    output_dir: str
    database: str
    input_json: str
    dashboard: str
    seed: int
    jobs: int
    published_jobs: int
    dq_failed_jobs: int
    recovered_jobs: int
    abandoned_attempts: int
    csv_marts: tuple[str, ...]


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def generate_payloads(count: int, seed: int) -> Iterator[dict]:
    """Yield deterministic synthetic player-match payloads.

    Every thirteenth payload intentionally contains no events.  It is a valid
    transport record but fails the downstream completeness gate, demonstrating
    fail-closed publication without inventing a malformed API response.
    """

    if count < 1:
        raise ValueError("count must be positive")
    epoch = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    for number in range(1, count + 1):
        rng = random.Random(seed * 1_000_003 + number)
        player_id = PLAYERS[(number - 1) % len(PLAYERS)]
        match_id = f"synthetic-match-{number:05d}"
        match_round_count = 16 + rng.randrange(15)
        played_at = epoch + timedelta(
            days=(number - 1) % 90,
            hours=(number * 7) % 12,
            minutes=(number * 11) % 60,
        )
        events: list[dict] = []
        if number % 13:
            kills = max(4, min(34, int(rng.gauss(18.5, 5.2))))
            assists = rng.randrange(2, 10)
            deaths = max(3, min(match_round_count, int(rng.gauss(16, 4))))
            ordinal = 0
            for event_type, amount in (
                ("kill", kills),
                ("assist", assists),
                ("death", deaths),
            ):
                for _ in range(amount):
                    ordinal += 1
                    events.append(
                        {
                            "event_id": f"{match_id}-event-{ordinal:03d}",
                            "round": rng.randint(1, match_round_count),
                            "type": event_type,
                            "headshot": event_type == "kill" and rng.random() < 0.54,
                        }
                    )
            events.sort(key=lambda event: (event["round"], event["event_id"]))
        yield {
            "source_key": f"{match_id}:{player_id}",
            "source_version": 1,
            "match_id": match_id,
            "player_id": player_id,
            "player": player_id.replace("synthetic-", "").replace("-", " ").title(),
            "map": MAPS[(number + seed) % len(MAPS)],
            "played_at": _iso(played_at),
            "match_round_count": match_round_count,
            "events": events,
        }


def _table_exists(conn, table: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone() is not None


def _retime_job(conn, job_id: int, number: int, played_at: str) -> None:
    """Spread synthetic operational timestamps over ninety cohort days."""

    base = datetime.fromisoformat(played_at) + timedelta(minutes=3)
    cursor_time = base
    runs = conn.execute(
        "SELECT rowid,stage,attempt,status FROM stage_runs WHERE job_id=? ORDER BY rowid",
        (job_id,),
    ).fetchall()
    final_time = base
    for ordinal, run in enumerate(runs, start=1):
        stage = str(run["stage"])
        attempt = int(run["attempt"])
        jitter = ((number * 19 + ordinal * 7 + attempt * 3) % 23) / 10
        duration = STAGE_BASE_SECONDS[stage] + jitter
        if run["status"] == "abandoned":
            duration += 9.0
        started_at = cursor_time
        finished_at = started_at + timedelta(seconds=duration)
        conn.execute(
            "UPDATE stage_runs SET started_at=?,finished_at=? WHERE rowid=?",
            (_iso(started_at), _iso(finished_at), int(run["rowid"])),
        )
        cursor_time = finished_at + timedelta(milliseconds=80)
        final_time = finished_at

    lifecycle = conn.execute(
        "SELECT lifecycle_state FROM pipeline_jobs WHERE job_id=?", (job_id,)
    ).fetchone()[0]
    published_at = _iso(final_time) if lifecycle == "published" else None
    conn.execute(
        """
        UPDATE pipeline_jobs
        SET created_at=?,updated_at=?,published_at=?
        WHERE job_id=?
        """,
        (_iso(base), _iso(final_time), published_at, job_id),
    )
    conn.execute(
        "UPDATE artifacts SET created_at=? WHERE job_id=?",
        (_iso(final_time), job_id),
    )
    conn.execute(
        "UPDATE mart_match_performance SET published_at=? WHERE job_id=?",
        (published_at, job_id),
    )
    conn.execute(
        "UPDATE outbox_events SET created_at=? WHERE job_id=?",
        (_iso(final_time), job_id),
    )
    if _table_exists(conn, "source_revisions"):
        conn.execute(
            "UPDATE source_revisions SET registered_at=? WHERE job_id=?",
            (_iso(base), job_id),
        )
    conn.commit()


def _expired_ingest_attempt(conn, runner: PipelineRunner, job_id: int) -> None:
    job = db.get_job(conn, job_id)
    claim = db.claim_stage(
        conn,
        job_id,
        "ingest",
        "expired-synthetic-worker",
        str(job["payload_sha256"]),
        expected_job_version=int(job["version"]),
        expected_source_version=int(job["source_version"]),
        lease_seconds=0.001,
        fingerprints=runner.fingerprints,
    )
    if claim is None:
        raise RuntimeError(f"could not create synthetic expired lease for job {job_id}")
    time.sleep(0.005)


def _run_with_transient_transform_failure(
    runner: PipelineRunner, job_id: int
) -> None:
    original = runner.handlers["transform"]
    failed_once = False

    def fail_once(job, claim):
        nonlocal failed_once
        if not failed_once:
            failed_once = True
            raise RuntimeError("synthetic transient transform failure")
        return original(job, claim)

    runner.handlers["transform"] = fail_once
    try:
        first = runner.run(job_id)
    finally:
        runner.handlers["transform"] = original
    if first.get("status") != "failed" or first.get("failed_stage") != "transform":
        raise RuntimeError(f"transient scenario did not fail at transform: {first}")
    resumed = runner.retry(job_id)
    if resumed.get("status") != "published":
        raise RuntimeError(f"transient scenario did not recover: {resumed}")


def _materialize_outputs(
    conn,
    root: Path,
    input_path: Path,
    *,
    count: int,
    seed: int,
) -> ShowcaseResult:
    csv_paths = analytics.export_marts(conn, root / "marts")
    dashboard = render_dashboard(
        conn,
        root / "dashboard.svg",
        seed=seed,
        requested_jobs=count,
    )
    health = analytics.pipeline_health(conn)
    return ShowcaseResult(
        output_dir=str(root),
        database=str(root / "showcase.db"),
        input_json=str(input_path),
        dashboard=str(dashboard),
        seed=seed,
        jobs=len(health),
        published_jobs=sum(
            row["lifecycle_state"] == "published" for row in health
        ),
        dq_failed_jobs=sum(
            row["lifecycle_state"] == "failed"
            and row["failure_kind"] == "data_quality"
            for row in health
        ),
        recovered_jobs=sum(
            int(row["recovered_via_retry"]) == 1
            for row in health
        ),
        abandoned_attempts=sum(int(row["abandoned_attempts"]) for row in health),
        csv_marts=tuple(sorted(path.name for path in csv_paths.values())),
    )


def build_showcase(output_dir: str | Path, *, count: int = 1000, seed: int = 42) -> ShowcaseResult:
    """Materialize an end-to-end synthetic portfolio showcase."""

    if not 100 <= count <= 10_000:
        raise ValueError("count must be between 100 and 10,000")
    root = Path(output_dir).resolve()
    root.mkdir(parents=True, exist_ok=True)
    database = root / "showcase.db"
    input_path = root / "synthetic-input.json"
    manifest_path = root / "showcase-manifest.json"
    if database.exists():
        if not manifest_path.is_file():
            raise FileExistsError(
                f"{database} exists without a showcase manifest; "
                "choose an empty output directory"
            )
        previous = json.loads(manifest_path.read_text(encoding="utf-8"))
        if previous.get("seed") != seed or previous.get("jobs") != count:
            raise FileExistsError(
                f"{database} was generated with different parameters; "
                "choose an empty output directory"
            )
        conn = db.connect(database)
        try:
            result = _materialize_outputs(
                conn, root, input_path, count=count, seed=seed
            )
        finally:
            conn.close()
        manifest_path.write_text(
            json.dumps(asdict(result), ensure_ascii=False, sort_keys=True, indent=2)
            + "\n",
            encoding="utf-8",
            newline="\n",
        )
        return result

    payloads = list(generate_payloads(count, seed))
    input_path.write_text(
        json.dumps(payloads, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
        newline="\n",
    )
    conn = db.connect(database)
    try:
        runner = PipelineRunner(
            conn,
            root / "work",
            owner="synthetic-showcase",
            lease_seconds=5,
            heartbeat_interval=1,
        )
        for number, payload in enumerate(payloads, start=1):
            job_id, created = runner.register(payload)
            if not created:
                raise RuntimeError(f"duplicate generated source: {payload['source_key']}")
            if number % 29 == 0:
                _expired_ingest_attempt(conn, runner, job_id)
            if number % 17 == 0 and number % 13 != 0:
                _run_with_transient_transform_failure(runner, job_id)
            else:
                result = runner.run(job_id)
                expected = "failed" if number % 13 == 0 else "published"
                if result.get("status") != expected:
                    raise RuntimeError(
                        f"job {job_id} expected {expected}, got {result}"
                    )
            _retime_job(conn, job_id, number, str(payload["played_at"]))

        result = _materialize_outputs(
            conn, root, input_path, count=count, seed=seed
        )
        manifest_path.write_text(
            json.dumps(asdict(result), ensure_ascii=False, sort_keys=True, indent=2)
            + "\n",
            encoding="utf-8",
            newline="\n",
        )
        return result
    finally:
        conn.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Build a deterministic offline pipeline + BI showcase."
    )
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=42)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    result = build_showcase(args.output, count=args.count, seed=args.seed)
    print(json.dumps(asdict(result), ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":  # pragma: no cover - exercised by README smoke
    raise SystemExit(main())
