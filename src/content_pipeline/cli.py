"""Command-line interface for the public portfolio sample."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from . import analytics, db
from .pipeline import PipelineRunner

MAX_INPUT_BYTES = 32 * 1024 * 1024
MAX_JOBS_PER_RUN = 10_000


def _json(value) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, default=str))


def _job_id(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("job_id must be an integer") from exc
    if not 0 < parsed <= db.MAX_SQLITE_INTEGER:
        raise argparse.ArgumentTypeError(
            "job_id must be a positive signed 64-bit integer"
        )
    return parsed


def _load_rows(path: Path) -> list[dict]:
    with path.open("rb") as stream:
        raw = stream.read(MAX_INPUT_BYTES + 1)
    if len(raw) > MAX_INPUT_BYTES:
        raise ValueError(
            f"input exceeds the {MAX_INPUT_BYTES}-byte safety limit"
        )
    try:
        value = json.loads(raw.decode("utf-8"))
    except UnicodeDecodeError as exc:
        raise ValueError("input must be UTF-8 JSON") from exc
    if not isinstance(value, list):
        raise ValueError("input must be a JSON array")
    if len(value) > MAX_JOBS_PER_RUN:
        raise ValueError(
            f"input must contain at most {MAX_JOBS_PER_RUN} jobs"
        )
    for index, row in enumerate(value):
        if not isinstance(row, dict):
            raise ValueError(f"input[{index}] must be a JSON object")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="content-pipeline")
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="ingest and publish synthetic jobs")
    run.add_argument("--input", type=Path, required=True)
    run.add_argument("--db", type=Path, default=Path("var/control.db"))
    run.add_argument("--workdir", type=Path, default=Path("var"))

    status = sub.add_parser("status", help="show control-plane state")
    status.add_argument("--db", type=Path, default=Path("var/control.db"))

    retry = sub.add_parser("retry", help="retry exactly the failed stage")
    retry.add_argument("job_id", type=_job_id)
    retry.add_argument("--db", type=Path, default=Path("var/control.db"))
    retry.add_argument("--workdir", type=Path, default=Path("var"))

    reprocess = sub.add_parser(
        "reprocess",
        help="recompute a job from an explicit checkpoint while retaining history",
    )
    reprocess.add_argument("job_id", type=_job_id)
    reprocess.add_argument(
        "--from-stage",
        choices=("ingest", "transform", "validate", "publish"),
        required=True,
    )
    reprocess.add_argument("--db", type=Path, default=Path("var/control.db"))
    reprocess.add_argument("--workdir", type=Path, default=Path("var"))

    outbox = sub.add_parser(
        "outbox",
        help="show delivery intents or simulate acknowledgement by a consumer",
    )
    outbox.add_argument("--db", type=Path, default=Path("var/control.db"))
    outbox.add_argument("--ack", action="store_true")

    export = sub.add_parser("export", help="export BI-ready CSV marts")
    export.add_argument("--db", type=Path, default=Path("var/control.db"))
    export.add_argument("--output", type=Path, default=Path("var/exports"))
    return parser


def _result_exit_code(results: list[dict]) -> int:
    if any(result.get("status") in {"failed", "lost-lease"} for result in results):
        return 2
    if any(result.get("status") == "busy" for result in results):
        return 3
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    conn = db.connect(args.db)
    try:
        if args.command == "run":
            runner = PipelineRunner(conn, args.workdir)
            results = []
            for payload in _load_rows(args.input):
                job_id, created = runner.register(payload)
                results.append({"created": created, **runner.run(job_id)})
            _json(results)
            return _result_exit_code(results)
        elif args.command == "status":
            _json(db.list_job_statuses(conn))
            return 0
        elif args.command == "retry":
            result = PipelineRunner(conn, args.workdir).retry(args.job_id)
            _json(result)
            return _result_exit_code([result])
        elif args.command == "reprocess":
            result = PipelineRunner(conn, args.workdir).reprocess(
                args.job_id, args.from_stage
            )
            _json(result)
            return _result_exit_code([result])
        elif args.command == "outbox":
            events = db.pending_outbox(conn)
            if args.ack:
                acknowledged = []
                for event in events:
                    event_id = str(event["event_id"])
                    if db.mark_event_sent(conn, event_id):
                        acknowledged.append(event_id)
                _json(
                    {
                        "acknowledged": acknowledged,
                        "pending": db.pending_outbox(conn),
                    }
                )
            else:
                _json(events)
            return 0
        elif args.command == "export":
            outputs = analytics.export_marts(conn, args.output)
            _json({name: str(path) for name, path in outputs.items()})
            return 0
        raise AssertionError(f"unhandled command: {args.command}")
    finally:
        conn.close()
