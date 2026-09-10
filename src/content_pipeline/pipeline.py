"""Dependency-free vertical slice of the production orchestration pattern."""

from __future__ import annotations

import hashlib
import json
import os
import socket
import tempfile
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path, PureWindowsPath
from typing import Callable

from . import db

EVENT_TYPES = frozenset({"kill", "assist", "death"})
MAX_ARTIFACT_BYTES = 4 * 1024 * 1024
MAX_EVENTS_PER_JOB = 10_000
MAX_MATCH_ROUNDS = 100
MAX_TEXT_LENGTH = 512
MAX_TIMESTAMP_LENGTH = 64
WINDOWS_DEVICE_BASENAMES = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        "CLOCK$",
        "CONIN$",
        "CONOUT$",
        *(f"COM{number}" for number in range(1, 10)),
        *(f"LPT{number}" for number in range(1, 10)),
        *(f"COM{number}" for number in "¹²³"),
        *(f"LPT{number}" for number in "¹²³"),
    }
)
MIN_PLAYED_AT = datetime(2000, 1, 1, tzinfo=timezone.utc)
MAX_PLAYED_AT = datetime(2100, 12, 31, 23, 59, 59, tzinfo=timezone.utc)
DATA_CONTRACTS = {
    "ingest": "raw-events-v3",
    "transform": "match-summary-v3",
    "validate": "match-summary-dq-v3",
    "publish": "published-match-summary-v3",
}


@dataclass(frozen=True)
class StageOutput:
    path: Path
    sha256: str
    row_count: int
    receipt: dict
    outbox_payload: dict | None = None
    mart_row: dict | None = None


class DataQualityError(RuntimeError):
    """A dataset failed a blocking quality contract."""

    def __init__(self, message: str, output: StageOutput | None = None):
        super().__init__(message)
        self.output = output


class ArtifactIntegrityError(RuntimeError):
    """A materialized checkpoint no longer matches its catalogued checksum."""


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _code_fingerprint() -> str:
    digest = hashlib.sha256()
    for path in sorted((Path(__file__).resolve(), Path(db.__file__).resolve())):
        digest.update(path.name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def _required_text(value: object, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    normalized = value.strip()
    if len(normalized) > MAX_TEXT_LENGTH:
        raise ValueError(f"{field} must be at most {MAX_TEXT_LENGTH} characters")
    return normalized


def _normalise_timestamp(value: object, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty ISO-8601 timestamp")
    if len(value.strip()) > MAX_TIMESTAMP_LENGTH:
        raise ValueError(
            f"{field} must be at most {MAX_TIMESTAMP_LENGTH} characters"
        )
    candidate = value.strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(candidate)
    except ValueError as exc:
        raise ValueError(f"{field} must be a valid ISO-8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{field} must include a UTC offset")
    normalized = parsed.astimezone(timezone.utc)
    if not MIN_PLAYED_AT <= normalized <= MAX_PLAYED_AT:
        raise ValueError(
            f"{field} must be between {MIN_PLAYED_AT.date()} and "
            f"{MAX_PLAYED_AT.date()}"
        )
    return normalized.isoformat(timespec="seconds")


def _is_normalised_timestamp(value: object) -> bool:
    try:
        return _normalise_timestamp(value, "played_at") == value
    except ValueError:
        return False


def _atomic_json(
    path: Path,
    value: dict,
    *,
    root: Path,
) -> str:
    root.mkdir(parents=True, exist_ok=True)
    resolved_root = root.resolve(strict=True)
    try:
        relative_parent = path.parent.relative_to(resolved_root)
    except ValueError as exc:
        raise ArtifactIntegrityError(
            f"artifact parent escapes workdir: {path.parent}"
        ) from exc
    if ".." in relative_parent.parts:
        raise ArtifactIntegrityError(
            f"artifact parent escapes workdir: {path.parent}"
        )
    resolved_parent = resolved_root
    for part in relative_parent.parts:
        candidate = resolved_parent / part
        if candidate.is_symlink():
            raise ArtifactIntegrityError(
                f"artifact parent contains a symbolic link: {candidate}"
            )
        try:
            candidate.mkdir()
        except FileExistsError:
            pass
        if candidate.is_symlink() or not candidate.is_dir():
            raise ArtifactIntegrityError(
                f"artifact parent is not a trusted directory: {candidate}"
            )
        resolved_parent = candidate.resolve(strict=True)
        try:
            resolved_parent.relative_to(resolved_root)
        except ValueError as exc:
            raise ArtifactIntegrityError(
                f"artifact parent escapes workdir: {resolved_parent}"
            ) from exc
    target = resolved_parent / path.name
    descriptor, temporary_name = tempfile.mkstemp(
        dir=resolved_parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            json.dump(value, stream, ensure_ascii=False, sort_keys=True, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)
    return _sha256_file(target)


class PipelineRunner:
    """Run one job to publication, resuming from its committed lifecycle state."""

    def __init__(
        self,
        conn,
        workdir: str | Path,
        owner: str | None = None,
        *,
        lease_seconds: float = 30.0,
        heartbeat_interval: float | None = None,
    ):
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        self.conn = conn
        self.workdir = Path(workdir).resolve()
        self.owner = owner or f"{socket.gethostname()}:{os.getpid()}"
        self.lease_seconds = lease_seconds
        self.heartbeat_interval = (
            heartbeat_interval
            if heartbeat_interval is not None
            else max(0.05, lease_seconds / 3)
        )
        if not 0 < self.heartbeat_interval < self.lease_seconds:
            raise ValueError("heartbeat_interval must be between zero and lease_seconds")
        self.database_path = self._main_database_path()
        self.fingerprints = self._fingerprints()
        self.handlers: dict[str, Callable[[dict, db.StageClaim], StageOutput]] = {
            "ingest": self._ingest,
            "transform": self._transform,
            "validate": self._validate,
            "publish": self._publish,
        }

    def register(self, payload: dict) -> tuple[int, bool]:
        if not isinstance(payload, dict):
            raise ValueError("payload must be an object")
        source_key = _required_text(payload.get("source_key"), "source_key")
        normalized_payload = {**payload, "source_key": source_key}
        return db.register_job(self.conn, source_key, normalized_payload)

    def run(self, job_id: int) -> dict:
        executed: list[str] = []
        while True:
            job = db.get_job(self.conn, job_id)
            state = str(job["lifecycle_state"])
            if state == "published":
                return {"job_id": job_id, "status": "published", "executed": executed}
            if state == "failed":
                return {
                    "job_id": job_id,
                    "status": "failed",
                    "failed_stage": job["failed_stage"],
                    "failure_kind": job["failure_kind"],
                    "error": job["last_error"],
                    "executed": executed,
                }
            stage = {
                "registered": "ingest",
                "raw": "transform",
                "transformed": "validate",
                "validated": "publish",
            }[state]
            input_sha = self._input_sha(job_id, stage, job)
            claim = db.claim_stage(
                self.conn,
                job_id,
                stage,
                self.owner,
                input_sha,
                expected_job_version=int(job["version"]),
                expected_source_version=int(job["source_version"]),
                lease_seconds=self.lease_seconds,
                fingerprints=self.fingerprints,
            )
            if claim is None:
                return {"job_id": job_id, "status": "busy", "executed": executed}
            claimed_job = {
                "job_id": claim.job_id,
                "source_key": claim.source_key,
                "source_version": claim.source_version,
                "payload_json": claim.payload_json,
                "payload_sha256": claim.payload_sha256,
            }
            output: StageOutput | None = None
            try:
                output = self._run_with_heartbeat(
                    claim,
                    self.handlers[stage],
                    claimed_job,
                )
                receipt = self._stage_receipt(claim, output)
                db.complete_stage(
                    self.conn,
                    claim,
                    artifact_uri=self.artifact_uri(output.path),
                    output_sha256=output.sha256,
                    row_count=output.row_count,
                    receipt=receipt,
                    outbox_payload=output.outbox_payload,
                    mart_row=output.mart_row,
                )
                executed.append(stage)
            except Exception as exc:
                error = f"{type(exc).__name__}: {exc}"
                if isinstance(exc, DataQualityError):
                    failure_output = exc.output
                elif isinstance(exc, db.ServingGrainConflict):
                    failure_output = output
                else:
                    failure_output = None
                failure_kwargs = {}
                if failure_output is not None:
                    failure_receipt = self._stage_receipt(claim, failure_output)
                    if isinstance(exc, db.ServingGrainConflict):
                        failure_receipt["grain_conflict"] = str(exc)
                    failure_kwargs = {
                        "artifact_uri": self.artifact_uri(failure_output.path),
                        "output_sha256": failure_output.sha256,
                        "row_count": failure_output.row_count,
                        "receipt": failure_receipt,
                    }
                try:
                    db.fail_stage(
                        self.conn,
                        claim,
                        error,
                        failure_kind=(
                            "data_quality"
                            if isinstance(exc, DataQualityError)
                            else "execution"
                        ),
                        **failure_kwargs,
                    )
                except db.ConcurrencyConflict:
                    return {
                        "job_id": job_id,
                        "status": "lost-lease",
                        "failed_stage": stage,
                        "error": error,
                        "executed": executed,
                    }
                return {
                    "job_id": job_id,
                    "status": "failed",
                    "failed_stage": stage,
                    "failure_kind": (
                        "data_quality"
                        if isinstance(exc, DataQualityError)
                        else "execution"
                    ),
                    "error": error,
                    "executed": executed,
                }

    def retry(self, job_id: int) -> dict:
        db.retry_failed_job(self.conn, job_id)
        return self.run(job_id)

    def reprocess(self, job_id: int, from_stage: str) -> dict:
        db.reprocess_job(self.conn, job_id, from_stage)
        return self.run(job_id)

    def _fingerprints(self) -> dict[str, str]:
        code = _code_fingerprint()
        config = db.sha256_text(
            db.canonical_json(
                {
                    "contracts": DATA_CONTRACTS,
                    "event_types": sorted(EVENT_TYPES),
                    "artifact_uri": "workdir-relative-v2-strict",
                }
            )
        )
        schema = db.schema_fingerprint()
        pipeline = db.sha256_text(
            db.canonical_json(
                {"code": code, "config": config, "schema": schema}
            )
        )
        return {
            "code": code,
            "config": config,
            "schema": schema,
            "pipeline": pipeline,
        }

    def _main_database_path(self) -> Path:
        for row in self.conn.execute("PRAGMA database_list").fetchall():
            if str(row[1]) == "main" and str(row[2]):
                return Path(str(row[2])).resolve()
        raise ValueError("PipelineRunner requires a file-backed SQLite database")

    def _run_with_heartbeat(
        self,
        claim: db.StageClaim,
        handler: Callable[[dict, db.StageClaim], StageOutput],
        job: dict,
    ) -> StageOutput:
        stop = threading.Event()
        heartbeat_errors: list[BaseException] = []

        def heartbeat() -> None:
            heartbeat_conn = None
            try:
                heartbeat_conn = db.connect(self.database_path)
                while not stop.wait(self.heartbeat_interval):
                    if not db.renew_lease(
                        heartbeat_conn,
                        claim,
                        lease_seconds=self.lease_seconds,
                    ):
                        raise db.ConcurrencyConflict(
                            f"job {claim.job_id} lost its {claim.stage} lease"
                        )
            except BaseException as exc:
                heartbeat_errors.append(exc)
            finally:
                if heartbeat_conn is not None:
                    heartbeat_conn.close()

        thread = threading.Thread(
            target=heartbeat,
            name=f"lease-{claim.job_id}-{claim.stage}-{claim.attempt}",
            daemon=True,
        )
        thread.start()
        try:
            output = handler(job, claim)
        finally:
            stop.set()
            thread.join(timeout=max(5.0, self.heartbeat_interval * 2))
        if thread.is_alive():
            raise RuntimeError("lease heartbeat did not stop")
        if heartbeat_errors:
            raise db.ConcurrencyConflict(
                f"lease heartbeat failed: {heartbeat_errors[0]}"
            ) from heartbeat_errors[0]
        return output

    @staticmethod
    def _stage_receipt(claim: db.StageClaim, output: StageOutput) -> dict:
        return {
            **output.receipt,
            "job_id": claim.job_id,
            "stage": claim.stage,
            "attempt": claim.attempt,
            "attempt_cause": claim.attempt_cause,
            "input_sha256": claim.input_sha256,
            "output_sha256": output.sha256,
            "row_count": output.row_count,
            "source_version": claim.source_version,
            "code_fingerprint": claim.code_fingerprint,
            "config_fingerprint": claim.config_fingerprint,
            "schema_fingerprint": claim.schema_fingerprint,
            "pipeline_fingerprint": claim.pipeline_fingerprint,
            "cache_key": claim.cache_key,
        }

    def _artifact_path(self, claim: db.StageClaim) -> Path:
        return (
            self.workdir
            / "artifacts"
            / f"job-{claim.job_id}"
            / claim.stage
            / f"attempt-{claim.attempt}.json"
        )

    def artifact_uri(self, path: str | Path) -> str:
        """Return a portable URI rooted at this runner's work directory."""

        resolved = Path(path).resolve()
        try:
            relative = resolved.relative_to(self.workdir)
        except ValueError as exc:
            raise ValueError(f"artifact is outside workdir: {resolved}") from exc
        return relative.as_posix()

    def resolve_artifact_uri(self, uri: str | Path) -> Path:
        """Resolve a portable URI without permitting host or UNC path escape."""

        raw_uri = str(uri)
        stored = Path(raw_uri)
        windows_path = PureWindowsPath(raw_uri)
        if stored.is_absolute() or windows_path.drive or windows_path.root:
            raise ArtifactIntegrityError(
                "absolute checkpoint URIs are not supported; migrate the catalog "
                "entry to a path relative to its trusted workdir"
            )
        for component in windows_path.parts:
            normalized = component.rstrip(" .")
            basename = normalized.split(".", 1)[0].upper()
            if (
                ":" in component
                or (normalized != component and component not in {".", ".."})
                or basename in WINDOWS_DEVICE_BASENAMES
            ):
                raise ArtifactIntegrityError(
                    f"checkpoint URI contains an unsafe Windows component: {component!r}"
                )
        resolved = (self.workdir / stored).resolve()
        try:
            resolved.relative_to(self.workdir)
        except ValueError as exc:
            raise ArtifactIntegrityError(
                f"checkpoint URI escapes workdir: {uri}"
            ) from exc
        return resolved

    def _read_verified_artifact(self, artifact: dict) -> dict:
        path = self.resolve_artifact_uri(str(artifact["uri"]))
        try:
            with path.open("rb") as stream:
                payload = stream.read(MAX_ARTIFACT_BYTES + 1)
        except OSError as exc:
            raise ArtifactIntegrityError(f"checkpoint is unavailable: {path}") from exc
        if len(payload) > MAX_ARTIFACT_BYTES:
            raise ArtifactIntegrityError(
                f"checkpoint exceeds the {MAX_ARTIFACT_BYTES}-byte safety limit: {path}"
            )
        actual_sha = hashlib.sha256(payload).hexdigest()
        expected_sha = str(artifact["sha256"])
        if actual_sha != expected_sha:
            raise ArtifactIntegrityError(
                f"checkpoint checksum mismatch for {path}: "
                f"expected {expected_sha}, got {actual_sha}"
            )
        try:
            decoded = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ArtifactIntegrityError(
                f"checkpoint is not valid UTF-8 JSON: {path}"
            ) from exc
        if not isinstance(decoded, dict):
            raise ArtifactIntegrityError(f"checkpoint root must be an object: {path}")
        return decoded

    def _input_sha(self, job_id: int, stage: str, job: dict) -> str:
        if stage == "ingest":
            return str(job["payload_sha256"])
        parent = {
            "transform": "ingest",
            "validate": "transform",
            "publish": "validate",
        }[stage]
        return str(db.latest_successful_artifact(self.conn, job_id, parent)["sha256"])

    def _ingest(self, job: dict, claim: db.StageClaim) -> StageOutput:
        payload = json.loads(job["payload_json"])
        source_version = payload.get("source_version")
        if (
            type(source_version) is not int
            or not 0 < source_version <= db.MAX_SQLITE_INTEGER
        ):
            raise ValueError(
                "source_version must be a positive signed 64-bit integer"
            )
        if source_version != int(job["source_version"]):
            raise ValueError("source_version does not match the registered revision")
        if source_version != claim.source_version:
            raise ValueError("source_version does not match the claimed revision")
        match_id = _required_text(payload.get("match_id"), "match_id")
        if match_id == "legacy-unknown":
            raise ValueError("match_id value legacy-unknown is reserved")
        player_id = _required_text(payload.get("player_id"), "player_id")
        if player_id == "legacy-unknown":
            raise ValueError("player_id value legacy-unknown is reserved")
        player = _required_text(payload.get("player"), "player")
        map_name = _required_text(payload.get("map"), "map")
        played_at = _normalise_timestamp(payload.get("played_at"), "played_at")
        match_round_count = payload.get("match_round_count")
        if (
            type(match_round_count) is not int
            or not 0 < match_round_count <= MAX_MATCH_ROUNDS
        ):
            raise ValueError(
                "match_round_count must be a positive integer no greater than "
                f"{MAX_MATCH_ROUNDS}"
            )
        events = payload.get("events")
        if not isinstance(events, list):
            raise ValueError("events must be a list")
        if len(events) > MAX_EVENTS_PER_JOB:
            raise ValueError(
                f"events must contain at most {MAX_EVENTS_PER_JOB} records"
            )
        normalized_events: list[dict] = []
        for index, event in enumerate(events):
            if not isinstance(event, dict):
                raise ValueError(f"events[{index}] must be an object")
            event_id = _required_text(
                event.get("event_id"),
                f"events[{index}].event_id",
            )
            round_number = event.get("round")
            if type(round_number) is not int or round_number <= 0:
                raise ValueError(f"events[{index}].round must be a positive integer")
            event_type = event.get("type")
            if event_type not in EVENT_TYPES:
                allowed = ", ".join(sorted(EVENT_TYPES))
                raise ValueError(f"events[{index}].type must be one of: {allowed}")
            headshot = event.get("headshot")
            if type(headshot) is not bool:
                raise ValueError(f"events[{index}].headshot must be a boolean")
            normalized_events.append(
                {
                    "event_id": event_id,
                    "round": round_number,
                    "type": event_type,
                    "headshot": headshot,
                }
            )
        normalized = {
            "source_key": job["source_key"],
            "source_version": source_version,
            "match_id": match_id,
            "player_id": player_id,
            "player": player,
            "map": map_name,
            "played_at": played_at,
            "match_round_count": match_round_count,
            "events": normalized_events,
        }
        path = self._artifact_path(claim)
        output_sha = _atomic_json(path, normalized, root=self.workdir)
        return StageOutput(
            path=path,
            sha256=output_sha,
            row_count=len(events),
            receipt={
                "contract": DATA_CONTRACTS["ingest"],
                "grain": "one row per event",
            },
        )

    def _transform(self, job: dict, claim: db.StageClaim) -> StageOutput:
        raw_artifact = db.latest_successful_artifact(
            self.conn, int(job["job_id"]), "ingest"
        )
        raw = self._read_verified_artifact(raw_artifact)
        events = raw["events"]
        rounds = {event["round"] for event in events}
        event_ids = [event["event_id"] for event in events]
        unique_event_count = len(set(event_ids))
        kills = [event for event in events if event["type"] == "kill"]
        summary = {
            "source_key": raw["source_key"],
            "source_version": raw["source_version"],
            "match_id": raw["match_id"],
            "player_id": raw["player_id"],
            "player": raw["player"],
            "map": raw["map"],
            "played_at": raw["played_at"],
            "event_count": len(events),
            "unique_event_count": unique_event_count,
            "duplicate_event_count": len(events) - unique_event_count,
            "round_count": raw["match_round_count"],
            "observed_round_count": len(rounds),
            "min_event_round": min(rounds, default=0),
            "max_event_round": max(rounds, default=0),
            "kills": len(kills),
            "headshots": sum(1 for event in kills if event["headshot"]),
        }
        path = self._artifact_path(claim)
        output_sha = _atomic_json(path, summary, root=self.workdir)
        return StageOutput(
            path=path,
            sha256=output_sha,
            row_count=1,
            receipt={
                "contract": DATA_CONTRACTS["transform"],
                "grain": "one row per source match and player",
                "source_artifact_sha256": raw_artifact["sha256"],
            },
        )

    def _validate(self, job: dict, claim: db.StageClaim) -> StageOutput:
        curated_artifact = db.latest_successful_artifact(
            self.conn, int(job["job_id"]), "transform"
        )
        row = self._read_verified_artifact(curated_artifact)
        checks = {
            "source_key_matches": row["source_key"] == job["source_key"],
            "source_version_matches": type(row["source_version"]) is int
            and row["source_version"] > 0
            and row["source_version"] == int(job["source_version"]),
            "match_id_non_empty": isinstance(row["match_id"], str)
            and bool(row["match_id"].strip()),
            "player_id_non_empty": isinstance(row["player_id"], str)
            and bool(row["player_id"].strip()),
            "player_non_empty": isinstance(row["player"], str)
            and bool(row["player"].strip()),
            "map_non_empty": isinstance(row["map"], str)
            and bool(row["map"].strip()),
            "played_at_is_normalised_utc": _is_normalised_timestamp(
                row["played_at"]
            ),
            "event_count_positive": isinstance(row["event_count"], int)
            and row["event_count"] > 0,
            "event_ids_unique": isinstance(row["unique_event_count"], int)
            and isinstance(row["duplicate_event_count"], int)
            and row["unique_event_count"] == row["event_count"]
            and row["duplicate_event_count"] == 0,
            "round_count_positive": isinstance(row["round_count"], int)
            and row["round_count"] > 0,
            "kills_non_negative": isinstance(row["kills"], int) and row["kills"] >= 0,
            "headshots_lte_kills": 0 <= row["headshots"] <= row["kills"],
            "observed_round_count_lte_match_round_count": isinstance(
                row["observed_round_count"], int
            )
            and 0 <= row["observed_round_count"] <= row["round_count"],
            "min_event_round_gte_one": isinstance(row["min_event_round"], int)
            and row["min_event_round"] >= 1,
            "max_event_round_lte_match_round_count": isinstance(
                row["max_event_round"], int
            )
            and 0 <= row["max_event_round"] <= row["round_count"],
        }
        report = {
            "contract": DATA_CONTRACTS["validate"],
            "passed": all(checks.values()),
            "checks": checks,
            "metrics": {
                "event_count": row["event_count"],
                "unique_event_count": row["unique_event_count"],
                "duplicate_event_count": row["duplicate_event_count"],
                "min_event_round": row["min_event_round"],
                "max_event_round": row["max_event_round"],
                "match_round_count": row["round_count"],
            },
            "input_sha256": curated_artifact["sha256"],
        }
        path = self._artifact_path(claim)
        output_sha = _atomic_json(path, report, root=self.workdir)
        output = StageOutput(
            path=path,
            sha256=output_sha,
            row_count=len(checks),
            receipt=report,
        )
        if not report["passed"]:
            failed = sorted(name for name, passed in checks.items() if not passed)
            raise DataQualityError(
                "blocking checks failed: " + ", ".join(failed),
                output=output,
            )
        return output

    def _publish(self, job: dict, claim: db.StageClaim) -> StageOutput:
        curated_artifact = db.latest_successful_artifact(
            self.conn, int(job["job_id"]), "transform"
        )
        quality_artifact = db.latest_successful_artifact(
            self.conn, int(job["job_id"]), "validate"
        )
        curated = self._read_verified_artifact(curated_artifact)
        quality = self._read_verified_artifact(quality_artifact)
        if not quality.get("passed"):
            raise DataQualityError("quality receipt is not green")
        published = {
            **curated,
            "lineage": {
                "curated_sha256": curated_artifact["sha256"],
                "quality_sha256": quality_artifact["sha256"],
            },
        }
        path = (
            self.workdir
            / "published"
            / f"job-{claim.job_id}-attempt-{claim.attempt}.json"
        )
        output_sha = _atomic_json(path, published, root=self.workdir)
        event = {
            "job_id": int(job["job_id"]),
            "source_key": job["source_key"],
            "source_version": int(job["source_version"]),
            "artifact_uri": self.artifact_uri(path),
            "artifact_sha256": output_sha,
        }
        return StageOutput(
            path=path,
            sha256=output_sha,
            row_count=1,
            receipt={
                "contract": DATA_CONTRACTS["publish"],
                "quality_receipt_sha256": quality_artifact["sha256"],
            },
            outbox_payload=event,
            mart_row=curated,
        )
