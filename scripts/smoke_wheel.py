"""Install the built wheel into a temporary venv and smoke-test its CLI."""

from __future__ import annotations

from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import venv


ROOT = Path(__file__).resolve().parents[1]
EXPECTED_MARTS = {
    "content_performance",
    "dim_date",
    "dim_map",
    "dim_player",
    "fact_content_performance",
    "fact_pipeline_stage_attempt",
    "pipeline_daily_summary",
    "pipeline_health",
    "stage_reliability",
}


def _run(command: list[str], env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    completed = subprocess.run(
        command,
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    if completed.returncode != 0:
        raise AssertionError(
            f"command failed with exit code {completed.returncode}: {command!r}\n"
            f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
        )
    return completed


def _run_json(command: list[str], env: dict[str, str]) -> object:
    completed = _run(command, env)
    try:
        return json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        raise AssertionError(
            f"command did not return JSON: {command!r}\n{completed.stdout}"
        ) from exc


def main() -> int:
    wheels = sorted(Path("dist").glob("*.whl"))
    if len(wheels) != 1:
        raise SystemExit(f"expected one wheel in dist/, found {len(wheels)}")

    fixture = ROOT / "examples" / "events.json"
    expected_jobs = len(json.loads(fixture.read_text(encoding="utf-8")))
    clean_env = os.environ.copy()
    clean_env.pop("PYTHONPATH", None)
    clean_env["PYTHONNOUSERSITE"] = "1"

    with tempfile.TemporaryDirectory(prefix="content-pipeline-wheel-") as tmp:
        env_dir = Path(tmp) / "venv"
        # The target environment intentionally starts without pip. Installing
        # through the already-provisioned build environment avoids an unrelated
        # ensurepip bootstrap while still exercising an isolated wheel install.
        venv.EnvBuilder(with_pip=False).create(env_dir)
        scripts_dir = env_dir / ("Scripts" if os.name == "nt" else "bin")
        python = scripts_dir / ("python.exe" if os.name == "nt" else "python")
        entrypoint = scripts_dir / (
            "content-pipeline.exe" if os.name == "nt" else "content-pipeline"
        )
        _run(
            [
                sys.executable,
                "-m",
                "pip",
                "--python",
                str(python),
                "install",
                "--no-deps",
                str(wheels[0].resolve()),
            ],
            clean_env,
        )
        if not entrypoint.is_file():
            raise AssertionError(f"console entry point was not installed: {entrypoint}")

        runtime = Path(tmp) / "runtime with spaces"
        database = runtime / "control.db"
        exports = runtime / "exports"
        results = _run_json(
            [
                str(entrypoint),
                "run",
                "--input",
                str(fixture),
                "--db",
                str(database),
                "--workdir",
                str(runtime),
            ],
            clean_env,
        )
        if not isinstance(results, list) or len(results) != expected_jobs:
            raise AssertionError("installed CLI did not process every fixture job")
        if any(result.get("status") != "published" for result in results):
            raise AssertionError(f"wheel smoke did not publish every job: {results!r}")

        status = _run_json(
            [str(entrypoint), "status", "--db", str(database)], clean_env
        )
        if not isinstance(status, list) or len(status) != expected_jobs:
            raise AssertionError("installed status command returned unexpected jobs")
        if any(job.get("lifecycle_state") != "published" for job in status):
            raise AssertionError(f"installed status command found non-published job: {status!r}")

        outbox = _run_json(
            [str(entrypoint), "outbox", "--db", str(database)], clean_env
        )
        if not isinstance(outbox, list) or len(outbox) != expected_jobs:
            raise AssertionError("installed outbox command returned unexpected intents")

        exported = _run_json(
            [
                str(entrypoint),
                "export",
                "--db",
                str(database),
                "--output",
                str(exports),
            ],
            clean_env,
        )
        if not isinstance(exported, dict) or set(exported) != EXPECTED_MARTS:
            raise AssertionError(f"wheel did not export every packaged mart: {exported!r}")
        for mart in sorted(EXPECTED_MARTS):
            csv_path = exports / f"{mart}.csv"
            lines = csv_path.read_text(encoding="utf-8").splitlines()
            if not lines or not lines[0]:
                raise AssertionError(f"empty CSV contract for {mart}")

        # sqlite3.Connection's context manager controls the transaction but does
        # not close the handle.  Explicit closing matters on Windows because an
        # open database cannot be removed with the temporary runtime directory.
        with closing(sqlite3.connect(database)) as conn:
            published = conn.execute(
                "SELECT COUNT(*) FROM pipeline_jobs WHERE lifecycle_state='published'"
            ).fetchone()[0]
            absolute_uris = [
                uri
                for (uri,) in conn.execute("SELECT uri FROM artifacts").fetchall()
                if Path(uri).is_absolute()
            ]
        if published != expected_jobs:
            raise AssertionError(f"expected {expected_jobs} published jobs, found {published}")
        if absolute_uris:
            raise AssertionError(f"wheel emitted non-portable artifact URIs: {absolute_uris!r}")

    print(
        f"Wheel smoke passed: {expected_jobs} jobs published, "
        f"{len(EXPECTED_MARTS)} packaged marts exported."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
