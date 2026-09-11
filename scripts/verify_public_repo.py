"""Fail fast when the standalone portfolio boundary becomes unsafe or broken."""

from __future__ import annotations

from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import unquote


ROOT = Path(__file__).resolve().parents[1]
IGNORED_DIRS = {
    ".git",
    ".pytest_cache",
    ".venv",
    "__pycache__",
    "build",
    "dist",
    "var",
}
REQUIRED_PATHS = {
    ".env.example",
    ".gitattributes",
    ".github/workflows/ci.yml",
    ".github/dependabot.yml",
    "CONTRIBUTING.md",
    "LICENSE",
    "README.md",
    "README.ru.md",
    "SECURITY.md",
    "TRADEMARKS.md",
    "bi/README.md",
    "bi/measures.dax",
    "bi/model.md",
    "docs/architecture.md",
    "docs/assets/pipeline-dashboard.svg",
    "docs/data-model.md",
    "docs/evidence.md",
    "docs/reliability.md",
    "examples/events.json",
    "pyproject.toml",
    "scripts/smoke_wheel.py",
    "scripts/verify_public_repo.py",
    "sql/README.md",
}
FORBIDDEN_PUBLIC_PATHS = {
    ".business",
    ".secrets",
    "docs/interview-notes.md",
    "docs/public-release-guide.md",
    "logs",
    "output",
    "research",
    "state",
}
ALLOWED_TOP_LEVEL = {
    ".env.example",
    ".gitattributes",
    ".github",
    ".gitignore",
    "CONTRIBUTING.md",
    "LICENSE",
    "README.md",
    "README.ru.md",
    "SECURITY.md",
    "TRADEMARKS.md",
    "bi",
    "docs",
    "examples",
    "pyproject.toml",
    "scripts",
    "sql",
    "src",
    "tests",
}
FORBIDDEN_SUFFIXES = {
    ".db",
    ".db-shm",
    ".db-wal",
    ".dem",
    ".key",
    ".mp4",
    ".p12",
    ".pfx",
    ".pem",
    ".sqlite",
    ".sqlite3",
}
TEXT_SUFFIXES = {
    ".css",
    ".csv",
    ".dax",
    ".html",
    ".json",
    ".md",
    ".py",
    ".sql",
    ".svg",
    ".toml",
    ".txt",
    ".yml",
    ".yaml",
}
TEXT_NAMES = {".env.example", ".gitattributes", ".gitignore", "LICENSE"}
MARKDOWN_LINK = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")
WINDOWS_ABSOLUTE_PATH = re.compile(r"(?i)\b[a-z]:[\\/]")
UNIX_HOME_PATH = re.compile(r"(?<![\w/])/(?:home|Users)/[A-Za-z0-9._-]+/")
CREDENTIAL_ASSIGNMENT_PATTERN = re.compile(
    r"(?im)^\s*[A-Z0-9_]*(?:API_KEY|TOKEN|SECRET|PASSWORD|PRIVATE_KEY)"
    r"[A-Z0-9_]*\s*=\s*[^\s#][^\r\n]*$"
)
KEY_MATERIAL_PATTERN = re.compile(
    r"-----BEGIN (?:RSA |EC |DSA |OPENSSH |ENCRYPTED )?PRIVATE KEY-----"
)
MERGE_MARKERS = ("<" * 7 + " ", "=" * 7 + "\n", ">" * 7 + " ")


def iter_public_files() -> list[Path]:
    return [
        path
        for path in ROOT.rglob("*")
        if path.is_file()
        and not any(
            part in IGNORED_DIRS or part.endswith(".egg-info")
            for part in path.relative_to(ROOT).parts
        )
    ]


def check_required(errors: list[str]) -> None:
    for relative in sorted(REQUIRED_PATHS):
        if not (ROOT / relative).is_file():
            errors.append(f"missing required file: {relative}")


def check_boundary(errors: list[str]) -> None:
    for relative in sorted(FORBIDDEN_PUBLIC_PATHS):
        if (ROOT / relative).exists():
            errors.append(f"internal or generated path is public: {relative}")
    env_file = ROOT / ".env"
    if env_file.exists():
        errors.append(".env must never be part of the public repository")
    for path in ROOT.iterdir():
        if path.name in IGNORED_DIRS:
            continue
        if path.name not in ALLOWED_TOP_LEVEL:
            errors.append(f"unexpected top-level public path: {path.name}")
    for path in iter_public_files():
        relative = path.relative_to(ROOT).as_posix()
        relative_parts = path.relative_to(ROOT).parts
        lowered = path.name.lower()
        if any(part in FORBIDDEN_PUBLIC_PATHS for part in relative_parts):
            errors.append(f"internal path is nested in public tree: {relative}")
        if lowered == ".env" or (
            lowered.startswith(".env.") and lowered != ".env.example"
        ):
            errors.append(f"environment file is public: {relative}")
        if any(lowered.endswith(suffix) for suffix in FORBIDDEN_SUFFIXES):
            errors.append(f"generated or private artifact is public: {relative}")
        if path.suffix.lower() not in TEXT_SUFFIXES and path.name not in TEXT_NAMES:
            errors.append(f"unexpected binary or opaque file is public: {relative}")


def check_tracked_boundary(errors: list[str]) -> None:
    """Inspect the Git index so ignored generated files cannot hide in a commit."""

    try:
        completed = subprocess.run(
            ["git", "ls-files", "-z", "--", "."],
            cwd=ROOT,
            capture_output=True,
            check=False,
        )
    except OSError:
        return  # Git is optional when verifying an unpacked source archive.
    if completed.returncode != 0:
        return  # Source archives have no Git index; filesystem checks still apply.
    for raw in completed.stdout.decode("utf-8").split("\0"):
        if not raw:
            continue
        relative = Path(raw)
        path = ROOT / relative
        if not path.exists():
            continue  # A staged/working-tree deletion is not part of the candidate tree.
        lowered = path.name.lower()
        if any(part in IGNORED_DIRS or part.endswith(".egg-info") for part in relative.parts):
            errors.append(f"generated path is tracked by Git: {relative.as_posix()}")
        if lowered == ".env" or (
            lowered.startswith(".env.") and lowered != ".env.example"
        ):
            errors.append(f"environment file is tracked by Git: {relative.as_posix()}")
        if any(lowered.endswith(suffix) for suffix in FORBIDDEN_SUFFIXES):
            errors.append(
                f"generated or private artifact is tracked by Git: {relative.as_posix()}"
            )


def check_text(files: list[Path], errors: list[str]) -> None:
    for path in files:
        if path.suffix.lower() not in TEXT_SUFFIXES and path.name not in TEXT_NAMES:
            continue
        relative = path.relative_to(ROOT).as_posix()
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            errors.append(f"text file is not UTF-8: {relative}")
            continue
        if WINDOWS_ABSOLUTE_PATH.search(text) or UNIX_HOME_PATH.search(text):
            errors.append(f"local absolute path found: {relative}")
        if KEY_MATERIAL_PATTERN.search(text):
            errors.append(f"private key material found: {relative}")
        if any(marker in text for marker in MERGE_MARKERS):
            errors.append(f"unresolved merge marker found: {relative}")
        if CREDENTIAL_ASSIGNMENT_PATTERN.search(text):
            errors.append(f"non-empty credential assignment found: {relative}")


def check_markdown_links(files: list[Path], errors: list[str]) -> None:
    for path in files:
        if path.suffix.lower() != ".md":
            continue
        relative = path.relative_to(ROOT).as_posix()
        text = path.read_text(encoding="utf-8")
        for raw_target in MARKDOWN_LINK.findall(text):
            target = raw_target.strip().split(maxsplit=1)[0].strip("<>")
            target = unquote(target.split("#", 1)[0])
            if not target or "://" in target or target.startswith(("#", "mailto:")):
                continue
            resolved = (path.parent / target).resolve()
            try:
                resolved.relative_to(ROOT)
            except ValueError:
                errors.append(f"link escapes repository in {relative}: {raw_target}")
                continue
            if not resolved.exists():
                errors.append(f"broken local link in {relative}: {raw_target}")


def main() -> int:
    errors: list[str] = []
    files = iter_public_files()
    check_required(errors)
    check_boundary(errors)
    check_tracked_boundary(errors)
    check_text(files, errors)
    check_markdown_links(files, errors)
    if errors:
        print("Public repository verification failed:")
        for error in errors:
            print(f"- {error}")
        return 1
    print(f"Public repository verification passed ({len(files)} files checked).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
