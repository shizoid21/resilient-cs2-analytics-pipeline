# Contributing

Small, reviewable changes are welcome. Keep the public boundary intact: use
synthetic fixtures only, add no credentials or private-system artifacts, and do
not weaken a quality or concurrency guard to make a test pass.

Before proposing a change, read the [release evidence](docs/evidence.md),
[security policy](SECURITY.md), and [trademarks and non-affiliation
notice](TRADEMARKS.md). New claims must be reproducible from public code and must
remain clearly separated from private production context.

## Local checks

```bash
python -m pip install -e ".[dev]"
python scripts/verify_public_repo.py
python -m pytest
python -m build --wheel
python scripts/smoke_wheel.py
```

Add a focused regression test for behavior changes. If a schema or public CSV
contract changes, document the migration and update the data-model document.
The project supports Python 3.11 and 3.12 on Windows and Linux.

By contributing, you agree that your contribution is licensed under the MIT
License.
