# Release evidence

[README](../README.md) · [Русский README](../README.ru.md) ·
[Architecture](architecture.md) · [Data model](data-model.md) ·
[Reliability contracts](reliability.md)

This page separates results that anyone can reproduce from the context that
motivated the case. All numbers below come from the public code and synthetic
data in this repository; none is presented as private production performance.

> **Кратко:** все цифры ниже воспроизводятся публичным кодом на синтетических
> данных. Это доказательства инженерных контрактов, а не метрики приватного
> production-конвейера.

## Release identity

| Field | Value |
|---|---|
| Intended repository | `shizoid21/resilient-cs2-analytics-pipeline` |
| Python package | `cs2-content-data-pipeline` 0.2.0 |
| Runtime | Python 3.11–3.12; Windows and Linux CI matrix |
| License | MIT |
| Data boundary | deterministic synthetic fixtures only |
| Runtime network boundary | offline after installation; no FACEIT token required |
| Release shape | standalone, history-free public case; not a mirror of the private repository |
| Verification date | 2026-09-11 |

The Git commit is the authoritative source identity once the standalone
repository is published. The live CI badge becomes meaningful after the first
workflow run in that repository.

## Reproducible public proof

Run these commands from the repository root in a fresh Python 3.11 or 3.12
environment:

```bash
python -m pip install -e ".[dev]"
python scripts/verify_public_repo.py
python -m pytest
python -m content_pipeline.showcase --output var/showcase --count 1000 --seed 42
python -m build --wheel
python scripts/smoke_wheel.py
```

Observed release-candidate results:

| Check | Result |
|---|---|
| Public-boundary verifier | passed for 47 reviewed public files; required files and links present; no forbidden local paths, credential assignments, private keys, generated databases, or media |
| Focused public test suite | **97 passed, 1 skipped** on Windows |
| Deterministic showcase, seed 42 | **1,000** logical jobs; **924** published; **76** blocked by data-quality gates; **54** recovered by an actual successful retry; **34** expired attempts reclaimed |
| Analytics output | **9** fixed-schema marts; 924 unique serving grains |
| Artifact audit | **3,924** cataloged files present and SHA-256-correct |
| Dashboard parity | regenerated `dashboard.svg` is byte-for-byte equal to the reviewed asset; SHA-256 `85959BB5AC4C41535EB7C47E7D84C3FAFAF3EF37AFADE87C7D9D633D400428BC` |
| Clean-wheel smoke | isolated installation processed and published **2/2** fixture jobs and exported all **9** packaged marts |
| History-free export | the exact standalone archive contains no parent `.git` history and passes the same boundary, test, showcase, build, and wheel-smoke checks |

The single Windows skip is
`test_atomic_json_rejects_preexisting_symlink_parent`: creating a directory
symlink can be denied without Windows Developer Mode or elevated privilege. The
test executes where symlink creation is available, including the Ubuntu CI job;
it does not skip an application failure.

## Auditable repository proof

| Engineering claim | Inspect | Executable evidence |
|---|---|---|
| Versioned, transactional control plane | [`src/content_pipeline/db.py`](../src/content_pipeline/db.py) | [`tests/test_correctness_recovery.py`](../tests/test_correctness_recovery.py) |
| Input contracts and fail-closed DQ | [`src/content_pipeline/pipeline.py`](../src/content_pipeline/pipeline.py) | [`tests/test_pipeline.py`](../tests/test_pipeline.py) |
| Retry, reprocess, leases, and stale-worker fencing | [Reliability contracts](reliability.md) | [`tests/test_attempt_causes.py`](../tests/test_attempt_causes.py) and [`tests/test_correctness_recovery.py`](../tests/test_correctness_recovery.py) |
| Dimensional model and stable serving grain | [Data model](data-model.md) and [packaged SQL](../sql/README.md) | [`tests/test_analytics.py`](../tests/test_analytics.py) |
| Power BI-ready semantic layer | [`bi/model.md`](../bi/model.md) and [`bi/measures.dax`](../bi/measures.dax) | deterministic marts and the reviewed [dashboard](assets/pipeline-dashboard.svg) |
| Portable build and delivery | [`pyproject.toml`](../pyproject.toml) and [CI workflow](../.github/workflows/ci.yml) | [`scripts/smoke_wheel.py`](../scripts/smoke_wheel.py) |
| Public-data and credential boundary | [Security policy](../SECURITY.md) | [`scripts/verify_public_repo.py`](../scripts/verify_public_repo.py) and [`tests/test_public_boundary.py`](../tests/test_public_boundary.py) |

## Claims boundary

### Proven by this public repository

- deterministic ingestion, transformation, data-quality, publication, retry,
  reprocessing, lineage, and analytics behavior;
- source revisions, idempotency, transactional claims, renewable leases, and
  stale-worker fencing under the documented single-node model;
- reproducible SQL marts, DAX definitions, dashboard output, packaging, and
  clean-wheel execution without secrets or runtime network access.

### Context only—not independently proven here

- the size, throughput, uptime, business impact, or operational history of any
  private production system;
- live FACEIT ingestion, distributed exactly-once delivery, cloud orchestration,
  or a filesystem/database distributed transaction;
- private source code, databases, receipts, match identifiers, credentials,
  media, operator screenshots, and Git history. None is part of this release.

The private system supplied the problem context; this repository supplies its
own executable evidence. See [Trademarks and non-affiliation](../TRADEMARKS.md)
for product-name usage.
