# Пайплайн аналитики CS2-матчей

**Языки:** [English](README.md) · **Русский**

[![Python 3.11–3.12](https://img.shields.io/badge/Python-3.11%E2%80%933.12-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![MIT License](https://img.shields.io/badge/License-MIT-22C55E.svg)](LICENSE)
[![CI](https://github.com/shizoid21/resilient-cs2-analytics-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/shizoid21/resilient-cs2-analytics-pipeline/actions/workflows/ci.yml)
![Данные: синтетические](https://img.shields.io/badge/Data-synthetic%20only-A78BFA)

**Отказоустойчивый data pipeline: превращает события матча в проверенные
BI-витрины, хранит ревизии источника, lineage и безопасно продолжает работу после
сбоя.**

Это воспроизводимая reference implementation, выделенная из паттернов реальной
приватной production-системы. Кейс показывает мой подход к Data Engineering и
Analytics Engineering: сначала определить зерно и контракт, сделать состояние
явным, заблокировать плохие данные, сохранить доказательства результата и только
потом публиковать их для BI.

Portfolio case by [Anton Soltan](https://github.com/shizoid21) · Target roles:
**Data Engineer** · Analytics Engineer · BI Developer

**Python · SQL · SQLite · DAX · GitHub Actions**

[Доказательства](docs/evidence.md) · [Архитектура](docs/architecture.md) · [Модель
данных](docs/data-model.md) · [Надёжность](docs/reliability.md)

> **Граница публичных доказательств:** этот самостоятельный кейс работает офлайн
> на синтетических данных и не требует FACEIT-токена. Все результаты ниже можно
> воспроизвести здесь; это не метрики приватной production-системы. [Смотреть
> журнал доказательств](docs/evidence.md).

## Что рекрутер увидит за 20 секунд

| Сигнал | Доказательство в репозитории |
|---|---|
| Полный цикл создания data-продукта | типизированный [Python-пайплайн](src/content_pipeline/pipeline.py), транзакционный [control plane](src/content_pipeline/db.py), девять SQL-витрин и [Power BI-ready semantic layer](bi/model.md) |
| Доверенные BI-метрики | явное зерно player-match, корректные знаменатели, [dimensional model](docs/data-model.md) и [взвешенные DAX-меры](bi/measures.dax) |
| Качество данных встроено в процесс | [именованные блокирующие проверки](src/content_pipeline/pipeline.py) сохраняют диагностику и не пропускают плохие данные в serving layer |
| Надёжный перезапуск после сбоев | идемпотентность, ревизии, leases, stale-worker fencing, retry и целевой [`reprocess`](src/content_pipeline/cli.py) проверяются [failure-path тестами](tests/test_correctness_recovery.py) |
| Результат можно проверить | [attempt-scoped artifacts, SHA-256 и lineage](docs/reliability.md) связывают принятую ревизию источника с результатом |
| Доказательства воспроизводимы | [команды и фактические результаты](docs/evidence.md), кроссплатформенный [CI](.github/workflows/ci.yml) и clean-wheel smoke работают без credentials |

Домен — аналитика CS2-контента. Решения переносятся на DWH-загрузки, локальные
ELT-задачи, обновление отчётности и другие batch-процессы, где корректность и
восстановление важнее модных названий технологий.

![Дашборд детерминированной синтетической нагрузки](docs/assets/pipeline-dashboard.svg)

> **Воспроизводимый showcase (seed 42):** 1 000 логических player-match jobs ·
> 924 опубликованы · 76 заблокированы DQ · 54 восстановлены успешным controlled
> retry · 34 истёкшие попытки перехвачены. Это результаты синтетического демо, а
> не цифры production.

## Демо за 60 секунд

В репозитории только синтетические данные. **Для запуска не нужны FACEIT-токен,
Steam, игра, приватная БД или сетевой доступ.**

В окружении Python 3.11 или 3.12:

```bash
python -m pip install -e .
content-pipeline run --input examples/events.json --db var/control.db --workdir var
content-pipeline status --db var/control.db
content-pipeline outbox --db var/control.db
content-pipeline export --db var/control.db --output var/exports
```

Команды создают SQLite control plane, аудит на уровне попыток, JSON-artifacts
с checksum, опубликованные player-match записи, outbox intents и CSV-витрины с
фиксированной схемой. Повторный запуск того же входа становится no-op.

Полный детерминированный BI-showcase:

```bash
python -m content_pipeline.showcase --output var/showcase --count 1000 --seed 42
```

Он создаёт `showcase.db`, `synthetic-input.json`, `showcase-manifest.json`, девять
аналитических exports, `dashboard.svg` и checksum-деревья `work/artifacts/` и
`work/published/` в `var/showcase/`. Дашборд в начале README — проверенный
синтетический documentation artifact, построенный тем же генератором.

> Установка может обратиться к PyPI, если build tooling отсутствует в кэше.
> После установки само демо работает локально и офлайн.

<details>
<summary>Настройка виртуального окружения</summary>

Windows PowerShell:

```powershell
python -m venv .venv
. .\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
```

macOS / Linux:

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e ".[dev]"
```

</details>

## Технологический стек

| Слой | Что используется | Что это доказывает в портфолио |
|---|---|---|
| Пайплайн и CLI | Python 3.11–3.12, standard library | типизированные контракты, детерминированный ETL/ELT, recovery tooling |
| Control plane | SQLite, WAL, транзакционный SQL | миграции, идемпотентность, leases, optimistic concurrency |
| Аналитика | SQL, dimensional modelling, CSV с фиксированной схемой | facts/dimensions, контроль зерна, DQ, lineage, operational marts |
| BI semantic layer | Power BI-ready модель и DAX | аддитивные меры, взвешенные KPR/HS%, pipeline KPI |
| Доставка и качество | pytest, GitHub Actions, Dependabot | failure-path tests, Windows/Linux matrix, clean-wheel verification |
| Доказательства | JSON receipts, SHA-256, генерируемый SVG-дашборд | проверяемые артефакты и воспроизводимый результат для reviewer |

## Архитектура

```mermaid
flowchart LR
    A[Synthetic event payload] --> B[Проверка контракта]
    B --> C[(SQLite control plane)]
    C --> D[Transform]
    D --> E{DQ gate}
    E -->|ошибка| F[Failure receipt]
    E -->|успех| G[Verified publish]
    G --> H[(Serving marts)]
    G --> I[(Durable outbox intent)]
    H --> J[CSV / BI dashboard]
    C --> K[Status · retry · reprocess]
```

Источником истины остаётся control plane. Наличия файла недостаточно: worker
должен зафиксировать ожидаемые owner, version, checksum, receipt и переход
состояния.

- **Data plane:** raw/curated artifacts, DQ-отчёты, serving rows и CSV.
- **Control plane:** jobs, source revisions, attempts, leases, lineage, recovery
  и outbox intents.

Успешный и аварийный сценарии, а также single-node компромиссы разобраны в
[документе об архитектуре](docs/architecture.md).

## Контракты надёжности

| Риск | Реализованный контракт |
|---|---|
| Повторный ingestion | стабильный business key и идемпотентная текущая source revision |
| Исправленные исходные данные | монотонная история ревизий и downstream-инвалидация |
| Неверный знаменатель | полное число раундов матча, а не только раунды с событиями |
| Дубли source events | обязательные event IDs и blocking uniqueness check до публикации |
| Конкурентный первый запуск | busy timeout и единая сериализованная migration transaction с повторной проверкой версии |
| Конкурирующие workers | transactional claim, source-version/input fence, renewable lease и stale-worker fencing |
| Частичный/битый output | attempt-scoped write, atomic replace, checksum в каталоге и сверка |
| Плохие данные | типизированный DQ-отказ с отчётом; авария валидатора остаётся operational failure |
| Формулы в CSV-тексте | централизованная нейтрализация formula-prefixed строк во всех CSV exports |
| Неконтролируемый local input | лимиты file/job/payload/event/text/date до дорогой обработки |
| Исправление кода/конфига | targeted `reprocess --from-stage` и fingerprints в аудите |
| Дубли доставки | детерминированный outbox id в транзакции с serving state |
| Смешанные query snapshots | каждый export/render материализует нужные витрины из одного SQLite read snapshot |
| Перенос или hostile catalog | переносимые relative artifact URI; absolute и UNC checkpoint paths запрещены |

Файловая система и SQLite **не выдаются за одну распределённую транзакцию**.
Замена файла атомарна на уровне ФС, а запись каталога и переход стадии — внутри
SQLite. База остаётся источником истины; downstream сверяет checksum перед
чтением.

### Ревизии и восстановление

Логический источник хранит один стабильный job identity. Каждый payload получает
монотонный `source_version` и неизменяемый hash. Исправление не затирает прошлую
версию: новая становится текущей и инвалидирует зависимую материализацию.

`retry` повторяет и учитывает только упавшую стадию. Ручной reprocess, новая
ревизия источника и reclaim истёкшей lease сохраняются как отдельные причины
попытки. После изменения кода или контракта перерасчёт
начинается с явной upstream-границы:

```bash
content-pipeline reprocess 1 --from-stage transform --db var/control.db --workdir var
```

Подробнее: [контракты надёжности](docs/reliability.md).

## Аналитический слой

Showcase создаёт star schema и операционные витрины. Duration post-generated из
детерминированной синтетической timing model, поэтому p95 воспроизводим; это **не
runtime benchmark и не production SLA**.

- `dim_date`, `dim_player`, `dim_map`;
- `fact_content_performance` в зерне player-match;
- `fact_pipeline_stage_attempt` в зерне job-stage-attempt;
- `content_performance` с аддитивными kills, headshots и rounds плюс row-level ratios;
- `pipeline_health`, `pipeline_daily_summary`, `stage_reliability`: throughput,
  failures, фактические failed-stage retries, reprocess, source revisions,
  lease reclaims, average и p95 duration.

CSV headers стабильны даже при пустом результате. DAX считает ratio из
аддитивных числителя и знаменателя, а не усредняет готовые проценты. Ключи и
DQ-правила описаны в [модели данных](docs/data-model.md), исполняемый SQL упакован
в `src/content_pipeline/sql/` и проиндексирован из `sql/`, Power BI notes — в
`bi/`.

## FACEIT API и секреты

**Live-коннектора FACEIT в этом репозитории нет.** Пайплайн принимает event-level
контракт. Выдать обычный endpoint метаданных матча за равнозначный источник
kill-events было бы некорректно.

Fixture и showcase всегда работают без токена. Пустой `.env.example` фиксирует
только будущую границу credentials. Любой будущий adapter должен быть
опциональным, читать `FACEIT_API_TOKEN` из окружения, скрывать его в логах и
тестироваться на mocked HTTP. Секретов и данных production-системы здесь нет.

## Что доказано — и что нет

**Исполняемое покрытие:** миграции и schema-version guard; dedup и revisions;
strict input contract и уникальность event IDs; DB-enforced player-match grain; полное число раундов из контракта; claim, heartbeat, expiry, reclaim
и fencing; retry и targeted reprocess; fail-closed DQ; checksum lineage;
идемпотентный publish; outbox intent; fixed-schema exports; clean-wheel install.

**Границы:** это не распределённая платформа, hosted service или весь приватный
production-репозиторий. Кейс не обещает global exactly-once, транзакцию ФС+БД,
live FACEIT ingestion или выдуманные проценты бизнес-эффекта. `outbox --ack`
только имитирует подтверждение внешнего consumer.

SQLite соответствует single-node workload с небольшим числом writers. Для
scale-out metadata логично перенести в PostgreSQL, artifacts — в object storage,
а scheduling/queueing — в отдельные сервисы, когда этого потребуют нагрузка и
операции.

## Проверка для reviewer

```bash
python -m pip install -e ".[dev]"
python scripts/verify_public_repo.py
python -m pytest
python -m build --wheel
python scripts/smoke_wheel.py
```

Boundary verifier проверяет обязательные файлы, локальные ссылки, UTF-8,
внутренние каталоги, absolute local paths и типичные credentials. CI запускает
focused suite и built-wheel smoke на Ubuntu/Windows с Python 3.11/3.12. Точные
результаты и правила их интерпретации собраны в [документе с
доказательствами](docs/evidence.md).

## Карта репозитория

```text
.
├── src/content_pipeline/   # orchestration, contracts, control plane, marts, CLI
├── sql/                    # индекс SQL-контрактов serving layer
├── bi/                     # Power BI model notes и DAX
├── examples/               # только synthetic input
├── tests/                  # behavior и failure paths
├── docs/                   # architecture, model, reliability, visual proof
├── scripts/                # public-boundary и wheel verification
└── .github/workflows/      # cross-platform CI
```

Спроектировал и реализовал [Anton Soltan](https://github.com/shizoid21) — **Data
Engineer** · Analytics Engineer · BI Developer. Лицензия — [MIT](LICENSE). См.
[товарные знаки и отсутствие аффилиации](TRADEMARKS.md).
