# Power BI semantic layer

The offline showcase exports three dimensions, two facts, one backward-
compatible flat mart, and three operational marts as UTF-8 CSV. Empty datasets
still contain the exact headers, so a refresh never has to infer a changing
schema. One export command materializes
all nine marts from a single SQLite snapshot before writing them. Text that a
spreadsheet could interpret as a formula is apostrophe-prefixed in CSV only;
the stored and queried values remain unchanged.

## Model and grain

| Table | Grain | Purpose |
|---|---|---|
| `fact_content_performance` | current published source revision × player-match | kills, true match rounds, headshots and lineage |
| `fact_pipeline_stage_attempt` | job × source revision × stage × attempt | persisted attempt lifecycle, trigger cause, failures, abandoned leases, durations and fingerprints |
| `dim_date` | calendar date | calendar attributes and boundary-safe ISO year-week slicing |
| `dim_player` | synthetic player | content analysis |
| `dim_map` | normalized map | content analysis |
| `pipeline_health` | current logical job | terminal state and attempt rollups |
| `pipeline_daily_summary` | registration cohort date | throughput and publish rate |
| `stage_reliability` | stage | failure, true retry and reclaim rates plus p95 duration |
| `content_performance` | current published player-match | backward-compatible flat serving projection |

Recommended one-to-many relationships:

- `dim_date[date_key]` → `fact_content_performance[played_date_key]`;
- `dim_date[date_key]` → `fact_pipeline_stage_attempt[started_date_key]`;
- `dim_player[player_id]` → `fact_content_performance[player_id]`;
- `dim_map[map_key]` → `fact_content_performance[map_key]`.

Keep `pipeline_health`, `pipeline_daily_summary` and `stage_reliability` as
purpose-built serving tables rather than joining them into the content fact.

## Measures and report layout

[`measures.dax`](measures.dax) calculates weighted KPR as `SUM(kills) /
SUM(round_count)`, avoiding the average-of-averages error. It also defines
publish rate, DQ blocks, true failed-stage retries, failure/abandonment rates and
p95 latency. Both the exported serving mart and the DAX measure use the
nearest-rank definition of p95.
The retry measures count only attempts whose persisted cause is `retry`;
reprocessing, source revisions, and lease reclaims have separate measures.

A useful two-page report is:

1. **Pipeline operations** — registered/published/failed cohort throughput,
   attempt outcomes by stage, exact retry/reclaim rates and p95 duration.
2. **Content performance** — weighted KPR and headshot percent by date, player
   and map, with drill-through to `source_key` and `artifact_sha256`.

The repository preview in `docs/assets/pipeline-dashboard.svg` is generated
from the same exported facts using deterministic synthetic data. It is not a
mock of production metrics.
