-- Grain: one current, published player-match source revision.
-- Serving-friendly projection; use fact_content_performance for a star schema.
SELECT
  source_key,
  source_version,
  match_id,
  player_id,
  player,
  map_name,
  played_at,
  event_count,
  round_count,
  kills,
  headshots,
  ROUND(1.0 * kills / NULLIF(round_count, 0), 3) AS kills_per_round,
  ROUND(100.0 * headshots / NULLIF(kills, 0), 1) AS headshot_pct,
  published_at
FROM mart_match_performance
ORDER BY played_at, source_key;
