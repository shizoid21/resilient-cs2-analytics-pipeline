-- Grain: one player referenced by the current published mart (Type 1 name).
WITH ranked AS (
  SELECT
    player_id,
    player AS player_name,
    MIN(played_at) OVER (PARTITION BY player_id) AS first_played_at,
    MAX(played_at) OVER (PARTITION BY player_id) AS last_played_at,
    ROW_NUMBER() OVER (
      PARTITION BY player_id ORDER BY played_at DESC, source_key DESC
    ) AS recency_rank
  FROM mart_match_performance
)
SELECT player_id,player_name,first_played_at,last_played_at
FROM ranked
WHERE recency_rank=1
ORDER BY player_id;
