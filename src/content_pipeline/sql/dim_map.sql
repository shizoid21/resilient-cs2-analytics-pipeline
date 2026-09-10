-- Grain: one normalized map key referenced by the current published mart.
SELECT
  LOWER(TRIM(map_name)) AS map_key,
  MIN(map_name) AS map_name,
  COUNT(*) AS published_player_matches
FROM mart_match_performance
GROUP BY LOWER(TRIM(map_name))
ORDER BY map_key;
