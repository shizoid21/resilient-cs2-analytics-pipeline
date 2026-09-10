-- Grain: one calendar date spanning synthetic content and orchestration events.
WITH RECURSIVE observed_dates(calendar_date) AS (
  SELECT date(played_at) FROM mart_match_performance
  UNION
  SELECT date(created_at) FROM pipeline_jobs
  UNION
  SELECT date(updated_at) FROM pipeline_jobs
  UNION
  SELECT date(started_at) FROM stage_runs
),
bounds AS (
  SELECT MIN(calendar_date) AS min_date, MAX(calendar_date) AS max_date
  FROM observed_dates
  WHERE calendar_date IS NOT NULL
),
calendar(calendar_date) AS (
  SELECT min_date FROM bounds WHERE min_date IS NOT NULL
  UNION ALL
  SELECT date(calendar_date, '+1 day')
  FROM calendar, bounds
  WHERE calendar_date < max_date
),
calendar_with_iso AS (
  SELECT
    calendar_date,
    date(calendar_date, '-3 days', 'weekday 4') AS iso_thursday
  FROM calendar
)
SELECT
  calendar_date AS date_key,
  calendar_date,
  CAST(strftime('%Y', calendar_date) AS INTEGER) AS year_number,
  CAST((CAST(strftime('%m', calendar_date) AS INTEGER) + 2) / 3 AS INTEGER)
    AS quarter_number,
  CAST(strftime('%m', calendar_date) AS INTEGER) AS month_number,
  CASE strftime('%m', calendar_date)
    WHEN '01' THEN 'January' WHEN '02' THEN 'February'
    WHEN '03' THEN 'March' WHEN '04' THEN 'April'
    WHEN '05' THEN 'May' WHEN '06' THEN 'June'
    WHEN '07' THEN 'July' WHEN '08' THEN 'August'
    WHEN '09' THEN 'September' WHEN '10' THEN 'October'
    WHEN '11' THEN 'November' ELSE 'December'
  END AS month_name,
  CAST(strftime('%Y', iso_thursday) AS INTEGER) AS iso_week_year,
  printf(
    '%02d',
    CAST(
      (CAST(strftime('%j', iso_thursday) AS INTEGER) + 6) / 7
      AS INTEGER
    )
  )
    AS week_number_monday,
  printf(
    '%04d-W%02d',
    CAST(strftime('%Y', iso_thursday) AS INTEGER),
    CAST(
      (CAST(strftime('%j', iso_thursday) AS INTEGER) + 6) / 7
      AS INTEGER
    )
  ) AS iso_year_week,
  ((CAST(strftime('%w', calendar_date) AS INTEGER) + 6) % 7) + 1
    AS day_of_week_number,
  CASE strftime('%w', calendar_date)
    WHEN '1' THEN 'Monday' WHEN '2' THEN 'Tuesday'
    WHEN '3' THEN 'Wednesday' WHEN '4' THEN 'Thursday'
    WHEN '5' THEN 'Friday' WHEN '6' THEN 'Saturday'
    ELSE 'Sunday'
  END AS day_name
FROM calendar_with_iso
ORDER BY calendar_date;
