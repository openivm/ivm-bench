WITH latest_version AS (
  SELECT
    engagement_path,
    activity_mode,
    effective_start,
    ROW_NUMBER() OVER (PARTITION BY engagement_path ORDER BY effective_start DESC, _source_row_id DESC, activity_mode DESC) AS rn
  FROM ext_engagement_activity_history
  WHERE
    is_current = TRUE AND region_partition = '__REGION__'
)
SELECT
  LOWER(TRIM(engagement_path)) AS engagement_path,
  LOWER(TRIM(activity_mode)) AS activity_mode,
  effective_start
FROM latest_version
WHERE
  rn = 1
