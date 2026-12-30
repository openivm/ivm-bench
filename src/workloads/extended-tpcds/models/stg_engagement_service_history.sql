WITH latest_version AS (
  SELECT
    engagement_path,
    service_role,
    effective_start,
    ROW_NUMBER() OVER (PARTITION BY engagement_path ORDER BY effective_start DESC, _source_row_id DESC, service_role DESC) AS rn
  FROM ext_engagement_service_history
  WHERE
    is_current = TRUE AND region_partition = '__REGION__'
)
SELECT
  LOWER(TRIM(engagement_path)) AS engagement_path,
  NULLIF(TRIM(service_role), '') AS service_role,
  effective_start
FROM latest_version
WHERE
  rn = 1
