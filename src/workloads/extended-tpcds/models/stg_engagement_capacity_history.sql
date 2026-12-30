WITH latest_version AS (
  SELECT
    engagement_path,
    customer_path,
    relationship_type,
    reported_units,
    allocated_units,
    effective_start,
    ROW_NUMBER() OVER (PARTITION BY engagement_path ORDER BY effective_start DESC, _source_row_id DESC, customer_path DESC, relationship_type DESC, reported_units DESC, allocated_units DESC) AS rn
  FROM ext_engagement_capacity_history
  WHERE
    is_current = TRUE AND region_partition = '__REGION__'
)
SELECT
  LOWER(TRIM(engagement_path)) AS engagement_path,
  LOWER(TRIM(customer_path)) AS customer_path,
  LOWER(TRIM(relationship_type)) AS relationship_type,
  reported_units,
  TRY_CAST(allocated_units AS DOUBLE) AS allocated_units,
  effective_start
FROM latest_version
WHERE
  rn = 1
