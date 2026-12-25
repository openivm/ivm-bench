WITH latest_version AS (
  SELECT
    customer_path,
    preference_sku,
    preference_type,
    ingestion_time,
    effective_start,
    ROW_NUMBER() OVER (PARTITION BY customer_path ORDER BY effective_start DESC, _source_row_id DESC, preference_sku DESC, preference_type DESC, ingestion_time DESC) AS rn
  FROM ext_customer_preference_history
  WHERE
    is_current = TRUE AND region_partition = '__REGION__'
)
SELECT
  LOWER(TRIM(customer_path)) AS customer_path,
  TRIM(preference_sku) AS preference_sku,
  TRIM(preference_type) AS preference_type,
  ingestion_time,
  effective_start
FROM latest_version
WHERE
  rn = 1
