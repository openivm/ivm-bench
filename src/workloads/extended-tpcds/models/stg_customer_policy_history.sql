WITH latest_version AS (
  SELECT
    customer_path,
    policy_type,
    ingestion_time,
    effective_start,
    ROW_NUMBER() OVER (PARTITION BY COALESCE(customer_path, _source_row_id) ORDER BY effective_start DESC, _source_row_id DESC, customer_path DESC, policy_type DESC, ingestion_time DESC) AS rn
  FROM ext_customer_policy_history
  WHERE
    is_current = TRUE AND region_partition = '__REGION__'
)
SELECT
  LOWER(TRIM(customer_path)) AS customer_path,
  NULLIF(TRIM(policy_type), '') AS policy_type,
  ingestion_time,
  effective_start
FROM latest_version
WHERE
  rn = 1
