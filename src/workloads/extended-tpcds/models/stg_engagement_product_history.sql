WITH latest_version AS (
  SELECT
    engagement_path,
    product_version,
    product_tier,
    effective_start,
    ROW_NUMBER() OVER (PARTITION BY engagement_path ORDER BY effective_start DESC, _source_row_id DESC, product_version DESC, product_tier DESC) AS rn
  FROM ext_engagement_product_history
  WHERE
    is_current = TRUE AND region_partition = '__REGION__'
)
SELECT
  LOWER(TRIM(engagement_path)) AS engagement_path,
  UPPER(TRIM(product_version)) AS product_version,
  UPPER(TRIM(product_tier)) AS product_tier,
  effective_start
FROM latest_version
WHERE
  rn = 1
