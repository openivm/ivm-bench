WITH latest_version AS (
  SELECT
    customer_path,
    platform_name,
    reported_platform,
    parent_capacity,
    parent_limit,
    customer_segment,
    customer_segment_detail,
    store_active,
    catalog_active,
    web_active,
    ingestion_time,
    effective_start,
    ROW_NUMBER() OVER (PARTITION BY customer_path ORDER BY effective_start DESC, _source_row_id DESC, platform_name DESC, reported_platform DESC, parent_capacity DESC, parent_limit DESC, customer_segment DESC, customer_segment_detail DESC, store_active DESC, catalog_active DESC, web_active DESC, ingestion_time DESC) AS rn
  FROM ext_customer_profile_history
  WHERE
    is_current = TRUE AND region_partition = '__REGION__'
)
SELECT
  LOWER(TRIM(customer_path)) AS customer_path,
  platform_name,
  NULLIF(TRIM(reported_platform), '') AS reported_platform,
  parent_capacity,
  parent_limit,
  customer_segment,
  customer_segment_detail,
  store_active,
  catalog_active,
  web_active,
  ingestion_time,
  effective_start
FROM latest_version
WHERE
  rn = 1
