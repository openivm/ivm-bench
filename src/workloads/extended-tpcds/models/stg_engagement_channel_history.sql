WITH latest_version AS (
  SELECT
    assessment_key,
    store_eligibility,
    catalog_eligibility,
    web_eligibility,
    ingestion_time,
    effective_start,
    ROW_NUMBER() OVER (PARTITION BY assessment_key ORDER BY effective_start DESC, _source_row_id DESC, store_eligibility DESC, catalog_eligibility DESC, web_eligibility DESC, ingestion_time DESC) AS rn
  FROM ext_engagement_channel_history
  WHERE
    is_current = TRUE AND region_partition = '__REGION__'
)
SELECT
  assessment_key,
  LOWER(TRIM(store_eligibility)) AS store_eligibility,
  LOWER(TRIM(catalog_eligibility)) AS catalog_eligibility,
  LOWER(TRIM(web_eligibility)) AS web_eligibility,
  ingestion_time,
  effective_start
FROM latest_version
WHERE
  rn = 1
