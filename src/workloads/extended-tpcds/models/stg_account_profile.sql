WITH latest_version AS (
  SELECT
    account_id,
    loyalty_household_id,
    household_id,
    effective_start,
    ingestion_time,
    offer_type,
    usage_type,
    household_type,
    region_group,
    sales_area,
    country_name,
    household_category,
    household_segment,
    household_subcategory,
    household_vertical,
    membership_number,
    membership_name,
    is_priority,
    household_name_translated,
    household_name_raw,
    household_name_secondary,
    household_name,
    ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY effective_start DESC, _source_row_id DESC, loyalty_household_id DESC, household_id DESC, ingestion_time DESC, offer_type DESC, usage_type DESC, household_type DESC, region_group DESC, sales_area DESC, country_name DESC, household_category DESC, household_segment DESC, household_subcategory DESC, household_vertical DESC, membership_number DESC, membership_name DESC, is_priority DESC, household_name_translated DESC, household_name_raw DESC, household_name_secondary DESC, household_name DESC) AS rn
  FROM ext_account_profile
  WHERE
    is_current = TRUE
)
SELECT
  account_id,
  loyalty_household_id,
  household_id,
  effective_start,
  ingestion_time,
  offer_type,
  usage_type,
  household_type,
  region_group,
  sales_area,
  country_name,
  household_category,
  household_segment,
  household_subcategory,
  household_vertical,
  membership_number,
  membership_name,
  is_priority,
  COALESCE(
    NULLIF(household_name_translated, ''),
    NULLIF(household_name_raw, ''),
    NULLIF(household_name_secondary, ''),
    NULLIF(household_name, '')
  ) AS household_display_name
FROM latest_version
WHERE
  rn = 1
