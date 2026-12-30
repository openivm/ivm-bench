WITH customer_paths AS (
  SELECT customer_path FROM stg_customer_policy_history
  UNION ALL
  SELECT customer_path FROM stg_customer_preference_history
  UNION ALL
  SELECT customer_path FROM stg_customer_profile_history
  UNION ALL
  SELECT customer_path FROM stg_engagement_capacity_history
  UNION ALL
  SELECT customer_path FROM stg_engagement_observation_events
  UNION ALL
  SELECT customer_path FROM stg_purchase_receipt_events
  UNION ALL
  SELECT customer_path FROM int_customer_channel_flags
  UNION ALL
  SELECT customer_path_norm AS customer_path FROM int_customer_policy_latest
  UNION ALL
  SELECT customer_path FROM int_customer_profile
  UNION ALL
  SELECT customer_path FROM int_engagement_customer_lookup
  UNION ALL
  SELECT customer_path FROM int_engagement_customer_registry
  UNION ALL
  SELECT customer_path FROM int_engagement_observation_latest
  UNION ALL
  SELECT customer_path FROM int_engagement_primary_units
  UNION ALL
  SELECT customer_path FROM int_engagement_receipt_latest
  UNION ALL
  SELECT LOWER('NOT APPLICABLE') AS customer_path
)
SELECT DISTINCT
  customer_path
FROM customer_paths
WHERE
  NOT customer_path IS NULL
