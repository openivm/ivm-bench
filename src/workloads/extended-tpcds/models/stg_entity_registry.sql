SELECT
  registry_key,
  account_id,
  LOWER(TRIM(entity_path)) AS entity_path,
  LOWER(TRIM(entity_type)) AS entity_type,
  ROW_NUMBER() OVER (PARTITION BY registry_key ORDER BY effective_start DESC, account_id DESC, entity_path DESC, entity_type DESC) AS rn
FROM ext_entity_registry
WHERE
  region_partition = '__REGION__'
