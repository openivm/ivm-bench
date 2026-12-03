-- catalog-override: engine-only: Drop a test materialized view before advancing the corpus.
DROP MATERIALIZED VIEW IF EXISTS {mv_name}
