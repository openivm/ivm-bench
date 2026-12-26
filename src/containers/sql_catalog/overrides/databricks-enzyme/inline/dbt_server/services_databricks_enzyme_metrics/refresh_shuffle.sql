-- catalog-override: engine-only: Match archived Lakeflow update IDs to Databricks pipeline work.
WITH requested AS (
  SELECT * FROM (VALUES {updates}) AS v(run_id, repetition, batch, update_id)
), lineage AS (
  -- A single statement may read many tables. Count it only once per update.
  SELECT DISTINCT r.*, l.workspace_id, l.statement_id
  FROM requested r
  LEFT JOIN system.access.table_lineage l
    ON l.entity_metadata.dlt_pipeline_info.dlt_update_id = r.update_id
    AND l.event_date >= DATE '{since}' AND l.event_date < DATE '{until}'
), work AS (
  SELECT l.*, q.shuffle_read_bytes, q.execution_status, q.compute.type AS compute_type,
         COUNT(*) OVER (PARTITION BY l.workspace_id, l.statement_id) AS associations
  FROM lineage l
  LEFT JOIN system.query.history q
    ON q.workspace_id = l.workspace_id AND q.statement_id = l.statement_id
    AND q.start_time >= DATE '{since}' AND q.start_time < DATE '{until}'
), per_update AS (
  SELECT run_id, repetition, batch, update_id,
         COUNT(workspace_id) AS lineage_rows,
         COUNT(CASE WHEN compute_type = 'WAREHOUSE' THEN 1 END) AS wrappers,
         COUNT(CASE WHEN compute_type IN ('SERVERLESS_COMPUTE', 'CLASSIC_COMPUTE') THEN 1 END) AS statements,
         COUNT(CASE WHEN statement_id IS NOT NULL AND associations > 1 THEN 1 END) AS ambiguous,
         COUNT(CASE WHEN execution_status = 'FINISHED' AND shuffle_read_bytes >= 0
                    AND compute_type IN ('SERVERLESS_COMPUTE', 'CLASSIC_COMPUTE') THEN 1 END) AS measured,
         SUM(CASE WHEN compute_type IN ('SERVERLESS_COMPUTE', 'CLASSIC_COMPUTE')
                  THEN shuffle_read_bytes END) AS shuffle_bytes
  FROM work
  GROUP BY run_id, repetition, batch, update_id
)
SELECT run_id, repetition, batch, COUNT(*) AS expected_updates,
       COUNT(CASE WHEN lineage_rows > 0 THEN 1 END) AS linked_updates,
       COUNT(CASE WHEN statements > 0 THEN 1 END) AS matched_updates,
       SUM(wrappers) AS warehouse_statements, SUM(statements) AS pipeline_statements,
       SUM(measured) AS measured_statements, SUM(ambiguous) AS ambiguous_statements,
       CASE WHEN MIN(statements) > 0 AND SUM(ambiguous) = 0 AND SUM(statements) = SUM(measured)
                   AND SUM(lineage_rows) = SUM(statements) + SUM(wrappers)
            THEN SUM(shuffle_bytes) END AS shuffle_read_bytes
FROM per_update
GROUP BY run_id, repetition, batch
ORDER BY run_id, repetition, batch
