-- catalog-override: engine-only: DuckDB OpenIVM links refresh strategy and committed maintenance SQL by refresh ID.
WITH latest_refresh AS (
    SELECT profile.refresh_id
    FROM openivm_refresh_profile profile
    JOIN openivm_views mv USING (view_name)
    WHERE mv.view_catalog = current_database() AND mv.view_schema = 'main'
      AND mv.view_sql_name = '{mv_name}' AND profile.step_name = 'total_refresh'
    ORDER BY profile.profile_timestamp DESC
    LIMIT 1
)
SELECT s.stmt_order, s.sql,
       CASE
           WHEN starts_with(profile.detail, 'full_recompute=true;')
             OR starts_with(profile.detail, 'refresh_type=FULL_REFRESH;') THEN 'full'
           WHEN starts_with(profile.detail, 'refresh_type=')
            AND NOT starts_with(profile.detail, 'refresh_type=UNKNOWN;') THEN 'incremental'
       END AS observed_refresh
FROM openivm_compiled_statements s
JOIN openivm_compiled_programs p USING (view_name, operation, version)
JOIN latest_refresh r ON r.refresh_id = p.last_compilation_id
LEFT JOIN openivm_refresh_profile profile ON profile.refresh_id = r.refresh_id
    AND profile.step_name = 'generate_refresh_sql.dispatch'
WHERE p.operation = 'refresh' AND p.last_outcome = 'committed'
ORDER BY s.stmt_order
