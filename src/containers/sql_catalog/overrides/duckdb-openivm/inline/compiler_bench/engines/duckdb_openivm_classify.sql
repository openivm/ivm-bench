-- catalog-override: engine-only: DuckDB reads the OpenIVM extension catalog to classify a view.
SELECT type FROM "{catalog}".main.openivm_views WHERE COALESCE(view_sql_name, view_name) = '{mv_name}'
  AND (view_catalog IS NULL OR view_catalog = current_database())
  AND (view_schema IS NULL OR view_schema = 'main')
