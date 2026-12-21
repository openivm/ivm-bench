-- catalog-override: Keep float verification strict; SQLGlot renders Spark CAST as Databricks TRY_CAST.
ROUND(CAST({column} AS DOUBLE), 10) AS {column}
