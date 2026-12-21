-- catalog-override: The two-argument ROUND overload in Materialize takes NUMERIC.
ROUND(CAST({column} AS NUMERIC), 10) AS {column}
