-- catalog-override: The staged customer tier is a PostgreSQL SMALLINT.
UPDATE {table_relation} SET tier = CASE
  WHEN tier IS NULL
  THEN NULL
  ELSE CAST((
    (
      CAST(tier AS INT) + 1
    ) % NULLIF(100, 0)
  ) AS SMALLINT)
END
WHERE
  ABS(
    (
      (
        COALESCE(customerid, 0) % NULLIF(1000000, 0)
      ) * 2654435761 + {batch_offset}
    ) % NULLIF(1000000, 0)
  ) >= {start}
  AND ABS(
    (
      (
        COALESCE(customerid, 0) % NULLIF(1000000, 0)
      ) * 2654435761 + {batch_offset}
    ) % NULLIF(1000000, 0)
  ) < {end};
