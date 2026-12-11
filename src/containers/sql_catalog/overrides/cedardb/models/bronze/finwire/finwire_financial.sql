-- catalog-override: Parse the fixed-width FINWIRE date with a PostgreSQL format mask.
/* Bronze: parse FIN records from finwire fixed-width lines */
WITH s1 AS (
  SELECT
    pts,
    TRIM(SUBSTRING(line FROM 19 FOR 4)) AS year,
    TRIM(SUBSTRING(line FROM 23 FOR 1)) AS quarter,
    TRIM(SUBSTRING(line FROM 24 FOR 8)) AS quarter_start_date,
    TRIM(SUBSTRING(line FROM 32 FOR 8)) AS posting_date,
    TRIM(SUBSTRING(line FROM 40 FOR 17)) AS revenue,
    TRIM(SUBSTRING(line FROM 57 FOR 17)) AS earnings,
    TRIM(SUBSTRING(line FROM 74 FOR 12)) AS eps,
    TRIM(SUBSTRING(line FROM 86 FOR 12)) AS diluted_eps,
    TRIM(SUBSTRING(line FROM 98 FOR 12)) AS margin,
    TRIM(SUBSTRING(line FROM 110 FOR 17)) AS inventory,
    TRIM(SUBSTRING(line FROM 127 FOR 17)) AS assets,
    TRIM(SUBSTRING(line FROM 144 FOR 17)) AS liabilities,
    TRIM(SUBSTRING(line FROM 161 FOR 13)) AS sh_out,
    TRIM(SUBSTRING(line FROM 174 FOR 13)) AS diluted_sh_out,
    TRIM(SUBSTRING(line FROM 187 FOR 60)) AS co_name_or_cik,
    CAST(CASE
      WHEN TRIM(SUBSTRING(line FROM 187 FOR 60)) ~ '^[0-9]+$'
      THEN TRIM(SUBSTRING(line FROM 187 FOR 60))
      ELSE NULL
    END AS BIGINT) AS try_cik
  FROM {{ source('tpcdi', 'batch1_finwire') }}
  WHERE
    rec_type = 'FIN'
)
SELECT
  pts,
  CAST(year AS INT) AS year,
  CAST(quarter AS INT) AS quarter,
  CAST(TO_TIMESTAMP(quarter_start_date, 'YYYYMMDD') AS DATE) AS quarter_start_date,
  CAST(TO_TIMESTAMP(posting_date, 'YYYYMMDD') AS DATE) AS posting_date,
  CAST(revenue AS DOUBLE PRECISION) AS revenue,
  CAST(earnings AS DOUBLE PRECISION) AS earnings,
  CAST(eps AS DOUBLE PRECISION) AS eps,
  CAST(diluted_eps AS DOUBLE PRECISION) AS diluted_eps,
  CAST(margin AS DOUBLE PRECISION) AS margin,
  CAST(inventory AS DOUBLE PRECISION) AS inventory,
  CAST(assets AS DOUBLE PRECISION) AS assets,
  CAST(liabilities AS DOUBLE PRECISION) AS liabilities,
  CAST(sh_out AS BIGINT) AS sh_out,
  CAST(diluted_sh_out AS BIGINT) AS diluted_sh_out,
  try_cik AS cik,
  CASE WHEN try_cik IS NULL THEN co_name_or_cik ELSE NULL END AS company_name
FROM s1
