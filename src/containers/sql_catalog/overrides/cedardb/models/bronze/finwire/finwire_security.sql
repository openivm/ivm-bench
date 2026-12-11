-- catalog-override: Parse the fixed-width FINWIRE date with a PostgreSQL format mask.
/* Bronze: parse SEC records from finwire fixed-width lines */
WITH s1 AS (
  SELECT
    pts,
    TRIM(SUBSTRING(line FROM 19 FOR 15)) AS symbol,
    TRIM(SUBSTRING(line FROM 34 FOR 6)) AS issue_type,
    TRIM(SUBSTRING(line FROM 40 FOR 4)) AS status,
    TRIM(SUBSTRING(line FROM 44 FOR 70)) AS name,
    TRIM(SUBSTRING(line FROM 114 FOR 6)) AS ex_id,
    TRIM(SUBSTRING(line FROM 120 FOR 13)) AS sh_out,
    TRIM(SUBSTRING(line FROM 133 FOR 8)) AS first_trade_date,
    TRIM(SUBSTRING(line FROM 141 FOR 8)) AS first_exchange_date,
    TRIM(SUBSTRING(line FROM 149 FOR 12)) AS dividend,
    TRIM(SUBSTRING(line FROM 161 FOR 60)) AS co_name_or_cik,
    CAST(CASE
      WHEN TRIM(SUBSTRING(line FROM 161 FOR 60)) ~ '^[0-9]+$'
      THEN TRIM(SUBSTRING(line FROM 161 FOR 60))
      ELSE NULL
    END AS BIGINT) AS try_cik
  FROM {{ source('tpcdi', 'batch1_finwire') }}
  WHERE
    rec_type = 'SEC'
)
SELECT
  pts,
  symbol,
  issue_type,
  status,
  name,
  ex_id,
  CAST(sh_out AS BIGINT) AS sh_out,
  CAST(TO_TIMESTAMP(first_trade_date, 'YYYYMMDD') AS DATE) AS first_trade_date,
  CAST(TO_TIMESTAMP(first_exchange_date, 'YYYYMMDD') AS DATE) AS first_exchange_date,
  CAST(dividend AS DOUBLE PRECISION) AS dividend,
  try_cik AS cik,
  CASE WHEN try_cik IS NULL THEN co_name_or_cik ELSE NULL END AS company_name
FROM s1
