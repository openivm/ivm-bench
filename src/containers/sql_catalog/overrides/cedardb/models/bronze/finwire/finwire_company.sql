-- catalog-override: Parse the fixed-width FINWIRE date with a PostgreSQL format mask.
/* Bronze: parse CMP records from finwire fixed-width lines */
SELECT
  pts,
  TRIM(SUBSTRING(line FROM 19 FOR 60)) AS company_name,
  TRIM(SUBSTRING(line FROM 79 FOR 10)) AS cik,
  TRIM(SUBSTRING(line FROM 89 FOR 4)) AS status,
  TRIM(SUBSTRING(line FROM 93 FOR 2)) AS industry_id,
  TRIM(SUBSTRING(line FROM 95 FOR 4)) AS sp_rating,
  CASE
    WHEN TRIM(SUBSTRING(line FROM 99 FOR 8)) = ''
    THEN NULL
    ELSE CAST(TO_TIMESTAMP(TRIM(SUBSTRING(line FROM 99 FOR 8)), 'YYYYMMDD') AS DATE)
  END AS founding_date,
  TRIM(SUBSTRING(line FROM 107 FOR 80)) AS address_line1,
  TRIM(SUBSTRING(line FROM 187 FOR 80)) AS address_line2,
  TRIM(SUBSTRING(line FROM 267 FOR 12)) AS postal_code,
  TRIM(SUBSTRING(line FROM 279 FOR 25)) AS city,
  TRIM(SUBSTRING(line FROM 304 FOR 20)) AS state_province,
  TRIM(SUBSTRING(line FROM 324 FOR 24)) AS country,
  TRIM(SUBSTRING(line FROM 348 FOR 46)) AS ceo_name,
  TRIM(SUBSTRING(line FROM 394 FOR 150)) AS description
FROM {{ source('tpcdi', 'batch1_finwire') }}
WHERE
  rec_type = 'CMP'
