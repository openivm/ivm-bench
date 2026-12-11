-- catalog-override: Preserve floating-point yield division with a guard on the variable denominator.
SELECT
  s.sk_security_id,
  s.sk_company_id,
  dmh.dm_date AS sk_date_id,
  CAST((
    CAST(s.dividend AS DOUBLE PRECISION) / NULLIF(dmh.dm_close, 0)
  ) AS DOUBLE PRECISION) / 100 AS yield,
  fifty_two_week_high,
  fifty_two_week_high_date AS sk_fifty_two_week_high_date,
  fifty_two_week_low,
  fifty_two_week_low_date AS sk_fifty_two_week_low_date,
  dm_close AS closeprice,
  dm_high AS dayhigh,
  dm_low AS daylow,
  dm_vol AS volume
FROM {{ ref("daily_market") }} AS dmh
JOIN {{ ref("dim_security") }} AS s
  ON s.symbol = dmh.dm_s_symb
  AND dmh.dm_date BETWEEN s.effective_timestamp AND s.end_timestamp
LEFT JOIN {{ ref("wrk_company_financials") }} AS f
  USING (sk_company_id)
