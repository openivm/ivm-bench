SELECT
  c.date AS report_as_of_date
FROM dim_calendar AS c
INNER JOIN stg_report_date AS r
  ON c.date BETWEEN CAST(r.report_date + INTERVAL (-__history_months__) MONTH AS DATE) AND r.report_date
