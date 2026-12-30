SELECT
  s.engagement_registry_key,
  s.event_date,
  s.observation_time,
  s.ingestion_time,
  s.assessment_key
FROM stg_engagement_status_events AS s
INNER JOIN stg_report_date AS r
  ON s.event_date BETWEEN CAST(CAST(r.report_date + INTERVAL (-__history_months__) MONTH AS DATE) AS DATE) + INTERVAL (-27) DAY AND r.report_date
  OR TRY_CAST(s.observation_time AS DATE) BETWEEN CAST(CAST(r.report_date + INTERVAL (-__history_months__) MONTH AS DATE) AS DATE) + INTERVAL (-27) DAY AND r.report_date
