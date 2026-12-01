-- catalog-override: engine-only: Lakeflow planning information for the refresh just requested.
SELECT message, CAST(details AS STRING) AS details
FROM event_log(TABLE({mv_name}))
WHERE event_type = 'planning_information' AND timestamp >= timestamp_millis({started_ms})
ORDER BY timestamp DESC
LIMIT 1
