DELETE FROM silver.user_engagement
WHERE event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');

INSERT INTO silver.user_engagement
SELECT
  event_date,
  event_ts,
  user_pseudo_id,
  platform,
  app_version,
  country,
  user_engagement_ga_session_id,
  user_engagement_engagement_time_msec
FROM public.flat_events
WHERE event_name = 'user_engagement'
  AND event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');
