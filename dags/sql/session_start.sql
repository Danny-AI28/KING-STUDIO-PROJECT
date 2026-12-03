DELETE FROM silver.session_start
WHERE event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');

INSERT INTO silver.session_start
SELECT
  event_date,
  event_ts,
  user_pseudo_id,
  platform,
  app_version,
  country,
  session_start_ga_session_id,
  session_start_session_engaged
FROM public.flat_events
WHERE event_name = 'session_start'
  AND event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');
