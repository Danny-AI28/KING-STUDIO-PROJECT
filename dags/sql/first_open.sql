DELETE FROM silver.first_open
WHERE event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');

INSERT INTO silver.first_open
SELECT
  event_date,
  event_ts,
  user_pseudo_id,
  platform,
  app_version,
  country,
  up_ua_network,
  traffic_source
FROM public.flat_events
WHERE event_name = 'first_open'
  AND event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');
