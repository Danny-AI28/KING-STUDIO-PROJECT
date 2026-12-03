DELETE FROM silver.ad_impression
WHERE event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');

INSERT INTO silver.ad_impression
SELECT
  event_date,
  event_ts,
  user_pseudo_id,
  platform,
  app_version,
  country,
  ad_impression_ga_session_id,
  ad_impression_mode,
  ad_impression_level,
  ad_impression_ad_network,
  ad_impression_ad_format,
  ad_impression_placement,
  ad_impression_value,
  ad_impression_currency
FROM public.flat_events
WHERE event_name = 'ad_impression'
  AND event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');
