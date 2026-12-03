DELETE FROM silver.ad_reward
WHERE event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');

INSERT INTO silver.ad_reward
SELECT
  event_date,
  event_ts,
  user_pseudo_id,
  platform,
  app_version,
  country,
  ad_reward_ga_session_id,
  ad_reward_ad_unit_code,
  ad_reward_reward_type,
  ad_reward_reward_value
FROM public.flat_events
WHERE event_name = 'ad_reward'
  AND event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');
