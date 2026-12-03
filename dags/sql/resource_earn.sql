DELETE FROM silver.resource_earn
WHERE event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');

INSERT INTO silver.resource_earn
SELECT
  event_date,
  event_ts,
  user_pseudo_id,
  platform,
  app_version,
  country,
  resource_earn_ga_session_id,
  resource_earn_placement,
  resource_earn_reason,
  resource_earn_resource_name,
  resource_earn_resource_amount,
  resource_earn_resource_balance
FROM public.flat_events
WHERE event_name = 'resource_earn'
  AND event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');
