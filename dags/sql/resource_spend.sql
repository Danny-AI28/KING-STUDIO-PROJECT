DELETE FROM silver.resource_spend
WHERE event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');

INSERT INTO silver.resource_spend
SELECT
  event_date,
  event_ts,
  user_pseudo_id,
  platform,
  app_version,
  country,
  resource_spend_ga_session_id,
  resource_spend_placement,
  resource_spend_reason,
  resource_spend_resource_name,
  resource_spend_resource_amount,
  resource_spend_resource_balance
FROM public.flat_events
WHERE event_name = 'resource_spend'
  AND event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');
