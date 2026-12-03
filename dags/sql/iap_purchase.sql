DELETE FROM silver.iap_purchase
WHERE event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');

INSERT INTO silver.iap_purchase
SELECT
  event_date,
  event_ts,
  user_pseudo_id,
  platform,
  app_version,
  country,
  iap_purchase_ga_session_id,
  iap_purchase_level,
  iap_purchase_placement,
  iap_purchase_pack_name,
  iap_purchase_currency,
  iap_purchase_price,
  iap_purchase_first_payment
FROM public.flat_events
WHERE event_name = 'iap_purchase'
  AND event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');
