-- Incremental cập nhật bảng cấp Adset và Campaign từ ads.fact_ad_country_daily
DELETE FROM ads.fact_adset_daily
WHERE report_date BETWEEN '{{ start_date }}' AND '{{ end_date }}';

INSERT INTO ads.fact_adset_daily
SELECT
  report_date,
  platform,
  account_id,
  MAX(account_name) AS account_name,
  campaign_id,
  MAX(campaign_name) AS campaign_name,
  adset_id,
  MAX(adset_name) AS adset_name,
  ROUND(SUM(COALESCE(spend_usd, spend)), 2) AS spend_usd,
  SUM(COALESCE(impressions, 0)) AS impressions,
  SUM(COALESCE(clicks, 0)) AS clicks,
  SUM(COALESCE(installs, 0)) AS installs,
  SUM(COALESCE(purchases, 0)) AS purchases,
  ROUND(SUM(COALESCE(purchase_value_usd, purchase_value)), 2) AS purchase_value_usd,
  GETDATE() AS updated_at
FROM ads.fact_ad_country_daily
WHERE report_date BETWEEN '{{ start_date }}' AND '{{ end_date }}'
GROUP BY report_date, platform, account_id, campaign_id, adset_id;

DELETE FROM ads.fact_campaign_daily
WHERE report_date BETWEEN '{{ start_date }}' AND '{{ end_date }}';

INSERT INTO ads.fact_campaign_daily
SELECT
  report_date,
  platform,
  account_id,
  MAX(account_name) AS account_name,
  campaign_id,
  MAX(campaign_name) AS campaign_name,
  ROUND(SUM(COALESCE(spend_usd, spend)), 2) AS spend_usd,
  SUM(COALESCE(impressions, 0)) AS impressions,
  SUM(COALESCE(clicks, 0)) AS clicks,
  SUM(COALESCE(installs, 0)) AS installs,
  SUM(COALESCE(purchases, 0)) AS purchases,
  ROUND(SUM(COALESCE(purchase_value_usd, purchase_value)), 2) AS purchase_value_usd,
  GETDATE() AS updated_at
FROM ads.fact_ad_country_daily
WHERE report_date BETWEEN '{{ start_date }}' AND '{{ end_date }}'
GROUP BY report_date, platform, account_id, campaign_id;
