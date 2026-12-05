CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.ua_roas_daily (
  report_date DATE,
  game_name VARCHAR(128),
  platform VARCHAR(16),
  country_code VARCHAR(8),
  campaign_id VARCHAR(40),
  campaign_name VARCHAR(512),
  spend_usd DOUBLE PRECISION,
  impressions BIGINT,
  clicks BIGINT,
  installs BIGINT,
  purchases BIGINT,
  ads_purchase_value_usd DOUBLE PRECISION,
  ctr DOUBLE PRECISION,
  cpc_usd DOUBLE PRECISION,
  cpi_usd DOUBLE PRECISION,
  ads_roas DOUBLE PRECISION,
  updated_at TIMESTAMP
) SORTKEY(report_date);

DELETE FROM gold.ua_roas_daily
WHERE report_date BETWEEN '{{ start_date }}' AND '{{ end_date }}';

INSERT INTO gold.ua_roas_daily
SELECT
  report_date,
  REGEXP_REPLACE(MAX(account_name), ' \\((Android|iOS)\\)$', '') AS game_name,
  platform,
  country_code,
  campaign_id,
  MAX(campaign_name) AS campaign_name,
  ROUND(SUM(COALESCE(spend_usd, 0)), 2) AS spend_usd,
  SUM(COALESCE(impressions, 0)) AS impressions,
  SUM(COALESCE(clicks, 0)) AS clicks,
  SUM(COALESCE(installs, 0)) AS installs,
  SUM(COALESCE(purchases, 0)) AS purchases,
  ROUND(SUM(COALESCE(purchase_value_usd, 0)), 2) AS ads_purchase_value_usd,
  ROUND(SUM(COALESCE(clicks, 0))::DOUBLE PRECISION / NULLIF(SUM(COALESCE(impressions, 0)), 0), 6) AS ctr,
  ROUND(SUM(COALESCE(spend_usd, 0)) / NULLIF(SUM(COALESCE(clicks, 0)), 0), 4) AS cpc_usd,
  ROUND(SUM(COALESCE(spend_usd, 0)) / NULLIF(SUM(COALESCE(installs, 0)), 0), 4) AS cpi_usd,
  ROUND(SUM(COALESCE(purchase_value_usd, 0)) / NULLIF(SUM(COALESCE(spend_usd, 0)), 0), 4) AS ads_roas,
  GETDATE() AS updated_at
FROM ads.fact_ad_country_daily
WHERE report_date BETWEEN '{{ start_date }}' AND '{{ end_date }}'
GROUP BY report_date, platform, country_code, campaign_id;

GRANT SELECT ON TABLE gold.ua_roas_daily TO superset_user;
