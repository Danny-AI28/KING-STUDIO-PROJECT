CREATE SCHEMA IF NOT EXISTS ads;

CREATE TABLE IF NOT EXISTS ads.fact_ad_country_daily (
  report_date DATE,
  platform VARCHAR(10),
  account_id VARCHAR(40),
  account_name VARCHAR(256),
  account_currency VARCHAR(8),
  campaign_id VARCHAR(40),
  campaign_name VARCHAR(512),
  adset_id VARCHAR(40),
  adset_name VARCHAR(512),
  ad_id VARCHAR(40),
  ad_name VARCHAR(512),
  country_code VARCHAR(8),
  spend DOUBLE PRECISION,
  impressions BIGINT,
  clicks BIGINT,
  installs BIGINT,
  purchases BIGINT,
  purchase_value DOUBLE PRECISION,
  extracted_at TIMESTAMP,
  spend_usd DOUBLE PRECISION,
  purchase_value_usd DOUBLE PRECISION
) DISTKEY(account_id) SORTKEY(report_date);

CREATE TABLE IF NOT EXISTS ads.fact_adset_daily (
  report_date DATE,
  platform VARCHAR(10),
  account_id VARCHAR(40),
  account_name VARCHAR(256),
  campaign_id VARCHAR(40),
  campaign_name VARCHAR(512),
  adset_id VARCHAR(40),
  adset_name VARCHAR(512),
  spend_usd DOUBLE PRECISION,
  impressions BIGINT,
  clicks BIGINT,
  installs BIGINT,
  purchases BIGINT,
  purchase_value_usd DOUBLE PRECISION,
  updated_at TIMESTAMP
) DISTKEY(account_id) SORTKEY(report_date);

CREATE TABLE IF NOT EXISTS ads.fact_campaign_daily (
  report_date DATE,
  platform VARCHAR(10),
  account_id VARCHAR(40),
  account_name VARCHAR(256),
  campaign_id VARCHAR(40),
  campaign_name VARCHAR(512),
  spend_usd DOUBLE PRECISION,
  impressions BIGINT,
  clicks BIGINT,
  installs BIGINT,
  purchases BIGINT,
  purchase_value_usd DOUBLE PRECISION,
  updated_at TIMESTAMP
) DISTKEY(account_id) SORTKEY(report_date);
