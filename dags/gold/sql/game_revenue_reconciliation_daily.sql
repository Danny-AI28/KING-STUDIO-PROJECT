CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.game_revenue_reconciliation_daily (
  report_date DATE,
  game_name VARCHAR(128),
  country_code VARCHAR(8),
  ads_spend_usd DOUBLE PRECISION,
  ads_installs BIGINT,
  ads_purchases BIGINT,
  ads_purchase_value_usd DOUBLE PRECISION,
  ga4_dau BIGINT,
  ga4_new_users BIGINT,
  ga4_iap_transactions BIGINT,
  ga4_iap_revenue_usd DOUBLE PRECISION,
  ga4_ad_revenue_usd DOUBLE PRECISION,
  ga4_total_revenue_usd DOUBLE PRECISION,
  revenue_diff_iap_vs_ads_usd DOUBLE PRECISION,
  blended_roas DOUBLE PRECISION,
  updated_at TIMESTAMP
) SORTKEY(report_date);

DELETE FROM gold.game_revenue_reconciliation_daily
WHERE report_date BETWEEN '{{ start_date }}' AND '{{ end_date }}';

INSERT INTO gold.game_revenue_reconciliation_daily
WITH ads_agg AS (
  SELECT
    report_date,
    REGEXP_REPLACE(account_name, ' \\((Android|iOS)\\)$', '') AS game_name,
    country_code,
    ROUND(SUM(COALESCE(spend_usd, 0)), 2) AS ads_spend_usd,
    SUM(COALESCE(installs, 0)) AS ads_installs,
    SUM(COALESCE(purchases, 0)) AS ads_purchases,
    ROUND(SUM(COALESCE(purchase_value_usd, 0)), 2) AS ads_purchase_value_usd
  FROM ads.fact_ad_country_daily
  WHERE report_date BETWEEN '{{ start_date }}' AND '{{ end_date }}'
  GROUP BY 1, 2, 3
),
ga4_agg AS (
  SELECT
    event_date AS report_date,
    game_name,
    country_code,
    SUM(dau) AS ga4_dau,
    SUM(new_users) AS ga4_new_users,
    SUM(iap_transactions) AS ga4_iap_transactions,
    ROUND(SUM(iap_revenue_usd), 2) AS ga4_iap_revenue_usd,
    ROUND(SUM(ad_revenue_usd), 2) AS ga4_ad_revenue_usd,
    ROUND(SUM(total_revenue_usd), 2) AS ga4_total_revenue_usd
  FROM gold.user_daily
  WHERE event_date BETWEEN '{{ start_date }}' AND '{{ end_date }}'
  GROUP BY 1, 2, 3
)
SELECT
  COALESCE(a.report_date, g.report_date) AS report_date,
  COALESCE(a.game_name, g.game_name) AS game_name,
  COALESCE(a.country_code, g.country_code) AS country_code,
  COALESCE(a.ads_spend_usd, 0.0) AS ads_spend_usd,
  COALESCE(a.ads_installs, 0) AS ads_installs,
  COALESCE(a.ads_purchases, 0) AS ads_purchases,
  COALESCE(a.ads_purchase_value_usd, 0.0) AS ads_purchase_value_usd,
  COALESCE(g.ga4_dau, 0) AS ga4_dau,
  COALESCE(g.ga4_new_users, 0) AS ga4_new_users,
  COALESCE(g.ga4_iap_transactions, 0) AS ga4_iap_transactions,
  COALESCE(g.ga4_iap_revenue_usd, 0.0) AS ga4_iap_revenue_usd,
  COALESCE(g.ga4_ad_revenue_usd, 0.0) AS ga4_ad_revenue_usd,
  COALESCE(g.ga4_total_revenue_usd, 0.0) AS ga4_total_revenue_usd,
  ROUND(COALESCE(g.ga4_iap_revenue_usd, 0.0) - COALESCE(a.ads_purchase_value_usd, 0.0), 2) AS revenue_diff_iap_vs_ads_usd,
  ROUND(COALESCE(g.ga4_total_revenue_usd, 0.0) / NULLIF(a.ads_spend_usd, 0), 4) AS blended_roas,
  GETDATE() AS updated_at
FROM ads_agg a
FULL OUTER JOIN ga4_agg g
  ON a.report_date = g.report_date
 AND a.game_name = g.game_name
 AND a.country_code = g.country_code;


GRANT SELECT ON TABLE gold.game_revenue_reconciliation_daily TO superset_user;