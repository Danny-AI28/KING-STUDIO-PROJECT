CREATE SCHEMA IF NOT EXISTS gold;

DROP TABLE IF EXISTS gold.cost_monitoring__staging;

CREATE TABLE gold.cost_monitoring__staging SORTKEY(report_date) AS
WITH daily_ads AS (
  SELECT
    report_date,
    REGEXP_REPLACE(account_name, ' \\((Android|iOS)\\)$', '') AS game_name,
    platform,
    ROUND(SUM(COALESCE(spend_usd, 0)), 2) AS spend_usd,
    SUM(COALESCE(installs, 0)) AS installs,
    COUNT(*) AS ads_row_count
  FROM ads.fact_ad_country_daily
  GROUP BY 1, 2, 3
),
with_window AS (
  SELECT
    report_date,
    game_name,
    platform,
    spend_usd,
    installs,
    ads_row_count,
    LAG(spend_usd) OVER (PARTITION BY game_name, platform ORDER BY report_date) AS prev_day_spend_usd,
    ROUND(AVG(spend_usd) OVER (
      PARTITION BY game_name, platform
      ORDER BY report_date
      ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
    ), 2) AS avg_7d_spend_usd
  FROM daily_ads
)
SELECT
  report_date,
  game_name,
  platform,
  spend_usd,
  prev_day_spend_usd,
  avg_7d_spend_usd,
  ROUND((spend_usd - avg_7d_spend_usd) / NULLIF(avg_7d_spend_usd, 0), 4) AS pct_change_vs_avg_7d,
  CASE
    WHEN avg_7d_spend_usd IS NULL OR avg_7d_spend_usd = 0 THEN 'BASELINE'
    WHEN (spend_usd - avg_7d_spend_usd) / avg_7d_spend_usd >= 0.30 THEN 'SPIKE'
    WHEN (spend_usd - avg_7d_spend_usd) / avg_7d_spend_usd <= -0.30 THEN 'DROP'
    ELSE 'NORMAL'
  END AS anomaly_flag,
  installs,
  ads_row_count,
  GETDATE() AS updated_at
FROM with_window;

DROP TABLE IF EXISTS gold.cost_monitoring;
ALTER TABLE gold.cost_monitoring__staging RENAME TO cost_monitoring;

GRANT SELECT ON TABLE gold.cost_monitoring TO superset_user;
