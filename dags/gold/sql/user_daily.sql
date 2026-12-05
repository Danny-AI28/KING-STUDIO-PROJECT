CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.user_daily (
  event_date DATE,
  game_name VARCHAR(128),
  platform VARCHAR(32),
  country_code VARCHAR(8),
  dau BIGINT,
  new_users BIGINT,
  sessions BIGINT,
  engaged_sessions BIGINT,
  engagement_minutes DOUBLE PRECISION,
  levels_started BIGINT,
  levels_ended BIGINT,
  levels_won BIGINT,
  win_rate DOUBLE PRECISION,
  ad_impressions BIGINT,
  ad_revenue_usd DOUBLE PRECISION,
  iap_transactions BIGINT,
  iap_revenue_usd DOUBLE PRECISION,
  total_revenue_usd DOUBLE PRECISION,
  arpdau_usd DOUBLE PRECISION,
  updated_at TIMESTAMP
) SORTKEY(event_date);

DELETE FROM gold.user_daily
WHERE event_date BETWEEN '{{ start_date }}' AND '{{ end_date }}';

INSERT INTO gold.user_daily
WITH base AS (
  SELECT
    event_date,
    CASE
      WHEN app_id = 'com.king.candycrushsaga' THEN 'Candy Crush Saga'
      ELSE COALESCE(app_id, 'UNKNOWN')
    END AS game_name,
    UPPER(COALESCE(platform, 'UNKNOWN')) AS platform,
    CASE
      WHEN country = 'United States' THEN 'US'
      ELSE LEFT(UPPER(COALESCE(country, 'UNKNOWN')), 8)
    END AS country_code,
    COUNT(DISTINCT user_pseudo_id) AS dau,
    COUNT(DISTINCT CASE WHEN event_name = 'first_open' THEN user_pseudo_id END) AS new_users,
    SUM(CASE WHEN event_name = 'session_start' THEN 1 ELSE 0 END) AS sessions,
    SUM(CASE WHEN event_name = 'session_start' THEN COALESCE(session_start_session_engaged, 0) ELSE 0 END) AS engaged_sessions,
    ROUND(SUM(CASE WHEN event_name = 'user_engagement' THEN COALESCE(user_engagement_engagement_time_msec, 0) ELSE 0 END)::DOUBLE PRECISION / 60000.0, 2) AS engagement_minutes,
    SUM(CASE WHEN event_name = 'level_start' THEN 1 ELSE 0 END) AS levels_started,
    SUM(CASE WHEN event_name = 'level_end' THEN 1 ELSE 0 END) AS levels_ended,
    SUM(CASE WHEN event_name = 'level_end' AND LOWER(COALESCE(level_end_result, '')) = 'win' THEN 1 ELSE 0 END) AS levels_won,
    SUM(CASE WHEN event_name = 'ad_impression' THEN 1 ELSE 0 END) AS ad_impressions,
    ROUND(SUM(CASE WHEN event_name = 'ad_impression' THEN COALESCE(ad_impression_value, 0) ELSE 0 END), 4) AS ad_revenue_usd,
    SUM(CASE WHEN event_name = 'in_app_purchase' THEN 1 ELSE 0 END) AS iap_transactions,
    ROUND(SUM(CASE WHEN event_name = 'in_app_purchase' THEN COALESCE(event_value_in_usd, 0) ELSE 0 END), 4) AS iap_revenue_usd
  FROM public.flat_events
  WHERE event_date BETWEEN '{{ start_date }}' AND '{{ end_date }}'
  GROUP BY 1, 2, 3, 4
)
SELECT
  event_date,
  game_name,
  platform,
  country_code,
  dau,
  new_users,
  sessions,
  engaged_sessions,
  engagement_minutes,
  levels_started,
  levels_ended,
  levels_won,
  ROUND(levels_won::DOUBLE PRECISION / NULLIF(levels_ended, 0), 4) AS win_rate,
  ad_impressions,
  ad_revenue_usd,
  iap_transactions,
  iap_revenue_usd,
  ROUND(ad_revenue_usd + iap_revenue_usd, 4) AS total_revenue_usd,
  ROUND((ad_revenue_usd + iap_revenue_usd) / NULLIF(dau, 0), 4) AS arpdau_usd,
  GETDATE() AS updated_at
FROM base;

GRANT SELECT ON TABLE gold.user_daily TO superset_user;

