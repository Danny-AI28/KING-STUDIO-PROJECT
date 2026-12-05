CREATE SCHEMA IF NOT EXISTS gold;

DROP TABLE IF EXISTS gold.cohort_roas_d7__staging;

CREATE TABLE gold.cohort_roas_d7__staging SORTKEY(install_date) AS
WITH user_cohort AS (
  SELECT
    user_pseudo_id,
    MIN(event_date) AS install_date,
    CASE
      WHEN MAX(app_id) = 'com.king.candycrushsaga' THEN 'Candy Crush Saga'
      ELSE COALESCE(MAX(app_id), 'UNKNOWN')
    END AS game_name,
    CASE
      WHEN MAX(country) = 'United States' THEN 'US'
      ELSE LEFT(UPPER(COALESCE(MAX(country), 'UNKNOWN')), 8)
    END AS country_code
  FROM public.flat_events
  WHERE event_name = 'first_open'
  GROUP BY user_pseudo_id
),
cohort_base AS (
  SELECT
    install_date,
    game_name,
    country_code,
    COUNT(DISTINCT user_pseudo_id) AS cohort_users
  FROM user_cohort
  GROUP BY 1, 2, 3
),
cohort_retention AS (
  SELECT
    c.install_date,
    c.game_name,
    c.country_code,
    COUNT(DISTINCT s.user_pseudo_id) AS d7_retained_users
  FROM user_cohort c
  INNER JOIN silver.session_start s
    ON s.user_pseudo_id = c.user_pseudo_id
   AND s.event_date = DATEADD(day, 7, c.install_date)
  GROUP BY 1, 2, 3
),
cohort_revenue AS (
  SELECT
    c.install_date,
    c.game_name,
    c.country_code,
    ROUND(SUM(CASE
      WHEN e.event_date = c.install_date
      THEN CASE
        WHEN e.event_name = 'in_app_purchase' THEN COALESCE(e.event_value_in_usd, 0)
        WHEN e.event_name = 'ad_impression' THEN COALESCE(e.ad_impression_value, 0)
        ELSE 0
      END
      ELSE 0
    END), 2) AS d0_revenue_usd,
    ROUND(SUM(CASE
      WHEN e.event_date BETWEEN c.install_date AND DATEADD(day, 3, c.install_date)
      THEN CASE
        WHEN e.event_name = 'in_app_purchase' THEN COALESCE(e.event_value_in_usd, 0)
        WHEN e.event_name = 'ad_impression' THEN COALESCE(e.ad_impression_value, 0)
        ELSE 0
      END
      ELSE 0
    END), 2) AS d3_revenue_usd,
    ROUND(SUM(CASE
      WHEN e.event_date BETWEEN c.install_date AND DATEADD(day, 7, c.install_date)
      THEN CASE
        WHEN e.event_name = 'in_app_purchase' THEN COALESCE(e.event_value_in_usd, 0)
        WHEN e.event_name = 'ad_impression' THEN COALESCE(e.ad_impression_value, 0)
        ELSE 0
      END
      ELSE 0
    END), 2) AS d7_revenue_usd
  FROM user_cohort c
  INNER JOIN public.flat_events e
    ON e.user_pseudo_id = c.user_pseudo_id
   AND e.event_date BETWEEN c.install_date AND DATEADD(day, 7, c.install_date)
   AND e.event_name IN ('in_app_purchase', 'ad_impression')
  GROUP BY 1, 2, 3
),
ads_daily AS (
  SELECT
    report_date AS install_date,
    REGEXP_REPLACE(account_name, ' \\((Android|iOS)\\)$', '') AS game_name,
    country_code,
    ROUND(SUM(COALESCE(spend_usd, 0)), 2) AS cohort_spend_usd
  FROM ads.fact_ad_country_daily
  GROUP BY 1, 2, 3
)
SELECT
  b.install_date,
  b.game_name,
  b.country_code,
  b.cohort_users,
  COALESCE(ret.d7_retained_users, 0) AS d7_retained_users,
  ROUND(COALESCE(ret.d7_retained_users, 0)::DOUBLE PRECISION / NULLIF(b.cohort_users, 0), 4) AS d7_retention_rate,
  COALESCE(a.cohort_spend_usd, 0.0) AS cohort_spend_usd,
  COALESCE(rev.d0_revenue_usd, 0.0) AS d0_revenue_usd,
  COALESCE(rev.d3_revenue_usd, 0.0) AS d3_revenue_usd,
  COALESCE(rev.d7_revenue_usd, 0.0) AS d7_revenue_usd,
  ROUND(COALESCE(rev.d0_revenue_usd, 0.0) / NULLIF(a.cohort_spend_usd, 0), 4) AS roas_d0,
  ROUND(COALESCE(rev.d7_revenue_usd, 0.0) / NULLIF(a.cohort_spend_usd, 0), 4) AS roas_d7,
  GETDATE() AS updated_at
FROM cohort_base b
LEFT JOIN cohort_retention ret
  ON b.install_date = ret.install_date
 AND b.game_name = ret.game_name
 AND b.country_code = ret.country_code
LEFT JOIN cohort_revenue rev
  ON b.install_date = rev.install_date
 AND b.game_name = rev.game_name
 AND b.country_code = rev.country_code
LEFT JOIN ads_daily a
  ON b.install_date = a.install_date
 AND b.game_name = a.game_name
 AND b.country_code = a.country_code;

DROP TABLE IF EXISTS gold.cohort_roas_d7;
ALTER TABLE gold.cohort_roas_d7__staging RENAME TO cohort_roas_d7;

GRANT SELECT ON TABLE gold.cohort_roas_d7 TO superset_user;