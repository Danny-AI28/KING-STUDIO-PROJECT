DELETE FROM silver.level_start
WHERE event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');

INSERT INTO silver.level_start
SELECT
  event_date,
  event_ts,
  user_pseudo_id,
  platform,
  app_version,
  country,
  level_start_ga_session_id,
  level_start_mode,
  level_start_level,
  level_start_play_type,
  level_start_play_index,
  level_start_lose_index
FROM public.flat_events
WHERE event_name = 'level_start'
  AND event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');
