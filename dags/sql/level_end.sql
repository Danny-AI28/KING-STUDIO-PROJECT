DELETE FROM silver.level_end
WHERE event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');

INSERT INTO silver.level_end
SELECT
  event_date,
  event_ts,
  user_pseudo_id,
  platform,
  app_version,
  country,
  level_end_ga_session_id,
  level_end_mode,
  level_end_level,
  level_end_play_type,
  level_end_play_index,
  level_end_result,
  level_end_lose_by,
  level_end_lose_index,
  level_end_cleared_items,
  level_end_total_items,
  level_end_play_duration,
  level_end_remain_duration,
  level_end_use_unlimited_ticket,
  level_end_use_get_more_time,
  level_end_use_prebooster_timer,
  level_end_use_booster_freeze,
  level_end_use_infitity_time
FROM public.flat_events
WHERE event_name = 'level_end'
  AND event_date = TO_DATE('{{ run_date }}', 'YYYYMMDD');
