-- ============================================================
-- Проверочные SQL-запросы для отчёта (удобно выполнять в DBeaver)
-- Подключение: ClickHouse (Legacy)@127.0.0.1, admin/admin, порт 8123
-- ============================================================

-- 1. Список всех 10 объектов трёх слоёв
SELECT database, name, engine
FROM system.tables
WHERE database IN ('staging', 'storage', 'data_marts')
ORDER BY database, name;

-- 2. Баланс слоёв: raw = clean + errors
SELECT '1_staging_raw' AS layer, count() AS rows_cnt FROM staging.videostats_raw
UNION ALL
SELECT '2_storage_clean', count() FROM storage.videostats_clean
UNION ALL
SELECT '3_staging_errors', count() FROM staging.videostats_errors;

-- 3. Сверка параметризованных VIEW на полном диапазоне
SELECT 'raw_cnt' AS metric, toString(count()) AS value FROM staging.videostats_raw
UNION ALL
SELECT 'valid_view_cnt', toString(count()) FROM staging.videostats_valid_view(
    inserted_at_start = '1970-01-01 00:00:00.000',
    inserted_at_end   = '2035-01-01 00:00:00.000')
UNION ALL
SELECT 'errors_view_cnt', toString(count()) FROM staging.videostats_errors_view(
    inserted_at_start = '1970-01-01 00:00:00.000',
    inserted_at_end   = '2035-01-01 00:00:00.000');

-- 4. Ошибки по причинам
SELECT error_reason, count() AS cnt
FROM staging.videostats_errors
GROUP BY error_reason
ORDER BY cnt DESC, error_reason;

-- 5. Примеры битого JSON в карантине
SELECT _partition, _offset, error_reason, _error, _raw_message
FROM staging.videostats_errors
WHERE error_reason = 'kafka_json_parse_error'
ORDER BY _partition, _offset
LIMIT 5;

-- 6. Витрина через v_videostats_mart_daily (*Merge)
SELECT event_date, ytvideoid, snapshots, sum_views, avg_views, max_views, avg_likes, p95_views
FROM data_marts.v_videostats_mart_daily
ORDER BY event_date DESC, sum_views DESC
LIMIT 15;

SELECT count() AS mart_rows, sum(snapshots) AS snapshots,
       sum(sum_views) AS total_views, min(event_date) AS min_date, max(event_date) AS max_date
FROM data_marts.v_videostats_mart_daily;

-- 7. Селективность кандидатов на skip-индекс
SELECT
    count() AS total,
    countIf(views > 100000000) AS cnt_views_gt_100m,
    countIf(views > 1000000) AS cnt_views_gt_1m,
    countIf(comments = 0) AS cnt_comments_zero,
    countIf(ytvideoid = 'XsX3ATc3FbA') AS cnt_one_video
FROM storage.videostats_clean;

-- ============================================================
-- Запросы для замеров (выполнять с SETTINGS use_query_cache = 0,
-- затем SYSTEM FLUSH LOGS и смотреть system.query_log по query_id)
-- ============================================================

-- A. Сырой слой staging.videostats_raw (все String)
SELECT toDate(substring(`timestamp`, 1, 10)) AS event_date, ytvideoid,
       count() AS snapshots, sum(toUInt32OrNull(views)) AS sum_views,
       avg(toFloat64OrNull(likes)) AS avg_likes
FROM staging.videostats_raw
WHERE (_error IS NULL OR _error = '')
  AND substring(`timestamp`, 1, 10) >= '2019-05-01'
  AND substring(`timestamp`, 1, 10) <  '2019-06-01'
GROUP BY event_date, ytvideoid
ORDER BY event_date, ytvideoid
SETTINGS use_query_cache = 0;

-- B. storage.videostats_clean с проекцией p_daily_video
SELECT toDate(event_time) AS event_date, ytvideoid,
       count() AS snapshots, sum(views) AS sum_views,
       avg(views) AS avg_views, avg(likes) AS avg_likes, avg(comments) AS avg_comments
FROM storage.videostats_clean
WHERE toDate(event_time) >= '2019-05-01' AND toDate(event_time) < '2019-06-01'
GROUP BY event_date, ytvideoid
ORDER BY event_date, ytvideoid
SETTINGS use_query_cache = 0;

-- C. storage.videostats_clean без проекции
SELECT toDate(event_time) AS event_date, ytvideoid,
       count() AS snapshots, sum(views) AS sum_views,
       avg(views) AS avg_views, avg(likes) AS avg_likes, avg(comments) AS avg_comments
FROM storage.videostats_clean
WHERE toDate(event_time) >= '2019-05-01' AND toDate(event_time) < '2019-06-01'
GROUP BY event_date, ytvideoid
ORDER BY event_date, ytvideoid
SETTINGS use_query_cache = 0, optimize_use_projections = 0;

-- D. Витрина data_marts через -Merge
SELECT event_date,
       countMerge(snapshots) AS snapshots,
       sumMerge(sum_views) AS sum_views,
       round(avgMerge(avg_views), 2) AS avg_views,
       maxMerge(max_views) AS max_views,
       round(avgMerge(avg_likes), 2) AS avg_likes,
       round(quantileTDigestMerge(0.95)(p95_views), 2) AS p95_views
FROM data_marts.videostats_mart_daily
WHERE event_date >= '2019-05-01' AND event_date < '2019-06-01'
GROUP BY event_date
ORDER BY event_date
SETTINGS use_query_cache = 0;

-- Метрики последнего запроса:
SYSTEM FLUSH LOGS;
SELECT query_duration_ms, read_rows, formatReadableSize(read_bytes) AS read_size, memory_usage
FROM system.query_log
WHERE type = 'QueryFinish' AND query_id = '<query_id>';

-- ============================================================
-- EXPLAIN: skip-индексы и проекция
-- ============================================================

-- skip-индекс выключен
EXPLAIN indexes=1
SELECT count() FROM storage.videostats_clean WHERE views > 100000000
SETTINGS use_query_cache = 0, optimize_use_projections = 0, use_skip_indexes = 0;

-- skip-индекс включён (idx_views_minmax)
EXPLAIN indexes=1
SELECT count() FROM storage.videostats_clean WHERE views > 100000000
SETTINGS use_query_cache = 0, optimize_use_projections = 0, use_skip_indexes = 1,
         force_data_skipping_indices = 'idx_views_minmax';

-- проекция p_daily_video: в ClickHouse 24.8.14 команда EXPLAIN projections = 1
-- не поддерживается (Unknown setting "projections"); эквивалентное доказательство:
EXPLAIN actions=1
SELECT toDate(event_time) AS event_date, ytvideoid,
       count() AS snapshots, sum(views) AS sum_views,
       avg(views) AS avg_views, avg(likes) AS avg_likes, avg(comments) AS avg_comments
FROM storage.videostats_clean
WHERE toDate(event_time) >= '2019-05-01' AND toDate(event_time) < '2019-06-01'
GROUP BY event_date, ytvideoid
SETTINGS use_query_cache = 0, force_optimize_projection = 1;

-- Размеры таблиц
SELECT database, table, count() AS active_parts, sum(rows) AS rows,
       formatReadableSize(sum(bytes_on_disk)) AS size_on_disk
FROM system.parts
WHERE active = 1 AND database IN ('staging', 'storage', 'data_marts')
GROUP BY database, table
ORDER BY database, table;
