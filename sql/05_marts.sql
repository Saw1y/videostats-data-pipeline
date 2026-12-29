-- ЭТАП 5. DATA_MARTS: ДНЕВНАЯ ВИТРИНА АГРЕГАТОВ


-- 5.1. Таблица витрины
CREATE TABLE data_marts.videostats_mart_daily
(
    event_date    Date,
    ytvideoid     LowCardinality(String),
    snapshots     AggregateFunction(count),
    sum_views     AggregateFunction(sum, UInt64),
    avg_views     AggregateFunction(avg, Float64),
    max_views     AggregateFunction(max, UInt32),
    avg_comments  AggregateFunction(avg, Float64),
    avg_likes     AggregateFunction(avg, Float64),
    avg_dislikes  AggregateFunction(avg, Float64),
    p95_views     AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, ytvideoid);

-- 5.2. MV-агрегатор: пишет состояния через -State
CREATE MATERIALIZED VIEW data_marts.mv_videostats_mart_daily
TO data_marts.videostats_mart_daily
(
    event_date    Date,
    ytvideoid     LowCardinality(String),
    snapshots     AggregateFunction(count),
    sum_views     AggregateFunction(sum, UInt64),
    avg_views     AggregateFunction(avg, Float64),
    max_views     AggregateFunction(max, UInt32),
    avg_comments  AggregateFunction(avg, Float64),
    avg_likes     AggregateFunction(avg, Float64),
    avg_dislikes  AggregateFunction(avg, Float64),
    p95_views     AggregateFunction(quantileTDigest(0.95), Float64)
)
AS
SELECT
    toDate(event_time)                            AS event_date,
    ytvideoid,
    countState()                                  AS snapshots,
    sumState(toUInt64(views))                     AS sum_views,
    avgState(toFloat64(views))                    AS avg_views,
    maxState(views)                               AS max_views,
    avgState(toFloat64(comments))                 AS avg_comments,
    avgState(toFloat64(likes))                    AS avg_likes,
    avgState(toFloat64(dislikes))                 AS avg_dislikes,
    quantileTDigestState(0.95)(toFloat64(views))  AS p95_views
FROM storage.videostats_clean
GROUP BY event_date, ytvideoid;

-- 5.3. Обычное VIEW для чтения витрины через -Merge
CREATE VIEW data_marts.v_videostats_mart_daily AS
SELECT
    event_date,
    ytvideoid,
    countMerge(snapshots)                            AS snapshots,
    sumMerge(sum_views)                              AS sum_views,
    round(avgMerge(avg_views), 2)                    AS avg_views,
    maxMerge(max_views)                              AS max_views,
    round(avgMerge(avg_comments), 2)                 AS avg_comments,
    round(avgMerge(avg_likes), 2)                    AS avg_likes,
    round(avgMerge(avg_dislikes), 2)                 AS avg_dislikes,
    round(quantileTDigestMerge(0.95)(p95_views), 2)  AS p95_views
FROM data_marts.videostats_mart_daily
GROUP BY event_date, ytvideoid;
