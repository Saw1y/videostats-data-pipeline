-- ЭТАП 4. STORAGE: ОЧИЩЕННАЯ ТАБЛИЦА СО СТРОГИМИ ТИПАМИ

-- при перезапуске этапа пересоздаём таблицу (данных в ней на этом этапе ещё нет)
DROP TABLE IF EXISTS storage.videostats_clean;

CREATE TABLE storage.videostats_clean
(
    videostatsid           UInt32,
    ytvideoid              LowCardinality(String),
    event_time             DateTime('UTC'),
    views                  UInt32,
    comments               UInt32,
    likes                  UInt32,
    dislikes               UInt32,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at     DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),

    -- Skip-индексы пропуска гранул (не первые колонки ORDER BY)
    INDEX idx_views_minmax views TYPE minmax GRANULARITY 1,
    INDEX idx_comments_minmax comments TYPE minmax GRANULARITY 1,
    INDEX idx_raw_record_inserted_at_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1,

    -- Проекция под частый аналитический запрос «по дням × видео»
    PROJECTION p_daily_video
    (
        SELECT
            toDate(event_time) AS event_date,
            ytvideoid,
            count()            AS snapshots,
            sum(views)         AS sum_views,
            avg(views)         AS avg_views,
            avg(likes)         AS avg_likes,
            avg(comments)      AS avg_comments
        GROUP BY event_date, ytvideoid
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (ytvideoid, event_time);
