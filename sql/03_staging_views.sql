-- ЭТАП 3. STAGING: MATERIALIZED VIEW KAFKA → RAW И VIEW ДЛЯ ETL

-- Если этап 3 перезапускается — пересоздаём объекты (порядок: VIEW -> MV)
DROP VIEW IF EXISTS staging.videostats_valid_view;
DROP VIEW IF EXISTS staging.videostats_errors_view;
DROP VIEW IF EXISTS staging.mv_videostats_kafka;

-- 3.1. MV-триггер: перекладывает новые сообщения из queue в raw

CREATE MATERIALIZED VIEW staging.mv_videostats_kafka
TO staging.videostats_raw
(
    videostatsid       Nullable(String),
    ytvideoid          Nullable(String),
    views              Nullable(String),
    comments           Nullable(String),
    likes              Nullable(String),
    dislikes           Nullable(String),
    `timestamp`        Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow'),
    _topic             LowCardinality(String),
    _partition         UInt64,
    _offset            UInt64,
    _error             Nullable(String),
    _raw_message       Nullable(String)
)
AS
SELECT
    videostatsid,
    ytvideoid,
    views,
    comments,
    likes,
    dislikes,
    `timestamp`,
    _timestamp_ms             AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic,
    _partition,
    _offset,
    _error,
    _raw_message
FROM staging.videostats_queue;

-- 3.2. Параметризованное VIEW валидных строк:
--      фильтрация + явное приведение типов к storage.videostats_clean.
CREATE VIEW staging.videostats_valid_view
(
    videostatsid           UInt32,
    ytvideoid              LowCardinality(String),
    event_time             DateTime('UTC'),
    views                  UInt32,
    comments               UInt32,
    likes                  UInt32,
    dislikes               UInt32,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')}   AS inserted_end,
    q0 AS
    (
        SELECT *
        FROM staging.videostats_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    )
SELECT
    toUInt32(assumeNotNull(t.videostatsid))         AS videostatsid,
    assumeNotNull(t.ytvideoid)                      AS ytvideoid,
    toDateTime(assumeNotNull(t.`timestamp`), 'UTC') AS event_time,
    toUInt32(assumeNotNull(t.views))                AS views,
    toUInt32(assumeNotNull(t.comments))             AS comments,
    toUInt32(assumeNotNull(t.likes))                AS likes,
    toUInt32(assumeNotNull(t.dislikes))             AS dislikes,
    t.record_inserted_at                            AS raw_record_inserted_at
FROM q0 AS t
WHERE NOT (
       (t._error IS NOT NULL AND t._error != '')                              -- битый JSON
    OR toUInt32OrNull(t.videostatsid) IS NULL OR toUInt32OrNull(t.videostatsid) = 0
    OR length(coalesce(t.ytvideoid, '')) != 11                                -- YouTube ID = 11 символов
    OR t.`timestamp` IS NULL OR toDateTimeOrNull(t.`timestamp`, 'UTC') IS NULL
    OR toUInt32OrNull(t.views) IS NULL
    OR toUInt32OrNull(t.comments) IS NULL
    OR toUInt32OrNull(t.likes) IS NULL
    OR toUInt32OrNull(t.dislikes) IS NULL
    OR toUInt32OrNull(t.comments) > toUInt32OrNull(t.views)
    OR toUInt64OrNull(t.likes) + toUInt64OrNull(t.dislikes) > toUInt64OrNull(t.views)
);

-- 3.3. Параметризованное VIEW ошибок:
--      те же условия, что и в valid_view, но с обратным знаком.
CREATE VIEW staging.videostats_errors_view
(
    videostatsid           Nullable(String),
    ytvideoid              Nullable(String),
    views                  Nullable(String),
    comments               Nullable(String),
    likes                  Nullable(String),
    dislikes               Nullable(String),
    `timestamp`            Nullable(String),
    _topic                 LowCardinality(String),
    _partition             UInt64,
    _offset                UInt64,
    _error                 Nullable(String),
    _raw_message           Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason           LowCardinality(String)
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')}   AS inserted_end,
    q0 AS
    (
        SELECT *
        FROM staging.videostats_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    )
SELECT
    t.videostatsid                          AS videostatsid,
    t.ytvideoid                             AS ytvideoid,
    t.views                                 AS views,
    t.comments                              AS comments,
    t.likes                                 AS likes,
    t.dislikes                              AS dislikes,
    t.`timestamp`                           AS `timestamp`,
    t._topic                                AS _topic,
    t._partition                            AS _partition,
    t._offset                               AS _offset,
    t._error                                AS _error,
    t._raw_message                          AS _raw_message,
    t.record_inserted_at                    AS raw_record_inserted_at,
    multiIf(
        t._error IS NOT NULL AND t._error != '', 'kafka_json_parse_error',
        toUInt32OrNull(t.videostatsid) IS NULL OR toUInt32OrNull(t.videostatsid) = 0, 'bad_videostatsid',
        length(coalesce(t.ytvideoid, '')) != 11, 'bad_ytvideoid',
        t.`timestamp` IS NULL OR toDateTimeOrNull(t.`timestamp`, 'UTC') IS NULL, 'bad_timestamp',
        toUInt32OrNull(t.views) IS NULL, 'bad_views',
        toUInt32OrNull(t.comments) IS NULL, 'bad_comments',
        toUInt32OrNull(t.likes) IS NULL, 'bad_likes',
        toUInt32OrNull(t.dislikes) IS NULL, 'bad_dislikes',
        toUInt32OrNull(t.comments) > toUInt32OrNull(t.views), 'comments_gt_views',
        toUInt64OrNull(t.likes) + toUInt64OrNull(t.dislikes) > toUInt64OrNull(t.views), 'engagement_gt_views',
        'unknown'
    ) AS error_reason
FROM q0 AS t
WHERE
       (t._error IS NOT NULL AND t._error != '')
    OR toUInt32OrNull(t.videostatsid) IS NULL OR toUInt32OrNull(t.videostatsid) = 0
    OR length(coalesce(t.ytvideoid, '')) != 11
    OR t.`timestamp` IS NULL OR toDateTimeOrNull(t.`timestamp`, 'UTC') IS NULL
    OR toUInt32OrNull(t.views) IS NULL
    OR toUInt32OrNull(t.comments) IS NULL
    OR toUInt32OrNull(t.likes) IS NULL
    OR toUInt32OrNull(t.dislikes) IS NULL
    OR toUInt32OrNull(t.comments) > toUInt32OrNull(t.views)
    OR toUInt64OrNull(t.likes) + toUInt64OrNull(t.dislikes) > toUInt64OrNull(t.views);
