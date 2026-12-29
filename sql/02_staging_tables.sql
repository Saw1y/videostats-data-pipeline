-- ЭТАП 2. STAGING: ОЧЕРЕДЬ KAFKA, СЫРЫЕ ДАННЫЕ, КАРАНТИН

-- 2.1. Очередь Kafka (сама данные на диске не хранит, только читает поток)
CREATE TABLE staging.videostats_queue
(
    videostatsid Nullable(String),
    ytvideoid    Nullable(String),
    views        Nullable(String),
    comments     Nullable(String),
    likes        Nullable(String),
    dislikes     Nullable(String),
    `timestamp`  Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list       = 'kafka:9092',
    kafka_topic_list        = 'videostats_stream',
    kafka_group_name        = 'clickhouse_videostats_group',
    kafka_format            = 'JSONEachRow',
    kafka_num_consumers     = 1,
    kafka_handle_error_mode = 'stream',    -- битый JSON попадает в _error/_raw_message
    kafka_flush_interval_ms = 5000,        -- раз в 5 сек сбрасываем накопленный батч
    kafka_max_block_size    = 10000;

-- 2.2. Сырая таблица: все поля строками + метаданные Kafka + аудит + TTL
CREATE TABLE staging.videostats_raw
(
    videostatsid       Nullable(String),
    ytvideoid          Nullable(String),
    views              Nullable(String),
    comments           Nullable(String),
    likes              Nullable(String),
    dislikes           Nullable(String),
    `timestamp`        Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    _topic             LowCardinality(String),
    _partition         UInt64,
    _offset            UInt64,
    _error             Nullable(String),
    _raw_message       Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

-- 2.3. Карантин: сюда попадают и бизнес-ошибки, и ошибки парсинга JSON
CREATE TABLE staging.videostats_errors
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
    error_reason           LowCardinality(String),
    record_inserted_at     DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX idx_errors_raw_inserted_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, error_reason);
