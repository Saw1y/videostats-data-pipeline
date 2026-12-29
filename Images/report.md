Министерство науки и высшего образования Российской Федерации

Федеральное государственное бюджетное образовательное учреждение высшего образования

«Рязанский государственный радиотехнический университет имени В. Ф. Уткина»

# Отчет
## по лабораторной работе №8
### «Построение сквозного событийно-управляемого конвейера данных (Event-Driven End-to-End Data Pipeline) на базе Apache Kafka, ClickHouse и Apache Airflow»

по дисциплине  
«Основы работы с большими данными»

Выполнил: студент гр. 3413  
Набатчиков А. В.

Проверил: доцент  
Сергеев Ю. С.

Рязань 2026

---

## Содержание

1. [Задание](#задание)
2. [Описание датасета](#описание-датасета)
3. [Архитектурная схема пайплайна](#архитектурная-схема-пайплайна)
4. [Листинг исходного кода](#листинг-исходного-кода)
5. [Результаты проверок](#результаты-проверок)

---

## Задание

Реализовать пайплайн обработки данных с помощью комбинированного паттерна, объединяющего материалы предыдущих работ.

Для данного проекта был выбран датасет: `data/videostats.csv` — статистика YouTube-видео (снимки метрик видео во времени).

Ссылка на датасет на HuggingFace: https://huggingface.co/datasets/jettisonthenet/timeseries_trending_youtube_videos_2019-04-15_to_2020-04-15

Подтверждение регистрации датасета:

![Письмо о закреплении датасета](registration_email.png)

![Строка в онлайн-реестре](registration_registry.jpg)

Дата выполнения: 24.12.2026

---

## Описание датасета

Датасет содержит статистику YouTube-видео: снимки накопительных метрик видео (просмотры, комментарии, лайки, дизлайки) на различные моменты времени. В датасете содержится **1 541 128 записей** и **7 полей**: `videostatsid`, `ytvideoid`, `views`, `comments`, `likes`, `dislikes`, `timestamp`. Записи охватывают период с **2019-04-15 04:42:49** по **2020-04-14 23:31:06** и относятся к **11 369 уникальным видео**.

Пропущенные значения в исходном наборе данных отсутствуют, отрицательных значений нет, все значения `timestamp` корректны, все `ytvideoid` имеют длину 11 символов. Дубликатов по `videostatsid` не обнаружено (1 541 128 уникальных идентификаторов). На одно видео приходится от 1 до 628 снимков, медиана — 136 снимков.

Распределение значений метрик:

| Метрика | min | p50 | p95 | p99 | max | mean |
|---|---:|---:|---:|---:|---:|---:|
| `views` | 3 969 | 1 092 915 | 8 444 247 | 20 251 587 | 152 746 908 | 2 334 113,36 |
| `comments` | 0 | 4 037 | 34 937 | 98 210 | 2 919 587 | 10 628,63 |
| `likes` | 104 | 42 958 | 438 097 | 1 178 993 | 8 517 540 | 114 049,90 |
| `dislikes` | 6 | 1 024 | 12 369 | 49 078 | 7 027 836 | 4 600,41 |

При предварительном анализе обнаружены реальные аномалии: у **19 строк** `likes + dislikes > views`; `comments > views` — 0 строк; `comments = 0` — 2 027 строк; `views = 0` — 0 строк. Значение `views` может быть большим (до 152,7 млн), но помещается в `UInt32`; `comments`, `likes`, `dislikes` также помещаются в `UInt32`. Поле `ytvideoid` имеет 11 369 уникальных значений, поэтому в `storage` используется `LowCardinality(String)`; `videostatsid` имеет значения 1…1 541 128 и хранится в `UInt32`. Поля `raw_record_inserted_at` и `record_inserted_at` — технические поля аудита с точностью до миллисекунд в часовом поясе Europe/Moscow.

На основании проведённого анализа были сформированы правила валидации данных. Нулевые значения `views`, `comments`, `likes`, `dislikes` допустимы (например, `comments = 0` встречается в датасете 2 027 раз). Отсекаются нечисловые и отрицательные значения (через `toUInt32OrNull`), некорректные даты, неверная длина `ytvideoid`, нулевой `videostatsid`, а также логически невозможные ситуации: комментариев больше просмотров и суммарных реакций больше просмотров. Отдельно обрабатываются синтаксически битые JSON-сообщения: Kafka Engine с `kafka_handle_error_mode = 'stream'` сохраняет их в `staging.videostats_raw` с заполненными `_error` и `_raw_message`, а ETL переносит их в карантин `staging.videostats_errors` с причиной `kafka_json_parse_error`.

Структура записей в таблице валидных данных `storage.videostats_clean`:

| Имя атрибута | Тип данных | Описание |
|---|---|---|
| `videostatsid` | `UInt32` | Идентификатор снимка статистики (события) |
| `ytvideoid` | `LowCardinality(String)` | Идентификатор YouTube-видео (11 символов) |
| `event_time` | `DateTime('UTC')` | Время снимка статистики |
| `views` | `UInt32` | Количество просмотров на момент снимка |
| `comments` | `UInt32` | Количество комментариев |
| `likes` | `UInt32` | Количество лайков |
| `dislikes` | `UInt32` | Количество дизлайков |
| `raw_record_inserted_at` | `DateTime64(3, 'Europe/Moscow')` | Время загрузки записи в raw (верхняя граница батча) |
| `record_inserted_at` | `DateTime64(3, 'Europe/Moscow')` | Техническое время вставки в clean |

Таблица правил качества данных:

| Поле | Проверяемая аномалия | `error_reason` | Обоснование проверки |
|---|---|---|---|
| `_error` | Ошибка разбора JSON | `kafka_json_parse_error` | Некорректное сообщение невозможно обработать; Kafka Engine сохраняет текст ошибки в `_error` и исходный текст в `_raw_message` |
| `videostatsid` | Невозможно преобразовать в `UInt32` или значение равно 0 | `bad_videostatsid` | Идентификатор события обязан быть положительным целым и помещаться в `UInt32` |
| `ytvideoid` | Длина идентификатора не равна 11 | `bad_ytvideoid` | YouTube ID всегда состоит из 11 символов; пустой или битый ID ломает измерение |
| `timestamp` | Значение отсутствует или не парсится как дата | `bad_timestamp` | Время события необходимо для временного анализа и партиционирования |
| `views` | Нечисловое или отрицательное значение | `bad_views` | Просмотры — неотрицательное целое; ноль допустим |
| `comments` | Нечисловое или отрицательное значение | `bad_comments` | Комментарии — неотрицательное целое; ноль допустим (в датасете 2 027 нулей) |
| `likes` | Нечисловое или отрицательное значение | `bad_likes` | Лайки — неотрицательное целое; ноль допустим |
| `dislikes` | Нечисловое или отрицательное значение | `bad_dislikes` | Дизлайки — неотрицательное целое; ноль допустим |
| `views`, `comments` | Комментариев больше просмотров | `comments_gt_views` | Комментариев не может быть больше просмотров |
| `views`, `likes`, `dislikes` | Сумма лайков и дизлайков больше просмотров | `engagement_gt_views` | Реакции не могут превышать просмотры; на исходном CSV отлавливает 19 реальных строк |
| — | Неопределённая ошибка | `unknown` | Резервный код для необработанных случаев |

---

## Архитектурная схема пайплайна

![Архитектурная схема пайплайна videostats](pipeline.png)

---

## Листинг исходного кода

Запуск генератора потока из корня репозитория:

```bash
python3 data/stream_generator.py 60 0.1
```

DDL-скрипт:

```sql
-- ЭТАП 1. БАЗЫ ДАННЫХ И ОЧИСТКА

CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;

-- Если перезапускаете инициализацию с нуля — удаляем старые объекты.
-- Порядок: сначала VIEW/MV, потом таблицы (MV зависят от таблиц).
DROP VIEW  IF EXISTS data_marts.mv_videostats_mart_daily;
DROP VIEW  IF EXISTS data_marts.v_videostats_mart_daily;
DROP TABLE IF EXISTS data_marts.videostats_mart_daily;

DROP TABLE IF EXISTS storage.videostats_clean;

DROP VIEW  IF EXISTS staging.videostats_valid_view;
DROP VIEW  IF EXISTS staging.videostats_errors_view;
DROP VIEW  IF EXISTS staging.mv_videostats_kafka;
DROP TABLE IF EXISTS staging.videostats_queue;
DROP TABLE IF EXISTS staging.videostats_raw;
DROP TABLE IF EXISTS staging.videostats_errors;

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
```

Генератор:

```python
#!/usr/bin/env python3
"""Простой генератор потока videostats -> Kafka (JSONEachRow)."""
import csv
import gzip
import json
import os
import subprocess
import sys
import time

CSV_PATH = "data/videostats.csv"
TOPIC = "videostats_stream"
KAFKA_CONTAINER = "kafka-kraft-single"
FIELDS = ["videostatsid", "ytvideoid", "views", "comments", "likes", "dislikes", "timestamp"]


def start_producer():
    """Запускаем консольный продюсер Kafka и пишем ему JSON-строки в stdin."""
    cmd = [
        "docker", "exec", "-i", KAFKA_CONTAINER,
        "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", "kafka:9092",
        "--topic", TOPIC,
        "--producer-property",
        "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner",
    ]
    return subprocess.Popen(cmd, stdin=subprocess.PIPE, text=True)


def make_business_error(msg, seq):
    """Каждое 10-е сообщение (кроме кратных 25) портим бизнес-ошибкой."""
    variant = (seq // 10) % 4
    if variant == 0:
        msg["views"] = "-100"                     # bad_views
    elif variant == 1:
        msg["timestamp"] = "not-a-date"           # bad_timestamp
    elif variant == 2:
        msg.update(views="100", comments="10", likes="90", dislikes="50")   # engagement_gt_views
    else:
        msg.update(views="100", comments="999999", likes="0", dislikes="0") # comments_gt_views
    return msg


def main():
    limit = int(sys.argv[1]) if len(sys.argv) > 1 else 0        # 0 = все строки
    sleep_sec = float(sys.argv[2]) if len(sys.argv) > 2 else 0.0
    proc = start_producer()
    sent = valid = biz_err = broken = 0
    t0 = time.time()

    if os.path.exists(CSV_PATH):
        csv_file = open(CSV_PATH, encoding="utf-8", newline="")
    else:
        csv_file = gzip.open(CSV_PATH + ".gz", "rt", encoding="utf-8", newline="")

    with csv_file as f:
        for seq, row in enumerate(csv.DictReader(f), start=1):
            if limit and sent >= limit:
                break
            msg = {k: str(row[k]) for k in FIELDS}

            if seq % 25 == 0:                       # каждое 25-е — битый JSON
                line = '{"broken_json_payload": 12345'
                broken += 1
            elif seq % 10 == 0:                     # каждое 10-е — бизнес-ошибка
                line = json.dumps(make_business_error(msg, seq), ensure_ascii=False)
                biz_err += 1
            else:
                line = json.dumps(msg, ensure_ascii=False)
                valid += 1

            proc.stdin.write(line + "\n")
            proc.stdin.flush()
            sent += 1
            if sleep_sec:
                time.sleep(sleep_sec)
            if sent % 1000 == 0:
                print(f"sent={sent} valid={valid} biz_err={biz_err} broken={broken}")

    proc.stdin.close()
    proc.wait()
    print(f"DONE: sent={sent} valid={valid} biz_err={biz_err} broken={broken} elapsed={time.time()-t0:.1f}s")


if __name__ == "__main__":
    main()
```

Управляющий DAG:

```python
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from airflow.providers.common.sql.sensors.sql import SqlSensor

KAFKA_CONN_ID = "kafka_default"
CLICKHOUSE_CONN_ID = "click_test"
TOPIC_NAME = "videostats_stream"

with DAG(
    dag_id="videostats_kafka_watcher_dag",
    start_date=datetime(2026, 10, 1),
    schedule_interval="@continuous",   # бесконечный цикл: дождались -> consume -> проверка -> ETL
    max_active_runs=1,
    catchup=False,
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["final_project", "kafka", "deferrable"],
) as dag:

    # 1. Асинхронное ожидание сообщения в Kafka (работает через airflow-triggerer).
    wait_for_kafka_stream = AwaitMessageSensor(
        task_id="wait_for_kafka_stream",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="videostats_kafka_callbacks.check_kafka_message",
        commit_offset=False,
        poll_timeout=5,
        poll_interval=10,
    )

    # 2. Контрольный микробатч силами Airflow + коммит offset в конце оператора.
    consume_microbatch = ConsumeFromTopicOperator(
        task_id="consume_microbatch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function_batch="videostats_kafka_callbacks.process_consumed_batch",
        commit_cadence="end_of_operator",
        max_messages=30000,
        max_batch_size=10000,
        poll_timeout=10,
    )

    # 3. Защита от холостых запусков ETL: запускаем ETL только если в raw
    wait_for_raw_data = SqlSensor(
        task_id="wait_for_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            WITH
                (SELECT max(raw_record_inserted_at) FROM storage.videostats_clean) AS clean_max,
                (SELECT max(raw_record_inserted_at) FROM staging.videostats_errors) AS errors_max
            SELECT count()
            FROM staging.videostats_raw
            WHERE record_inserted_at > greatest(clean_max, errors_max)
        """,
        mode="reschedule",
        poke_interval=2,
        timeout=10,
        soft_fail=True,
    )

    # 4. Реактивный запуск основного ETL-DAG + асинхронное ожидание завершения
    trigger_etl_dag = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id="videostats_incremental_etl_dag",
        wait_for_completion=True,
        poke_interval=10,
        deferrable=True,
    )

    wait_for_kafka_stream >> consume_microbatch >> wait_for_raw_data >> trigger_etl_dag
```

Модуль с коллбэками:

```python
import logging

LOG_EVERY = 10_000

_consumed_total = 0


def check_kafka_message(message):
    """AwaitMessageSensor: вернуть True, когда в топике появилось сообщение."""
    val = message.value()
    if val:
        logging.info(
            "[AwaitMessageSensor] Сигнал из Kafka: topic=%s partition=%s offset=%s",
            message.topic(),
            message.partition(),
            message.offset(),
        )
        return True
    return False


def process_consumed_batch(messages):
    """ConsumeFromTopicOperator: вызывается один раз на батч.

    Сообщения не разбираем и не декодируем. Callback нужен только для того,
    чтобы ConsumeFromTopicOperator двигал offset и изредка писал прогресс.
    """
    global _consumed_total

    if not messages:
        return

    _consumed_total += len(messages)

    if _consumed_total == len(messages) or _consumed_total >= LOG_EVERY:
        logging.info(
            "[Consumed] total=%s batch=%s last_offset=%s",
            _consumed_total,
            len(messages),
            messages[-1].offset(),
        )
        _consumed_total %= LOG_EVERY
```

ETL DAG:

```python
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

CLICKHOUSE_CONN_ID = "click_test"


def on_failure_alert(context):
    """Вызывается один раз, когда у таска исчерпаны все retries."""
    ti = context["task_instance"]
    logging.error(
        f"[ALERT] Task '{ti.task_id}' в DAG '{ti.dag_id}' "
        f"окончательно упал (run_id={context['run_id']})."
    )


default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 10, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": on_failure_alert,
    "sla": timedelta(minutes=15),
}

with DAG(
    dag_id="videostats_incremental_etl_dag",
    default_args=default_args,
    schedule_interval=None,  # событийный запуск: только из watcher или вручную
    catchup=False,
    max_active_runs=1,
    tags=["clickhouse", "videostats", "final_project"],
) as dag:

    # --- 1. Сенсор: ждём, пока в raw появятся данные новее уже обработанных ---
    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            WITH
                (SELECT max(raw_record_inserted_at) FROM storage.videostats_clean) AS clean_max,
                (SELECT max(raw_record_inserted_at) FROM staging.videostats_errors) AS errors_max
            SELECT count()
            FROM staging.videostats_raw
            WHERE record_inserted_at > greatest(clean_max, errors_max)
        """,
        mode="reschedule",
        poke_interval=5,
        timeout=60,
        do_xcom_push=True,
        soft_fail=True,  # из ЛР7: watcher мог сработать раньше, чем Kafka сбросит батч
    )

    # --- 2. Загрузка валидных и ошибочных данных, объединённая в TaskGroup ---
    @task_group(group_id="load_group")
    def load_group():

        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql="""
                WITH
                    (SELECT max(raw_record_inserted_at) FROM storage.videostats_clean) AS clean_max,
                    (SELECT max(raw_record_inserted_at) FROM staging.videostats_errors) AS errors_max
                SELECT max(record_inserted_at) as max_raw_inserted_at
                FROM staging.videostats_raw
                WHERE record_inserted_at > greatest(clean_max, errors_max)
            """,
            do_xcom_push=True,
        )

        @task(task_id="load_valid_data")
        def load_valid_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)

            ti = kwargs["ti"]

            # Извлекаем значение из XCom
            xcom_result = ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")

            if isinstance(xcom_result, list) and len(xcom_result) > 0:
                max_raw_time_raw = xcom_result[0][0] if isinstance(xcom_result[0], (list, tuple)) else xcom_result[0]
            else:
                max_raw_time_raw = xcom_result

            if isinstance(max_raw_time_raw, str):
                max_raw_time = datetime.strptime(max_raw_time_raw, "%Y-%m-%d %H:%M:%S")
            else:
                max_raw_time = max_raw_time_raw

            max_target_time = hook.get_first(
                "SELECT max(raw_record_inserted_at) FROM storage.videostats_clean"
            )[0]

            param1 = max_target_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            param2 = max_raw_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

            rows_before = hook.get_first(f"""
                SELECT count()
                FROM storage.videostats_clean
                WHERE raw_record_inserted_at > '{param1}'
                  AND raw_record_inserted_at <= '{param2}'
            """)[0]

            insert_sql = f"""
                INSERT INTO storage.videostats_clean
                (
                    videostatsid, ytvideoid, event_time, views,
                    comments, likes, dislikes, raw_record_inserted_at
                )
                SELECT
                    videostatsid, ytvideoid, event_time, views,
                    comments, likes, dislikes, '{param2}' as raw_record_inserted_at
                FROM staging.videostats_valid_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """
            hook.run(insert_sql)

            rows_after = hook.get_first(f"""
                SELECT count()
                FROM storage.videostats_clean
                WHERE raw_record_inserted_at > '{param1}'
                  AND raw_record_inserted_at <= '{param2}'
            """)[0]
            inserted_rows = rows_after - rows_before
            logging.info(f"Вставлено валидных записей: {inserted_rows}")
            return inserted_rows

        @task(task_id="load_error_data")
        def load_error_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)

            ti = kwargs["ti"]

            xcom_result = ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")

            if isinstance(xcom_result, list) and len(xcom_result) > 0:
                max_raw_time_raw = xcom_result[0][0] if isinstance(xcom_result[0], (list, tuple)) else xcom_result[0]
            else:
                max_raw_time_raw = xcom_result

            if isinstance(max_raw_time_raw, str):
                max_raw_time = datetime.strptime(max_raw_time_raw, "%Y-%m-%d %H:%M:%S")
            else:
                max_raw_time = max_raw_time_raw

            max_target_time = hook.get_first(
                "SELECT max(raw_record_inserted_at) FROM staging.videostats_errors"
            )[0]
            max_target_time = max_target_time or datetime(1970, 1, 1)

            param1 = max_target_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            param2 = max_raw_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

            rows_before = hook.get_first(f"""
                SELECT count()
                FROM staging.videostats_errors
                WHERE raw_record_inserted_at > '{param1}'
                  AND raw_record_inserted_at <= '{param2}'
            """)[0]

            insert_sql = f"""
                INSERT INTO staging.videostats_errors
                (
                    videostatsid, ytvideoid, views, comments, likes, dislikes, `timestamp`,
                    _topic, _partition, _offset, _error, _raw_message,
                    raw_record_inserted_at, error_reason
                )
                SELECT
                    videostatsid, ytvideoid, views, comments, likes, dislikes, `timestamp`,
                    _topic, _partition, _offset, _error, _raw_message,
                    '{param2}' as raw_record_inserted_at, error_reason
                FROM staging.videostats_errors_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """
            hook.run(insert_sql)

            rows_after = hook.get_first(f"""
                SELECT count()
                FROM staging.videostats_errors
                WHERE raw_record_inserted_at > '{param1}'
                  AND raw_record_inserted_at <= '{param2}'
            """)[0]
            inserted_errors = rows_after - rows_before
            logging.info(f"Вставлено ошибочных записей: {inserted_errors}")
            return inserted_errors

        valid = load_valid_data()
        errors = load_error_data()

        get_max_raw_inserted_at >> valid
        get_max_raw_inserted_at >> errors

        return {
            "valid": valid,
            "errors": errors,
            "max_raw_inserted_at": get_max_raw_inserted_at,
        }

    # --- 3. Проверка итогов через XCom ---
    @task(task_id="check_results")
    def get_check_results(valid_rows: int, error_rows: int) -> dict:
        summary = {"inserted_rows": valid_rows, "inserted_errors": error_rows}
        logging.info(f"Итог загрузки: {summary}")
        return summary

    # --- 4. Уведомление ---
    @task(task_id="notify")
    def do_notify(summary: dict):
        if summary["inserted_rows"] == 0 and summary["inserted_errors"] == 0:
            logging.warning(
                "За этот запуск новых данных не было (inserted=0). Это нормально при повторном запуске."
            )
        else:
            logging.info(f"Загрузка завершена успешно: {summary}")

    load_result = load_group()
    check_task = get_check_results(load_result["valid"], load_result["errors"])
    notify_task = do_notify(check_task)

    wait_for_new_raw_data >> load_result["max_raw_inserted_at"] >> load_result["valid"] >> check_task >> notify_task
    wait_for_new_raw_data >> load_result["max_raw_inserted_at"] >> load_result["errors"] >> check_task >> notify_task
```

---

## Результаты проверок

### 1. Kafka CLI

Вывод `kafka-topics.sh --describe` (топик с 3 партициями) и `kafka-consumer-groups.sh --describe` для обеих групп (`clickhouse_videostats_group` и `airflow_kafka_watcher_group`), демонстрирующий движение оффсетов и обнуление `LAG = 0`:

```text
Topic: videostats_stream	TopicId: aw3q7STjScidVyduzaBPSg	PartitionCount: 3	ReplicationFactor: 1	Configs: 
	Topic: videostats_stream	Partition: 0	Leader: 1	Replicas: 1	Isr: 1	Elr: 	LastKnownElr: 
	Topic: videostats_stream	Partition: 1	Leader: 1	Replicas: 1	Isr: 1	Elr: 	LastKnownElr: 
	Topic: videostats_stream	Partition: 2	Leader: 1	Replicas: 1	Isr: 1	Elr: 	LastKnownElr: 
===== GROUPS =====

GROUP                       TOPIC             PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                                                     HOST            CLIENT-ID
clickhouse_videostats_group videostats_stream 0          66649           66649           0               ClickHouse-clickhouse-single-node-staging-videostats_queue-ff57ac12-21fb-4dde-8cd3-d1ab168bebd8 /172.18.0.10    ClickHouse-clickhouse-single-node-staging-videostats_queue
clickhouse_videostats_group videostats_stream 1          66645           66645           0               ClickHouse-clickhouse-single-node-staging-videostats_queue-ff57ac12-21fb-4dde-8cd3-d1ab168bebd8 /172.18.0.10    ClickHouse-clickhouse-single-node-staging-videostats_queue
clickhouse_videostats_group videostats_stream 2          66781           66781           0               ClickHouse-clickhouse-single-node-staging-videostats_queue-ff57ac12-21fb-4dde-8cd3-d1ab168bebd8 /172.18.0.10    ClickHouse-clickhouse-single-node-staging-videostats_queue---

GROUP                       TOPIC             PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
airflow_kafka_watcher_group videostats_stream 0          66649           66649           0               rdkafka-535162ac-ffff-4483-a765-83cbed4db23e /172.18.0.4     rdkafka
airflow_kafka_watcher_group videostats_stream 1          66645           66645           0               rdkafka-535162ac-ffff-4483-a765-83cbed4db23e /172.18.0.4     rdkafka
airflow_kafka_watcher_group videostats_stream 2          66781           66781           0               rdkafka-535162ac-ffff-4483-a765-83cbed4db23e /172.18.0.4     rdkafka
```

### 2. Deferrable-режим в Airflow UI

Скриншоты из Grid View, где зафиксирован фиолетовый статус `deferred` у задачи `AwaitMessageSensor` (`wait_for_kafka_stream`) и у задачи `TriggerDagRunOperator` (`trigger_incremental_etl_dag`):

![Deferred у AwaitMessageSensor](01_deferred_sensor.png)

![Deferred у TriggerDagRunOperator](03_trigger_deferred.png)

Итоговый Grid View watcher-а (успешный запуск + следующий запуск в ожидании Kafka):

![Grid View watcher-а](02_watcher_grid_final.png)

### 3. Логи `ConsumeFromTopicOperator`

Фрагмент лога задачи `consume_microbatch` в Airflow, подтверждающий вычитывание микробатча из Kafka с `commit_cadence="end_of_operator"` (лог задачи Airflow):

```text
[2026-12-24T09:35:35.141+0000] {videostats_kafka_callbacks.py:24} INFO - [Consumed] partition=1 offset=66640 kind=json_ok payload_preview={"videostatsid": "2", "ytvideoid": "O4NB73HTlxI", "views": "3673770", "comments": "31565", "likes": "278477", "dislikes": "4705", "timestamp": "2019-04-15 04:42
[2026-12-24T09:35:35.142+0000] {videostats_kafka_callbacks.py:24} INFO - [Consumed] partition=1 offset=66641 kind=json_ok payload_preview={"videostatsid": "4", "ytvideoid": "adzYW5DZoWs", "views": "21567972", "comments": "79208", "likes": "478496", "dislikes": "61703", "timestamp": "2019-04-15 04:
[2026-12-24T09:35:35.142+0000] {videostats_kafka_callbacks.py:24} INFO - [Consumed] partition=1 offset=66642 kind=json_ok payload_preview={"videostatsid": "6", "ytvideoid": "g7itQNVeFB4", "views": "557918", "comments": "4100", "likes": "19912", "dislikes": "1087", "timestamp": "2019-04-15 04:42:53
[2026-12-24T09:35:35.143+0000] {videostats_kafka_callbacks.py:24} INFO - [Consumed] partition=1 offset=66643 kind=json_ok payload_preview={"videostatsid": "8", "ytvideoid": "qOkZiVlQHMs", "views": "687215", "comments": "1503", "likes": "16473", "dislikes": "188", "timestamp": "2019-04-15 04:42:53"
[2026-12-24T09:35:35.143+0000] {videostats_kafka_callbacks.py:24} INFO - [Consumed] partition=1 offset=66644 kind=json_ok payload_preview={"videostatsid": "10", "ytvideoid": "5jDsPkPjVK4", "views": "527506", "comments": "3267", "likes": "23916", "dislikes": "816", "timestamp": "not-a-date"}
[2026-12-24T09:35:35.143+0000] {videostats_kafka_callbacks.py:24} INFO - [Consumed] partition=2 offset=66777 kind=json_ok payload_preview={"videostatsid": "3", "ytvideoid": "VVRcXtSjPcE", "views": "253613", "comments": "1025", "likes": "4587", "dislikes": "87", "timestamp": "2019-04-15 04:42:51"}
[2026-12-24T09:35:35.143+0000] {videostats_kafka_callbacks.py:24} INFO - [Consumed] partition=2 offset=66778 kind=json_ok payload_preview={"videostatsid": "5", "ytvideoid": "p_8yK2kmxoo", "views": "2385064", "comments": "10703", "likes": "133304", "dislikes": "1323", "timestamp": "2019-04-15 04:42
[2026-12-24T09:35:35.143+0000] {videostats_kafka_callbacks.py:24} INFO - [Consumed] partition=2 offset=66779 kind=json_ok payload_preview={"videostatsid": "7", "ytvideoid": "BJzJtm7OfdQ", "views": "730353", "comments": "5548", "likes": "54053", "dislikes": "778", "timestamp": "2019-04-15 04:42:53"
[2026-12-24T09:35:35.143+0000] {videostats_kafka_callbacks.py:24} INFO - [Consumed] partition=2 offset=66780 kind=json_ok payload_preview={"videostatsid": "9", "ytvideoid": "I47_jCtfYlE", "views": "1233841", "comments": "5023", "likes": "15003", "dislikes": "451", "timestamp": "2019-04-15 04:42:54
[2026-12-24T09:35:45.145+0000] {consume.py:198} INFO - committing offset at end_of_operator
```

### 4. Работа XCom и карантина ошибок

Скриншоты XCom у задач `load_group.load_valid_data`, `load_group.load_error_data`, `check_results` (фактические значения из Airflow UI):

![XCom load_valid_data](04_xcom_load_valid.png)

![XCom load_error_data](04_xcom_load_error.png)

![XCom check_results](04_xcom_check_results.png)

Общий список XCom по DAG-у:

![Список XCom](04_xcom_list.png)

SQL-запрос к `staging.videostats_errors` с группировкой по `error_reason` (видны ошибки бизнес-правил и ошибки парсинга `_error` на битых JSON) — скриншоты из DBeaver:

![Ошибки по error_reason в DBeaver](dbeaver_02_errors_by_reason.png)

![Примеры битого JSON в DBeaver](dbeaver_02b_parse_error_samples.png)

Фактический вывод запроса:

```text
error_reason	cnt
kafka_json_parse_error	8002
engagement_gt_views	4003
bad_timestamp	4002
bad_views	4001
comments_gt_views	4001
```

### 5. Сверка баланса по трём слоям

Запрос подтверждает, что сумма строк в `storage.videostats_clean` и `staging.videostats_errors` сходится с обработанным объёмом из `staging.videostats_raw`, а витрины в `data_marts` возвращают корректные агрегаты через `-Merge`.

![Баланс слоёв в DBeaver](dbeaver_01_balance.png)

Фактический вывод баланса:

```text
layer	rows_cnt
3_staging_errors	24009
2_storage_clean	176066
1_staging_raw	200075
```

Итог: `200 075 = 176 066 + 24 009` (raw = clean + errors).

Витрина `data_marts.v_videostats_mart_daily` через `-Merge` (скриншот из DBeaver):

![Витрина через -Merge в DBeaver](dbeaver_03_mart_merge.png)

Итоги витрины: 3 608 строк (день × видео), 176 066 снимков, сумма `sum_views` = 581 165 881 714, период 2019-04-15 — 2019-05-16.

### 6. Доказательство оптимизации запросов в ClickHouse

Замеры выполнены по методике ЛР2 и ЛР4: `SETTINGS use_query_cache = 0`, после каждого запроса `SYSTEM FLUSH LOGS`, метрики из `system.query_log` (`type = 'QueryFinish'`), для каждого варианта — 1 прогревочный прогон и 5 замеров, в таблице — медианы.

Аналитические запросы (A–D) приведены в `sql/report_queries.sql`; сводка `system.query_log` в DBeaver:

![Сводка system.query_log в DBeaver](dbeaver_06_perf_queries.png)

| Вариант запроса | read_rows (медиана) | read_bytes (медиана) | query_duration_ms (медиана) | Комментарий |
|---|---:|---:|---:|---|
| A. `staging.videostats_raw` (все String) | 200 075 | 12 446 066 | 14,0 | читает весь raw, парсинг на лету |
| B. `storage.videostats_clean` с проекцией | 1 643 | 177 444 | 4,0 | выбран `p_daily_video` |
| C. `storage.videostats_clean` без проекции | 55 640 | 1 001 520 | 5,0 | `optimize_use_projections = 0` |
| D. `data_marts.v_videostats_mart_daily` (`-Merge`) | 1 643 | 384 462 | 5,0 | предварительно агрегированные состояния |

Селективность кандидатов на skip-индекс и размеры таблиц на диске (DBeaver):

![Селективность в DBeaver](dbeaver_04b_selectivity.png)

![Размеры таблиц system.parts в DBeaver](dbeaver_04_selectivity_parts.png)

Вывод `EXPLAIN indexes = 1`, доказывающий реальное отсечение гранул (`idx_views_minmax`: `Granules: 3/25`, `Parts: 2/5`):

![EXPLAIN indexes=1 в DBeaver](dbeaver_05_explain_indexes.png)

Вывод `EXPLAIN actions = 1` (в ClickHouse 24.8.14 команда `EXPLAIN projections = 1` не поддерживается — `Unknown setting "projections"`), доказывающий использование проекции `p_daily_video` (`ReadFromMergeTree (p_daily_video)`):

![EXPLAIN actions=1 (проекция) в DBeaver](dbeaver_07_explain_projection.png)

### Дополнительные проверки: сбой, retries и идемпотентность

При временной замене `CLICKHOUSE_CONN_ID` на несуществующее соединение `click_test_broken` задача `wait_for_new_raw_data` прошла две попытки (`up_for_retry` → `failed`), после чего `on_failure_alert` вывел строку `[ALERT]`. После возврата корректного `conn_id` следующий запуск успешно обработал накопившиеся 5 строк.

![Сбой: up_for_retry](13_failure_up_for_retry.png)

![Сбой: failed после двух попыток](13_failure_retries_failed.png)

Повторный запуск ETL без новых данных: сенсор перешёл в `up_for_reschedule`, затем все задачи стали `skipped`; счётчики не изменились (дублей нет).

![Идемпотентность: up_for_reschedule](17_idempotency_up_for_reschedule.png)

![Идемпотентность: skipped](17_idempotency_skipped.png)
