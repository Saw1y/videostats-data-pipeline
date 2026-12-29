# Videostats Data Pipeline

[Отчёт по лабораторной работе №8](Images/report.md)

**Содержание:**

- [Описание проекта](#описание-проекта)
- [Инструкция по запуску](#инструкция-по-запуску)

---

# Описание проекта

Реализован сквозной (Event-Driven End-to-End) пайплайн обработки статистики YouTube-видео с использованием Apache Kafka, ClickHouse и Apache Airflow.

Пайплайн принимает поток снимков метрик видео, сохраняет исходные сообщения в Kafka и ClickHouse, проверяет качество данных, отделяет ошибочные записи в карантин и формирует аналитическую витрину.

### Датасет

Используется датасет [timeseries_trending_youtube_videos_2019-04-15_to_2020-04-15](https://huggingface.co/datasets/jettisonthenet/timeseries_trending_youtube_videos_2019-04-15_to_2020-04-15).

- 1 541 128 записей;
- 7 полей: `videostatsid`, `ytvideoid`, `views`, `comments`, `likes`, `dislikes`, `timestamp`;
- 11 369 уникальных видео;
- период: с 15 апреля 2019 года по 14 апреля 2020 года;
- пропусков и дублей `videostatsid` нет;
- 19 реальных аномалий `likes + dislikes > views`, 2 027 записей с `comments = 0`.

В наборе представлены накопительные значения метрик видео на момент снимка: количество просмотров, комментариев, лайков и дизлайков.

### Структура данных

| Поле | Описание |
| --- | --- |
| `videostatsid` | Идентификатор снимка статистики (события) |
| `ytvideoid` | Идентификатор YouTube-видео (11 символов) |
| `views` | Количество просмотров на момент снимка |
| `comments` | Количество комментариев |
| `likes` | Количество лайков |
| `dislikes` | Количество дизлайков |
| `timestamp` | Дата и время снимка статистики |

### Схема пайплайна

![Схема пайплайна](Images/pipeline.png)

### Слои хранения

#### Staging

Содержит очередь Kafka (`staging.videostats_queue`), таблицу исходных сообщений `staging.videostats_raw` с TTL 30 дней, материализованное представление `staging.mv_videostats_kafka`, параметризованные представления `staging.videostats_valid_view` и `staging.videostats_errors_view` и таблицу ошибочных записей `staging.videostats_errors`. Исходные данные сохраняются вместе с метаданными Kafka (`_topic`, `_partition`, `_offset`, `_message_timestamp`, `_error`, `_raw_message`).

#### Storage

Таблица `storage.videostats_clean` содержит валидные записи со строгими типами (`UInt32` для идентификаторов и метрик, `LowCardinality(String)` для `ytvideoid`, `DateTime('UTC')` для времени события). Для ускорения аналитических запросов используются skip-индексы `idx_views_minmax`, `idx_comments_minmax`, `idx_raw_record_inserted_at_minmax` и проекция `p_daily_video`.

#### Data Marts

Витрина `data_marts.videostats_mart_daily` на `AggregatingMergeTree` содержит суточные агрегаты по видео: количество снимков, сумму, среднее, максимум просмотров, средние комментарии, лайки, дизлайки и 95-й процентиль просмотров. Обновляется автоматически через `data_marts.mv_videostats_mart_daily` при вставке в `storage.videostats_clean`; чтение выполняется через `data_marts.v_videostats_mart_daily` (`*Merge`).

### Потоковая обработка и оркестрация

- `data/stream_generator.py` читает CSV и отправляет сообщения в Kafka-топик `videostats_stream` (3 партиции) в формате JSONEachRow, инжектируя бизнес-ошибки (каждое 10-е сообщение) и синтаксически битый JSON (каждое 25-е).
- ClickHouse читает топик своей consumer-группой `clickhouse_videostats_group` через `ENGINE = Kafka` и складывает сообщения в `staging.videostats_raw`.
- `videostats_kafka_watcher_dag` (`@continuous`) ждёт сообщение в Kafka через `AwaitMessageSensor` (deferred), вычитывает микробатч через `ConsumeFromTopicOperator` с `commit_cadence="end_of_operator"`, проверяет наличие необработанных строк в `raw` (`wait_for_raw_data`) и запускает ETL через `TriggerDagRunOperator(deferrable=True)`.
- `videostats_incremental_etl_dag` (`schedule_interval=None`) ждёт появления новых строк, инкрементально переносит валидные записи в `storage.videostats_clean`, а ошибочные в `staging.videostats_errors`, передаёт счётчики через XCom и поддерживает `retries`, `on_failure_callback` (`[ALERT]`) и `TaskGroup`.

### Контроль качества данных

Проверяются:

- ошибки разбора JSON (`kafka_json_parse_error`);
- корректность `videostatsid` (`bad_videostatsid`);
- длина `ytvideoid` (`bad_ytvideoid`);
- корректность `timestamp` (`bad_timestamp`);
- корректность числовых метрик (`bad_views`, `bad_comments`, `bad_likes`, `bad_dislikes`);
- логические ограничения `comments <= views` (`comments_gt_views`) и `likes + dislikes <= views` (`engagement_gt_views`).

Нулевые значения `views`, `comments`, `likes`, `dislikes` допустимы. Ошибочные записи сохраняются отдельно с кодом `error_reason`.

### Результат проекта

Реализован конвейер от имитации потока событий до формирования аналитической витрины. Архитектура разделяет исходные, валидные и ошибочные данные, поддерживает пакетную обработку и событийный запуск через Kafka. Проверены deferred-режим Airflow, XCom, карантин ошибок, баланс слоёв, идемпотентность, retries и `[ALERT]`, оптимизации ClickHouse (skip-индексы и проекция) и замеры `system.query_log`.

---

# Инструкция по запуску

### 1. Подготовка

Скачайте репозиторий и перейдите в его корень.

Датасет лежит в репозитории в сжатом виде: `data/videostats.csv.gz`. Генератор читает его автоматически. При желании можно распаковать:

```bash
gunzip -c data/videostats.csv.gz > data/videostats.csv
```

Впишите IP виртуальной машины в переменную `IP` и выполните две команды, они подставят его в порты ClickHouse (строки с `127.0.0.1` не изменяются):

```bash
IP=192.168.56.3
sed -i -E '/127\.0\.0\.1:/! s/"[^"]*:8123:8123"/"'"$IP"':8123:8123"/' clickhouse/docker-compose-clickhouse.yaml
sed -i -E '/127\.0\.0\.1:/! s/"[^"]*:9000:9000"/"'"$IP"':9000:9000"/' clickhouse/docker-compose-clickhouse.yaml
```

### 2. Запуск контейнеров

```bash
docker compose \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml up -d --build
```

Проверить состояние контейнеров:

```bash
docker compose \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml ps
```

### 3. Инициализация ClickHouse

Скрипты инициализации лежат в `sql/` пятью отдельными файлами и выполняются по порядку:

```bash
for f in sql/01_databases.sql \
         sql/02_staging_tables.sql \
         sql/03_staging_views.sql \
         sql/04_storage_clean.sql \
         sql/05_marts.sql; do
  docker compose \
    -f docker-compose-clickhouse-airflow-kafka-final.yaml \
    exec -T clickhouse-single-node \
    clickhouse-client --user admin --password admin --multiquery < "$f"
done
```

### 4. Создание топика в Kafka

```bash
docker exec kafka-kraft-single \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --if-not-exists \
  --topic videostats_stream \
  --partitions 3 \
  --replication-factor 1
```

### 5. Настройка Airflow

Перейдите по адресу `http://<IP_VM>:8080`

*login: airflow*

*password: airflow*

Создайте два подключения во вкладке Admin -> Connections:

**ClickHouse** (`click_test`):

- Connection Id: `click_test`
- Connection Type: `ClickHouse`
- Host: `<IP_VM>`
- Port: `8123`
- Login: `admin`
- Password: `admin`
- Schema: `default`

**Apache Kafka** (`kafka_default`), тип `Apache Kafka`, Config Dict:

```json
{
  "bootstrap.servers": "kafka:9092",
  "group.id": "airflow_kafka_watcher_group",
  "security.protocol": "PLAINTEXT",
  "auto.offset.reset": "earliest",
  "enable.auto.commit": "false"
}
```

Включите (снимите с паузы) оба DAG-а:

- `videostats_incremental_etl_dag`
- `videostats_kafka_watcher_dag`

### 6. Отправка данных в Kafka

Запустите генератор из корня проекта:

```bash
python3 data/stream_generator.py
```

Генератор читает датасет `data/videostats.csv` (или `data/videostats.csv.gz`) и отправляет сообщения в топик `videostats_stream` в формате JSONEachRow. Каждое 25-е сообщение это синтаксически битый JSON, каждое 10-е (кроме кратных 25) это бизнес-ошибка.

Для демонстрационного или массового прогона можно указать количество строк и паузу между ними в секундах:

```bash
# небольшой поток: 60 сообщений с паузой 0.1 с
python3 data/stream_generator.py 60 0.1

# массовая загрузка: 200 000 сообщений без паузы
python3 data/stream_generator.py 200000 0
```

### 7. Остановка стенда

```bash
docker compose \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml down
```

### Проверка результата

В DBeaver или в `clickhouse-client`:

```sql
SELECT 'raw' AS layer, count() AS rows_cnt FROM staging.videostats_raw
UNION ALL
SELECT 'clean', count() FROM storage.videostats_clean
UNION ALL
SELECT 'errors', count() FROM staging.videostats_errors;
```

Должен выполняться баланс `raw = clean + errors`.

### Структура репозитория

```
.
├── .gitignore
├── README.md
├── docker-compose-clickhouse-airflow-kafka-final.yaml
├── Images/
│   ├── pipeline.png                          # архитектурная схема пайплайна
│   ├── report.md                             # отчёт (Markdown)
│   └── *.png                                 # скриншоты Airflow UI и DBeaver
├── airflow/
│   ├── Dockerfile
│   ├── config/airflow.cfg
│   ├── dags/
│   │   ├── videostats_kafka_callbacks.py
│   │   ├── videostats_kafka_watcher_dag.py
│   │   └── videostats_incremental_etl_dag.py
│   └── docker-compose-airflow.yaml
├── clickhouse/
│   ├── docker-compose-clickhouse.yaml
│   ├── config.xml                            # конфиг ClickHouse из VM
│   ├── users.xml                             # пользователи ClickHouse из VM
│   └── keeper_config.xml                     # конфиг ClickHouse Keeper из VM
├── kafka/
│   └── docker-compose-kafka.yaml
├── data/
│   ├── stream_generator.py
│   ├── videostats.csv.gz                     # датасет в сжатом виде (в Git)
│   └── videostats.csv                        # распакованный датасет (локально, в .gitignore)
└── sql/
    ├── 01_databases.sql
    ├── 02_staging_tables.sql
    ├── 03_staging_views.sql
    ├── 04_storage_clean.sql
    ├── 05_marts.sql
    └── report_queries.sql                     # проверочные запросы для DBeaver
```
