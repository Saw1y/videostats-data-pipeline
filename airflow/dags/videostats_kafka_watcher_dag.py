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
