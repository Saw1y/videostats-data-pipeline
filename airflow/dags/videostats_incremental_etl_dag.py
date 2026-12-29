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