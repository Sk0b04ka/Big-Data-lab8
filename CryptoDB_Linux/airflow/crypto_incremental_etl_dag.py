import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor

from crypto_callbacks import on_failure_alert

CLICKHOUSE_CONN_ID = "click_crypto"

# Как в incremental_load_v3, учитываем и партии, целиком ушедшие в карантин.
NEW_ROWS = """
    FROM staging.crypto_raw
    WHERE record_inserted_at > greatest(
        (SELECT max(raw_record_inserted_at) FROM storage.crypto_clean),
        (SELECT max(raw_record_inserted_at) FROM staging.crypto_errors)
    )
"""


def load_data(target, view, end, rows_before):
    hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
    start = hook.get_first(f"SELECT toString(max(raw_record_inserted_at)) FROM {target}")[0]
    # При повторе задачи уже загруженная часть окна не читается.
    if start < end:
        hook.run(f"""
            INSERT INTO {target} (* EXCEPT record_inserted_at)
            SELECT * FROM {view}(
                inserted_at_start = '{start}',
                inserted_at_end = '{end}'
            )
        """)
    rows_after = hook.get_first(f"SELECT count() FROM {target}")[0]
    return rows_after - rows_before


with DAG(
    dag_id="crypto_incremental_etl_dag",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "airflow",
        "start_date": datetime(2026, 1, 1),
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "sla": timedelta(minutes=15),
        "on_failure_callback": on_failure_alert,
    },
) as dag:
    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="SELECT 1 " + NEW_ROWS + " LIMIT 1",
        mode="reschedule",
        poke_interval=5,
        timeout=15,
        soft_fail=True,
    )

    @task_group(group_id="load_group")
    def load_group():
        # Фиксируем границу и счётчики до старта обеих ветвей.
        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql="""
                SELECT toString(max(record_inserted_at)), count(),
                       (SELECT count() FROM storage.crypto_clean),
                       (SELECT count() FROM staging.crypto_errors)
            """ + NEW_ROWS,
            do_xcom_push=True,
        )

        @task
        def load_valid_data(window) -> int:
            end, _, rows_before, _ = window[0]
            return load_data("storage.crypto_clean", "staging.crypto_valid_view", end, rows_before)

        @task
        def load_error_data(window) -> int:
            end, _, _, rows_before = window[0]
            return load_data("staging.crypto_errors", "staging.crypto_errors_view", end, rows_before)

        window = get_max_raw_inserted_at.output
        return window, load_valid_data(window), load_error_data(window)

    @task(multiple_outputs=False)
    def check_results(window, valid_rows, error_rows) -> dict:
        raw_rows = window[0][1]
        if valid_rows + error_rows != raw_rows:
            raise ValueError(f"Баланс нарушен: raw={raw_rows}, clean={valid_rows}, errors={error_rows}")
        return {"inserted_rows": valid_rows, "inserted_errors": error_rows}

    @task
    def notify(summary):
        logging.info("Итог загрузки: %s", summary)

    window, valid, errors = load_group()
    wait_for_new_raw_data >> window
    notify(check_results(window, valid, errors))
