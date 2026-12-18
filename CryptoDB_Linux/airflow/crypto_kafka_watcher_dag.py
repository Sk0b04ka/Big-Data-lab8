from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor

from crypto_callbacks import on_failure_alert

KAFKA_CONN_ID = "kafka_crypto"
TOPIC = "crypto_stream"

with DAG(
    dag_id="crypto_kafka_watcher_dag",
    start_date=datetime(2026, 1, 1),
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "sla": timedelta(minutes=15),
        "on_failure_callback": on_failure_alert,
    },
) as dag:
    # В провайдере 1.16.0 AwaitMessageSensor сам вызывает defer().
    wait_for_message = AwaitMessageSensor(
        task_id="wait_for_message",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC],
        apply_function="crypto_callbacks.any_message_exists",
        commit_offset=False,
    )

    consume_batch = ConsumeFromTopicOperator(
        task_id="consume_message_batch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC],
        apply_function="crypto_callbacks.process_consumed_batch",
        commit_cadence="end_of_operator",
        max_messages=100_000,
        max_batch_size=10_000,
        poll_timeout=10,
    )

    trigger_etl = TriggerDagRunOperator(
        task_id="trigger_incremental_etl",
        trigger_dag_id="crypto_incremental_etl_dag",
        wait_for_completion=True,
        deferrable=True,
        poke_interval=10,
    )

    wait_for_message >> consume_batch >> trigger_etl
