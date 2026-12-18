import logging


def any_message_exists(message):
    return True


def process_consumed_batch(message):
    # В журнал попадают координаты, без содержимого сообщений.
    if message.offset() % 10000 == 0:
        logging.info("Kafka partition=%s offset=%s", message.partition(), message.offset())


def on_failure_alert(context):
    ti = context["task_instance"]
    logging.error("[ALERT] %s.%s, run_id=%s: %s",
                  ti.dag_id, ti.task_id, context["run_id"], context.get("exception"))
