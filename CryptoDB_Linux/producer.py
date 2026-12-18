import csv
import json
from decimal import Decimal
from itertools import islice
from pathlib import Path

from kafka import KafkaProducer

CSV_FILE = Path(__file__).with_name("liquidations_full_20260807.csv")
KAFKA_SERVER = "127.0.0.1:9094"
TOPIC = "crypto_stream"
OFFSET = 0
LIMIT = 1_442_664


def make_message(row, number):
    if number % 25 == 0:
        return '{"broken_json_payload": 12345'

    # В исходном CSV встречаются цены в экспоненциальной записи.
    for field in ("size", "price", "usd"):
        value = row[field]
        if "e" in value.lower():
            row[field] = format(Decimal(value), "f")

    if number % 10 == 0:
        row["price"] = "-1"
    return json.dumps(row)


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        api_version_auto_timeout_ms=10000,
        acks="all",
        value_serializer=lambda value: value.encode("utf-8"),
    )
    sent = 0
    pending = []
    try:
        with CSV_FILE.open(encoding="utf-8-sig", newline="") as file:
            rows = islice(csv.DictReader(file), OFFSET, OFFSET + LIMIT)
            for number, row in enumerate(rows, start=OFFSET + 1):
                payload = make_message(row, number)
                pending.append(producer.send(TOPIC, value=payload, partition=(number - 1) % 3))
                sent += 1
                if len(pending) == 10000:
                    for result in pending:
                        result.get(timeout=60)
                    pending.clear()
                    print("Отправлено:", sent)
        producer.flush()
        for result in pending:
            result.get(timeout=60)
    finally:
        producer.close()
    print("Подтверждено Kafka:", sent)


if __name__ == "__main__":
    main()
