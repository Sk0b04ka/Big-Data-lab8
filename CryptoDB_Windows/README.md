# CryptoDB — запуск стенда на Windows

Установите Python 3.12 и Docker Desktop с Docker Compose v2. Запустите Docker Desktop в режиме Linux containers. Откройте PowerShell в папке с `producer.py`. Все команды выполняйте в одном окне.

## 1. Подготовить окружение и скачать датасет

```powershell
$env:COMPOSE_FILE = "docker-compose-clickhouse-airflow-kafka.yaml"
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install kafka-python-ng==2.2.3
curl.exe -fL -o liquidations_full_20260807.csv https://huggingface.co/datasets/ochinimus/crypto-liquidation-ticks/resolve/2bdfa28137d55d47aa208ae09791e34e6dae6a9c/liquidations_full_20260807.csv
```

## 2. Запустить Kafka и создать топик crypto_stream

```powershell
docker compose up -d --wait kafka
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic crypto_stream --partitions 3 --replication-factor 1
```

## 3. Запустить ClickHouse и Airflow

```powershell
New-Item -ItemType Directory -Force .\airflow\dags | Out-Null
Copy-Item .\airflow\crypto_*.py .\airflow\dags\ -Force
docker compose build airflow-init
docker compose --parallel 1 up -d --no-build
```

## 4. Настроить подключения Airflow

Откройте [Airflow](http://localhost:8080). Логин и пароль — `airflow` / `airflow`. В разделе **Admin → Connections** нажмите **+** и создайте два подключения.

| Connection Id | Connection Type | Параметры |
|---|---|---|
| `click_crypto` | ClickHouse | Host — `clickhouse-single-node`, Port — `8123`, Database — `default`, Login — `admin`, Password — `admin`, TLS выключен |
| `kafka_crypto` | Apache Kafka | В поле **Config Dict (Extra)** вставьте JSON ниже |

```json
{
  "bootstrap.servers": "kafka:9092",
  "group.id": "airflow_crypto_group",
  "security.protocol": "PLAINTEXT",
  "auto.offset.reset": "earliest",
  "enable.auto.commit": false,
  "session.timeout.ms": 7000,
  "heartbeat.interval.ms": 2000
}
```

## 5. Включить DAG и запустить генератор

В разделе **DAGs** включите переключатели в следующем порядке.

1. `crypto_incremental_etl_dag`
2. `crypto_kafka_watcher_dag`

В PowerShell запустите загрузку всего CSV.

```powershell
.\.venv\Scripts\python.exe .\producer.py
```
