# CryptoDB — запуск в VirtualBox под Linux

Используйте Ubuntu с Docker Engine, Docker Compose v2 с поддержкой include и доступом к Docker. В VirtualBox подключите NAT для выхода в Интернет и адаптер Host-only для доступа с основного компьютера.

## 1. Подготовить окружение и скачать CSV

Передайте архив в домашнюю папку виртуальной машины. Выполняйте команды в одной сессии Bash внутри ВМ.

```bash
sudo apt-get update
sudo apt-get install -y unzip curl python3-venv
cd ~
unzip CryptoDB_Linux.zip
cd CryptoDB
ip -br -4 addr
```

Вместо 192.168.56.101 укажите IPv4-адрес адаптера Host-only виртуальной машины.

```bash
export VM_IP=192.168.56.101
export COMPOSE_FILE=docker-compose-clickhouse-airflow-kafka.yaml
python3 -m venv .venv
.venv/bin/python -m pip install kafka-python-ng==2.2.3
curl -fL -o liquidations_full_20260807.csv https://huggingface.co/datasets/ochinimus/crypto-liquidation-ticks/resolve/2bdfa28137d55d47aa208ae09791e34e6dae6a9c/liquidations_full_20260807.csv
```

## 2. Запустить Kafka и создать топик crypto_stream

```bash
docker compose up -d --wait kafka
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic crypto_stream --partitions 3 --replication-factor 1
```

## 3. Запустить ClickHouse и Airflow

```bash
mkdir -p airflow/dags
cp airflow/crypto_*.py airflow/dags/

chmod 755 airflow/dags
chmod 644 airflow/dags/*.py
chmod 644 airflow/config/airflow.cfg
chmod 644 clickhouse/config.xml
chmod 644 clickhouse/keeper_config.xml
chmod 644 SQL/*.sql

docker compose build airflow-init
docker compose --parallel 1 up -d --no-build
```

## 4. Настроить подключения Airflow

С основного компьютера откройте [Airflow](http://192.168.56.101:8080) по адресу ВМ. Логин и пароль — `airflow` / `airflow`. В разделе **Admin → Connections** нажмите **+** и создайте два подключения.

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

В терминале ВМ запустите отправку первых 500 записей. Для всего файла перед первым запуском задайте в `producer.py` значение `LIMIT = 1_442_664`.

```bash
.venv/bin/python producer.py
```
