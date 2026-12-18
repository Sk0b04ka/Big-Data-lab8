FROM apache/airflow:2.11.2-python3.12

RUN pip install --no-cache-dir \
    apache-airflow==2.11.2 \
    apache-airflow-providers-clickhousedb==1.0.1 \
    clickhouse-connect==1.14.0

RUN pip install --no-cache-dir \
    apache-airflow==2.11.2 \
    apache-airflow-providers-apache-kafka==1.16.0 \
    confluent-kafka==2.12.2
