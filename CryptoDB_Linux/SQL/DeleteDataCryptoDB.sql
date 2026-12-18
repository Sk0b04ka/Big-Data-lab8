-- Только ручная очистка после остановки генератора и DAG. Смещения Kafka сохраняются.
TRUNCATE TABLE staging.crypto_raw;
TRUNCATE TABLE staging.crypto_errors;
TRUNCATE TABLE storage.crypto_clean;
TRUNCATE TABLE data_marts.crypto_daily_mart;
TRUNCATE TABLE data_marts.crypto_hourly_mart;
