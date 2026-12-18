CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;

-- 1. Приём событий из Kafka
CREATE TABLE IF NOT EXISTS staging.crypto_queue
(
    ts_ms Nullable(String),
    utc_time Nullable(String),
    symbol Nullable(String),
    exchange Nullable(String),
    event Nullable(String),
    size Nullable(String),
    price Nullable(String),
    usd Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'crypto_stream',
    kafka_group_name = 'clickhouse_crypto_group',
    kafka_format = 'JSONEachRow',
    kafka_handle_error_mode = 'stream';

CREATE TABLE IF NOT EXISTS staging.crypto_raw
(
    ts_ms Nullable(String),
    utc_time Nullable(String),
    symbol Nullable(String),
    exchange Nullable(String),
    event Nullable(String),
    size Nullable(String),
    price Nullable(String),
    usd Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS staging.mv_crypto_kafka TO staging.crypto_raw AS
SELECT
    ts_ms, utc_time, symbol, exchange, event, size, price, usd,
    _timestamp_ms AS _message_timestamp, _topic, _partition, _offset,
    nullIf(_error, '') AS _error, nullIf(_raw_message, '') AS _raw_message
FROM staging.crypto_queue;

-- 2. Карантин
CREATE TABLE IF NOT EXISTS staging.crypto_errors
(
    ts_ms Nullable(String),
    utc_time Nullable(String),
    symbol Nullable(String),
    exchange Nullable(String),
    event Nullable(String),
    size Nullable(String),
    price Nullable(String),
    usd Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX error_time raw_record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX reason_set error_reason TYPE set(32) GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(raw_record_inserted_at)
ORDER BY (raw_record_inserted_at, _partition, _offset);

-- 3. Окно (начало, конец]. Исходный CSV охватывает июль и август 2026 г.
CREATE VIEW IF NOT EXISTS staging.crypto_valid_view AS
WITH q0 AS
(
    SELECT *,
        toInt64OrZero(ifNull(ts_ms, '')) AS ms,
        toDecimal128OrNull(size, 8) AS qty,
        toDecimal128OrNull(price, 12) AS px,
        toDecimal128OrNull(usd, 2) AS amount
    FROM staging.crypto_raw
    WHERE record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}
      AND record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
)
SELECT
    ms AS ts_ms,
    fromUnixTimestamp64Milli(ms, 'UTC') AS utc_time,
    assumeNotNull(symbol) AS symbol,
    assumeNotNull(exchange) AS exchange,
    assumeNotNull(event) AS event,
    assumeNotNull(qty) AS size,
    assumeNotNull(px) AS price,
    assumeNotNull(amount) AS usd,
    record_inserted_at AS raw_record_inserted_at
FROM q0
WHERE _error IS NULL
  AND NOT (
      ms < 1782864000000 OR ms >= 1788220800000
      OR ifNull(q0.utc_time, '') != toString(toDateTime(intDiv(ms, 1000), 'UTC'))
      OR NOT match(ifNull(q0.symbol, ''), '^.+USDT$')
      OR ifNull(q0.exchange, '') NOT IN ('binance', 'bybit', 'okx')
      OR ifNull(q0.event, '') NOT IN ('long_liquidated', 'short_liquidated')
      OR ifNull(qty, 0) <= 0
      OR ifNull(px, 0) <= 0
      OR ifNull(amount, 0) <= 0
  );

CREATE VIEW IF NOT EXISTS staging.crypto_errors_view AS
WITH q0 AS
(
    SELECT *,
        toInt64OrZero(ifNull(ts_ms, '')) AS ms,
        toDecimal128OrNull(size, 8) AS qty,
        toDecimal128OrNull(price, 12) AS px,
        toDecimal128OrNull(usd, 2) AS amount
    FROM staging.crypto_raw
    WHERE record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}
      AND record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
)
SELECT
    ts_ms, utc_time, symbol, exchange, event, size, price, usd,
    _message_timestamp, _topic, _partition, _offset, _error, _raw_message,
    record_inserted_at AS raw_record_inserted_at,
    multiIf(
        _error IS NOT NULL, 'kafka_json_parse_error',
        ms < 1782864000000 OR ms >= 1788220800000, 'bad_ts_ms',
        ifNull(q0.utc_time, '') != toString(toDateTime(intDiv(ms, 1000), 'UTC')), 'bad_utc_time',
        NOT match(ifNull(q0.symbol, ''), '^.+USDT$'), 'bad_symbol',
        ifNull(q0.exchange, '') NOT IN ('binance', 'bybit', 'okx'), 'bad_exchange',
        ifNull(q0.event, '') NOT IN ('long_liquidated', 'short_liquidated'), 'bad_event',
        ifNull(qty, 0) <= 0, 'bad_size',
        ifNull(px, 0) <= 0, 'bad_price',
        ifNull(amount, 0) <= 0, 'bad_usd',
        ''
    ) AS error_reason
FROM q0
WHERE error_reason != '';

-- 4. Факты. Сортировка для запросов по бирже, инструменту и времени.
CREATE TABLE IF NOT EXISTS storage.crypto_clean
(
    ts_ms Int64,
    utc_time DateTime64(3, 'UTC'),
    symbol LowCardinality(String),
    exchange LowCardinality(String),
    event Enum8('long_liquidated' = 1, 'short_liquidated' = 2),
    size Decimal(38, 8),
    price Decimal(38, 12),
    usd Decimal(38, 2),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX raw_time raw_record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX usd_minmax usd TYPE minmax GRANULARITY 1,
    PROJECTION by_symbol (SELECT symbol, count(), sum(usd) GROUP BY symbol)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(utc_time)
ORDER BY (exchange, symbol, utc_time)
SETTINGS index_granularity = 2048;

-- 5. Витрина по day, exchange, symbol
CREATE TABLE IF NOT EXISTS data_marts.crypto_daily_mart
(
    day Date,
    exchange LowCardinality(String),
    symbol LowCardinality(String),
    events AggregateFunction(count),
    volume AggregateFunction(sum, Decimal(38, 2)),
    mean_usd AggregateFunction(avg, Float64),
    min_usd AggregateFunction(min, Decimal(38, 2)),
    max_usd AggregateFunction(max, Decimal(38, 2)),
    p95_usd AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (day, exchange, symbol);

CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_crypto_daily_mart
TO data_marts.crypto_daily_mart AS
SELECT
    toDate(utc_time) AS day, exchange, symbol,
    countState() AS events,
    sumState(usd) AS volume,
    avgState(toFloat64(usd)) AS mean_usd,
    minState(usd) AS min_usd,
    maxState(usd) AS max_usd,
    quantileTDigestState(0.95)(toFloat64(usd)) AS p95_usd
FROM storage.crypto_clean
GROUP BY day, exchange, symbol;

CREATE VIEW IF NOT EXISTS data_marts.crypto_daily_view AS
SELECT
    day, exchange, symbol,
    countMerge(events) AS event_count,
    sumMerge(volume) AS volume_usd,
    avgMerge(mean_usd) AS avg_usd,
    minMerge(min_usd) AS lowest_usd,
    maxMerge(max_usd) AS highest_usd,
    quantileTDigestMerge(0.95)(p95_usd) AS percentile_95
FROM data_marts.crypto_daily_mart
GROUP BY day, exchange, symbol;

-- 6. Витрина по hour, exchange, event
CREATE TABLE IF NOT EXISTS data_marts.crypto_hourly_mart
(
    hour DateTime('UTC'),
    exchange LowCardinality(String),
    event LowCardinality(String),
    events AggregateFunction(count),
    volume AggregateFunction(sum, Decimal(38, 2)),
    mean_usd AggregateFunction(avg, Float64),
    min_usd AggregateFunction(min, Decimal(38, 2)),
    max_usd AggregateFunction(max, Decimal(38, 2)),
    p95_usd AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(hour)
ORDER BY (hour, exchange, event);

CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_crypto_hourly_mart
TO data_marts.crypto_hourly_mart AS
SELECT
    toStartOfHour(utc_time) AS hour, exchange, event,
    countState() AS events,
    sumState(usd) AS volume,
    avgState(toFloat64(usd)) AS mean_usd,
    minState(usd) AS min_usd,
    maxState(usd) AS max_usd,
    quantileTDigestState(0.95)(toFloat64(usd)) AS p95_usd
FROM storage.crypto_clean
GROUP BY hour, exchange, event;

CREATE VIEW IF NOT EXISTS data_marts.crypto_hourly_view AS
SELECT
    hour, exchange, event,
    countMerge(events) AS event_count,
    sumMerge(volume) AS volume_usd,
    avgMerge(mean_usd) AS avg_usd,
    minMerge(min_usd) AS lowest_usd,
    maxMerge(max_usd) AS highest_usd,
    quantileTDigestMerge(0.95)(p95_usd) AS percentile_95
FROM data_marts.crypto_hourly_mart
GROUP BY hour, exchange, event;
