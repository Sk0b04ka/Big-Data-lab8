-- 4.3. Распределение ошибок
SELECT error_reason, count() AS rows_count
FROM staging.crypto_errors
GROUP BY error_reason ORDER BY rows_count DESC;

SELECT _partition, _offset, _raw_message, left(_error, 120)
FROM staging.crypto_errors
WHERE error_reason = 'kafka_json_parse_error' LIMIT 1;

SELECT _partition, count() AS messages, min(_offset), max(_offset), uniqExact(_offset)
FROM staging.crypto_raw GROUP BY _partition ORDER BY _partition;

-- 4.4. Сверка слоёв и витрин
SELECT 'raw' AS layer, count() AS rows_count FROM staging.crypto_raw
UNION ALL SELECT 'clean', count() FROM storage.crypto_clean
UNION ALL SELECT 'errors', count() FROM staging.crypto_errors;

SELECT
    (SELECT count() FROM staging.crypto_raw) AS raw_n,
    (SELECT count() FROM storage.crypto_clean) AS clean_n,
    (SELECT count() FROM staging.crypto_errors) AS errors_n,
    (SELECT countMerge(events) FROM data_marts.crypto_daily_mart) AS daily_n,
    (SELECT countMerge(events) FROM data_marts.crypto_hourly_mart) AS hourly_n,
    (SELECT sum(usd) FROM storage.crypto_clean) AS clean_usd,
    (SELECT sumMerge(volume) FROM data_marts.crypto_daily_mart) AS daily_usd,
    (SELECT sumMerge(volume) FROM data_marts.crypto_hourly_mart) AS hourly_usd,
    raw_n > 0 AND raw_n = clean_n + errors_n
        AND clean_n = daily_n AND clean_n = hourly_n
        AND clean_usd = daily_usd AND clean_usd = hourly_usd AS balanced
FORMAT Vertical;

SELECT * FROM data_marts.crypto_daily_view ORDER BY volume_usd DESC LIMIT 5;
SELECT * FROM data_marts.crypto_hourly_view ORDER BY volume_usd DESC LIMIT 5;

-- 5.1. Проекция by_symbol
SELECT symbol, count(), sum(usd)
FROM storage.crypto_clean GROUP BY symbol
SETTINGS use_query_cache=0, optimize_use_projections=0, use_skip_indexes=0,
         log_comment='crypto_clean' FORMAT Null;

SELECT symbol, count(), sum(usd)
FROM storage.crypto_clean GROUP BY symbol
SETTINGS use_query_cache=0, optimize_use_projections=1, use_skip_indexes=1,
         log_comment='crypto_projection' FORMAT Null;

EXPLAIN projections=1, indexes=1
SELECT symbol, count(), sum(usd) FROM storage.crypto_clean GROUP BY symbol;

SYSTEM FLUSH LOGS;

SELECT log_comment, query_id, query_duration_ms, read_rows, read_bytes
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query = 1
  AND log_comment IN ('crypto_clean', 'crypto_projection')
ORDER BY event_time_microseconds DESC
LIMIT 1 BY log_comment;

-- 5.2. Индекс usd_minmax
SELECT queryID(), count() FROM storage.crypto_clean WHERE usd > 1000000
SETTINGS use_query_cache=0, use_query_condition_cache=0, use_skip_indexes=0,
         log_comment='crypto_index_off';

SELECT queryID(), count() FROM storage.crypto_clean WHERE usd > 1000000
SETTINGS use_query_cache=0, use_query_condition_cache=0, use_skip_indexes=1,
         log_comment='crypto_index_on';

EXPLAIN indexes=1
SELECT count() FROM storage.crypto_clean WHERE usd > 1000000
SETTINGS use_query_condition_cache=0, use_skip_indexes_on_data_read=0;

SYSTEM FLUSH LOGS;

SELECT log_comment, query_id, query_duration_ms, read_rows, read_bytes
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query = 1
  AND log_comment IN ('crypto_index_off', 'crypto_index_on')
ORDER BY event_time_microseconds DESC
LIMIT 1 BY log_comment;

-- 5.3. Сравнение источников
SELECT symbol, count(), sum(usd)
FROM staging.crypto_valid_view(
    inserted_at_start = '1970-01-01 03:00:00.000',
    inserted_at_end = '2099-12-31 23:59:59.999'
)
GROUP BY symbol
SETTINGS use_query_cache=0, log_comment='crypto_raw' FORMAT Null;

SELECT symbol, count(), sum(usd)
FROM storage.crypto_clean GROUP BY symbol
SETTINGS use_query_cache=0, optimize_use_projections=0, use_skip_indexes=0,
         log_comment='crypto_clean' FORMAT Null;

SELECT symbol, count(), sum(usd)
FROM storage.crypto_clean GROUP BY symbol
SETTINGS use_query_cache=0, optimize_use_projections=1, use_skip_indexes=1,
         log_comment='crypto_projection' FORMAT Null;

SELECT symbol, countMerge(events), sumMerge(volume)
FROM data_marts.crypto_daily_mart GROUP BY symbol
SETTINGS use_query_cache=0, log_comment='crypto_mart' FORMAT Null;

SYSTEM FLUSH LOGS;

SELECT log_comment, query_id, query_duration_ms, read_rows, read_bytes
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query = 1
  AND log_comment IN ('crypto_raw', 'crypto_clean', 'crypto_projection', 'crypto_mart')
ORDER BY event_time_microseconds DESC
LIMIT 1 BY log_comment;
