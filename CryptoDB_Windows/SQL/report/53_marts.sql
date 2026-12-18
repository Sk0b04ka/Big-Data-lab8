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
