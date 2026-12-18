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
