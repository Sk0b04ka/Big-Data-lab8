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
