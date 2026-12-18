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
