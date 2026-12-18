SELECT error_reason, count() AS rows_count
FROM staging.crypto_errors
GROUP BY error_reason ORDER BY rows_count DESC;

SELECT _partition, _offset, _raw_message, left(_error, 120)
FROM staging.crypto_errors
WHERE error_reason = 'kafka_json_parse_error' LIMIT 1;

SELECT _partition, count() AS messages, min(_offset), max(_offset), uniqExact(_offset)
FROM staging.crypto_raw GROUP BY _partition ORDER BY _partition;
