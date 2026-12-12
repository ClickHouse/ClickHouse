-- With `max_rows_in_set`, a stream of the adaptive build throws once it has held more distinct keys than the limit,
-- also after its set of repeats gave its keys up to the buckets. So the subquery stops at its first routed chunks,
-- long before the expression that throws at its last row.

SET enable_adaptive_set = 1, max_threads = 1, max_block_size = 10000;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;

SELECT count() FROM numbers(10) WHERE number IN (SELECT number + throwIf(number = 300000, 'reached the last row') FROM numbers(300001))
SETTINGS max_rows_in_set = 1000; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
