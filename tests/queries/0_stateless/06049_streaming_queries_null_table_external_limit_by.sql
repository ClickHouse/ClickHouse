-- A streaming query from a `Null` table never reaches the end of its input, so `LIMIT BY` and `DISTINCT` must not
-- choose the external transforms, which buffer the output after spilling until the end of the input.

SET enable_streaming_queries = 1;

CREATE TABLE null_external_limit_by (k UInt64) ENGINE = Null;

SELECT count() FROM (EXPLAIN PIPELINE SELECT k FROM null_external_limit_by STREAM WHERE k > 0 LIMIT 1 BY k LIMIT 2
    SETTINGS max_threads = 1, max_bytes_before_external_limit_by = 1, max_bytes_ratio_before_external_limit_by = 0)
WHERE explain LIKE '%External%';

SELECT count() FROM (EXPLAIN PIPELINE SELECT DISTINCT k FROM null_external_limit_by STREAM
    SETTINGS max_threads = 1, max_bytes_before_external_distinct = 1)
WHERE explain LIKE '%External%';

SELECT count() FROM (EXPLAIN PIPELINE SELECT k FROM null_external_limit_by STREAM WHERE k > 0 LIMIT 1 BY k LIMIT 2
    SETTINGS max_threads = 1)
WHERE explain LIKE '%LimitByTransform%';
