-- Tags: no-parallel, no-random-settings, no-object-storage, no-random-detach
-- no-random-detach: test checks profile events
-- add_minmax_index_for_numeric_columns=0, auto_statistics_types='': otherwise the auto minmax index / column
-- statistics open extra files and this test counts opened files precisely.

-- Does additional index analysis round that the test doesn't expect
set enable_parallel_replicas=0;

SET use_columns_cache = 0;
DROP TABLE IF EXISTS t_index_hint;

CREATE TABLE t_index_hint (a UInt64, b UInt64)
ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, serialization_info_version = 'basic', add_minmax_index_for_numeric_columns=0, auto_statistics_types='';

INSERT INTO t_index_hint SELECT number, number FROM numbers(1000);

SYSTEM CLEAR MARK CACHE;
SELECT sum(b) FROM t_index_hint WHERE b >= 100 AND b < 200 SETTINGS max_threads = 1;

SYSTEM CLEAR MARK CACHE;
SELECT sum(b) FROM t_index_hint WHERE a >= 100 AND a < 200 AND b >= 100 AND b < 200 SETTINGS max_threads = 1, force_primary_key = 1;

SYSTEM CLEAR MARK CACHE;
SELECT sum(b) FROM t_index_hint WHERE indexHint(a >= 100 AND a < 200) AND b >= 100 AND b < 200 SETTINGS max_threads = 1, force_primary_key = 1;

SYSTEM FLUSH LOGS query_log;

SELECT
    ProfileEvents['FileOpen'],
    read_rows,
    arraySort(arrayMap(x -> splitByChar('.', x)[-1], columns))
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish'
    AND current_database = currentDatabase()
    AND query LIKE '%SELECT sum(b) FROM t_index_hint%'
ORDER BY event_time_microseconds;

DROP TABLE IF EXISTS t_index_hint;

CREATE TABLE t_index_hint
(
    a UInt64,
    s String,
    s_tokens Array(String) MATERIALIZED arrayDistinct(splitByWhitespace(s)),
    INDEX idx_tokens s_tokens TYPE bloom_filter(0.01) GRANULARITY 1,
)
ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, serialization_info_version = 'basic', auto_statistics_types='';

INSERT INTO t_index_hint (a, s) VALUES (1, 'Text with my_token') (2, 'Another text');

SYSTEM CLEAR MARK CACHE;
SYSTEM CLEAR INDEX MARK CACHE;
SYSTEM CLEAR INDEX UNCOMPRESSED CACHE;
SELECT count() FROM t_index_hint WHERE s LIKE '%my_token%' SETTINGS max_threads = 1;

SYSTEM CLEAR MARK CACHE;
SYSTEM CLEAR INDEX MARK CACHE;
SYSTEM CLEAR INDEX UNCOMPRESSED CACHE;
SELECT count() FROM t_index_hint WHERE has(s_tokens, 'my_token') AND s LIKE '%my_token%' SETTINGS max_threads = 1, force_data_skipping_indices = 'idx_tokens';

SYSTEM CLEAR MARK CACHE;
SYSTEM CLEAR INDEX MARK CACHE;
SYSTEM CLEAR INDEX UNCOMPRESSED CACHE;
SELECT count() FROM t_index_hint WHERE indexHint(has(s_tokens, 'my_token')) AND s LIKE '%my_token%' SETTINGS max_threads = 1, force_data_skipping_indices = 'idx_tokens';

SYSTEM FLUSH LOGS query_log;

SELECT
    ProfileEvents['FileOpen'],
    read_rows,
    arraySort(arrayMap(x -> splitByChar('.', x)[-1], columns))
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish'
    AND current_database = currentDatabase()
    AND query LIKE '%SELECT count() FROM t_index_hint%'
ORDER BY event_time_microseconds;

DROP TABLE t_index_hint;
