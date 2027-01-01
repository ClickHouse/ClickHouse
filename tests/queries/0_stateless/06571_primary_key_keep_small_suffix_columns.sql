-- `a` changes in more than 90% of the marks, so the ratio rule alone keeps only `a` in memory.
SET max_insert_threads = 1, max_block_size = 65536;

DROP TABLE IF EXISTS t_small_suffix;
CREATE TABLE t_small_suffix (a UInt64, b UInt64, s String) ENGINE = MergeTree ORDER BY (a, b, s)
SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi', use_primary_key_cache = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
SYSTEM STOP MERGES t_small_suffix;

-- 31 marks: `b` takes 248 bytes, `s` about 1800. 1001 marks: `b` alone takes 8008 bytes.
INSERT INTO t_small_suffix SELECT number + 1, number + 1, repeat('x', 50) FROM numbers(30);
INSERT INTO t_small_suffix SELECT number + 1, number + 1, repeat('x', 50) FROM numbers(1000);

-- Columns that are not in memory are read as default values.
CREATE VIEW v_loaded AS SELECT count() AS marks, countIf(a != 0) > 0 AS has_a, countIf(b != 0) > 0 AS has_b, countIf(s != '') > 0 AS has_s
FROM mergeTreeIndex(currentDatabase(), t_small_suffix) GROUP BY part_name ORDER BY marks;

SELECT 'default, after insert';
SELECT * FROM v_loaded;

SYSTEM UNLOAD PRIMARY KEY t_small_suffix;
SYSTEM LOAD PRIMARY KEY t_small_suffix;
SELECT 'default, after load';
SELECT * FROM v_loaded;

ALTER TABLE t_small_suffix MODIFY SETTING primary_key_max_suffix_bytes_to_keep_in_memory = 1000;
SYSTEM UNLOAD PRIMARY KEY t_small_suffix;
SYSTEM LOAD PRIMARY KEY t_small_suffix;
SELECT 'limit 1000';
SELECT * FROM v_loaded;

ALTER TABLE t_small_suffix MODIFY SETTING primary_key_max_suffix_bytes_to_keep_in_memory = 0;
SYSTEM UNLOAD PRIMARY KEY t_small_suffix;
SYSTEM LOAD PRIMARY KEY t_small_suffix;
SELECT 'limit 0';
SELECT * FROM v_loaded;

DROP VIEW v_loaded;
DROP TABLE t_small_suffix;

-- A read in the order of the key skips the parts that start later, if it knows the whole key of their first row.
DROP TABLE IF EXISTS t_in_order;
CREATE TABLE t_in_order (p UInt8, a UInt64, b UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY (a, b)
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', use_primary_key_cache = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
INSERT INTO t_in_order SELECT number % 10 AS p, p * 100000 + number, number FROM numbers(100000);

SET optimize_read_in_order = 1, read_in_order_use_virtual_row = 1, enable_parallel_replicas = 0;

SELECT a, b FROM t_in_order ORDER BY a, b LIMIT 1 SETTINGS log_comment = 'kept';

ALTER TABLE t_in_order MODIFY SETTING primary_key_max_suffix_bytes_to_keep_in_memory = 0;
SYSTEM UNLOAD PRIMARY KEY t_in_order;
SELECT a, b FROM t_in_order ORDER BY a, b LIMIT 1 SETTINGS log_comment = 'skipped';

SYSTEM FLUSH LOGS query_log;
SELECT 'fewer rows are read when the columns are kept', anyIf(read_rows, log_comment = 'kept') < anyIf(read_rows, log_comment = 'skipped')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('kept', 'skipped');

DROP TABLE t_in_order;

-- `a` changes rarely in the large part, so `FINAL` needs `b` of all the parts to read the rows with one `a` in several layers.
DROP TABLE IF EXISTS t_final;
CREATE TABLE t_final (a UInt64, b UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY (a, b)
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', use_primary_key_cache = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
SYSTEM STOP MERGES t_final;
INSERT INTO t_final SELECT intDiv(number, 10000), number % 10000, 1 FROM numbers(100000);
INSERT INTO t_final SELECT intDiv(number, 100), number % 100 * 100, 2 FROM numbers(3000);

SET max_threads = 4, max_final_threads = 4, max_threads_min_free_memory_per_thread = 0, make_distributed_plan = 0,
    split_intersecting_parts_ranges_into_layers_final = 1;

SELECT 'FINAL layers, kept', count() FROM (EXPLAIN PIPELINE SELECT count(), sum(v) FROM t_final FINAL WHERE a = 5) WHERE explain LIKE '%ReplacingSorted%';
SELECT count(), sum(v) FROM t_final FINAL WHERE a = 5;

ALTER TABLE t_final MODIFY SETTING primary_key_max_suffix_bytes_to_keep_in_memory = 0;
SYSTEM UNLOAD PRIMARY KEY t_final;
SELECT 'FINAL layers, skipped', count() FROM (EXPLAIN PIPELINE SELECT count(), sum(v) FROM t_final FINAL WHERE a = 5) WHERE explain LIKE '%ReplacingSorted%';
SELECT count(), sum(v) FROM t_final FINAL WHERE a = 5;

DROP TABLE t_final;

-- The whole key is in memory without the limit, so `FINAL` uses `b`, although `a` changes in more than 90% of the marks of the two parts.
DROP TABLE IF EXISTS t_full_key;
CREATE TABLE t_full_key (a UInt64, b UInt64, s String) ENGINE = ReplacingMergeTree ORDER BY (a, b)
SETTINGS index_granularity = 1000, index_granularity_bytes = 30000, use_primary_key_cache = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0;
SYSTEM STOP MERGES t_full_key;
INSERT INTO t_full_key SELECT 2000, number, '' FROM numbers(20000);
INSERT INTO t_full_key SELECT number, 0, repeat('x', 3000) FROM numbers(4000);

SELECT 'the small part has more marks', argMin(marks, rows) > 10 * argMax(marks, rows) FROM system.parts
WHERE database = currentDatabase() AND table = 't_full_key' AND active;
SELECT 'FINAL layers, full key', count() FROM (EXPLAIN PIPELINE SELECT count() FROM t_full_key FINAL
    SETTINGS split_parts_ranges_into_intersecting_and_non_intersecting_final = 0) WHERE explain LIKE '%ReplacingSorted%';
SELECT count() FROM t_full_key FINAL;

DROP TABLE t_full_key;

-- A condition skips the same granules with and without the small columns in memory. With `b` it would select 2 granules.
DROP TABLE IF EXISTS t_filter;
CREATE TABLE t_filter (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY (a, b)
SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi', use_primary_key_cache = 0, add_minmax_index_for_numeric_columns = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.9;
INSERT INTO t_filter SELECT if(number < 5, 50, number), number FROM numbers(100);

CREATE VIEW v_marks AS SELECT
    (SELECT marks FROM (EXPLAIN ESTIMATE SELECT * FROM t_filter WHERE a = 50 AND b = 3 SETTINGS use_lightweight_primary_key_index_analysis = 0)) AS marks_full_analysis,
    (SELECT marks FROM (EXPLAIN ESTIMATE SELECT * FROM t_filter WHERE a = 50 AND b = 3 SETTINGS use_lightweight_primary_key_index_analysis = 1)) AS marks_lightweight_analysis;

SELECT 'granules, kept', * FROM v_marks;
ALTER TABLE t_filter MODIFY SETTING primary_key_max_suffix_bytes_to_keep_in_memory = 0;
SYSTEM UNLOAD PRIMARY KEY t_filter;
SELECT 'granules, skipped', * FROM v_marks;
SELECT * FROM t_filter WHERE a = 50 AND b = 3;

DROP VIEW v_marks;
DROP TABLE t_filter;
