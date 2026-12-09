-- Tags: no-parallel-replicas
-- no-parallel-replicas: a read with parallel replicas is not split into layers, so the plans differ there.
-- Random settings limits: use_statistics=(1, None); materialize_statistics_on_insert=(1, None)

-- With `optimize_aggregation_in_order`, a read whose layers by the key read the parts like the streams of a plain read
-- (one part, or parts of disjoint ranges of keys) is split into layers, and every layer is aggregated separately.

SET optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_threads = 4, max_block_size = 1000;
SET merge_tree_min_rows_for_concurrent_read = 1000, merge_tree_min_bytes_for_concurrent_read = 1;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 1000, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 1;
-- The read is not split with `max_rows_to_group_by`, which the stateless test profile sets.
SET max_rows_to_group_by = 0;
-- CI may inject `optimize_aggregation_in_order_limit = 0`, which splits the read of a `LIMIT` of one block into layers too.
SET optimize_aggregation_in_order_limit = 1;

DROP TABLE IF EXISTS t_one_part;
DROP TABLE IF EXISTS t_overlapping;
DROP TABLE IF EXISTS t_disjoint;
DROP TABLE IF EXISTS t_skewed;
DROP TABLE IF EXISTS t_prefix;
DROP TABLE IF EXISTS t_string;
DROP TABLE IF EXISTS t_function_settings;
DROP TABLE IF EXISTS t_limit;
DROP TABLE IF EXISTS t_many_rows_per_key;

-- Every INSERT writes one block, so one part.
SET max_threads = 1, max_insert_threads = 1, max_block_size = 20000, min_insert_block_size_rows = 20000, min_insert_block_size_bytes = 0, max_insert_block_size = 20000;

CREATE TABLE t_one_part (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
INSERT INTO t_one_part SELECT intDiv(number, 10), number FROM numbers(20000);

CREATE TABLE t_overlapping (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
SYSTEM STOP MERGES t_overlapping;
INSERT INTO t_overlapping SELECT intDiv(number, 10), number FROM numbers(20000) WHERE number % 2 = 0;
INSERT INTO t_overlapping SELECT intDiv(number, 10), number FROM numbers(20000) WHERE number % 2 = 1;

-- Four parts of consecutive ranges of the key.
CREATE TABLE t_disjoint (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
SYSTEM STOP MERGES t_disjoint;
INSERT INTO t_disjoint SELECT intDiv(number, 10), number FROM numbers(0, 5000);
INSERT INTO t_disjoint SELECT intDiv(number, 10), number FROM numbers(5000, 5000);
INSERT INTO t_disjoint SELECT intDiv(number, 10), number FROM numbers(10000, 5000);
INSERT INTO t_disjoint SELECT intDiv(number, 10), number FROM numbers(15000, 5000);

CREATE TABLE t_skewed (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
INSERT INTO t_skewed SELECT if(number < 10000, 0, intDiv(number, 10)), number FROM numbers(20000);

CREATE TABLE t_prefix (a UInt8, b UInt64, v UInt64) ENGINE = MergeTree ORDER BY (a, b)
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
INSERT INTO t_prefix SELECT number % 2, intDiv(number, 10), number FROM numbers(20000);

CREATE TABLE t_string (k String, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
INSERT INTO t_string SELECT toString(intDiv(number, 10)), number FROM numbers(20000);

-- The stored key is a month name, while the query computes minutes with the same function.
SET formatdatetime_parsedatetime_m_is_month_name = 1;
CREATE TABLE t_function_settings (dt DateTime('UTC'), b UInt32) ENGINE = MergeTree ORDER BY (formatDateTime(dt, '%M'), b)
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
INSERT INTO t_function_settings SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + (number % 12) * 32 * 86400 + intDiv(number, 12) % 60 * 60, number FROM numbers(20000);
SET formatdatetime_parsedatetime_m_is_month_name = 0;

-- A `LIMIT` is pushed into the aggregation only when the `ORDER BY` follows the stored order of the key. The other
-- tables keep the randomized direction of the key.
SET force_primary_key_reverse_order = 0;
CREATE TABLE t_limit (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
INSERT INTO t_limit SELECT intDiv(number, 10), number FROM numbers(20000);

CREATE TABLE t_many_rows_per_key (k UInt64 STATISTICS(uniq_v2), v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 2048, index_granularity_bytes = '10Mi';
INSERT INTO t_many_rows_per_key SELECT intDiv(number, 1250), number FROM numbers(20000);

SET max_threads = 4, max_block_size = 1000;

SELECT 'one part: number of parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_one_part' AND active;
SELECT 'one part', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT k, sum(v) FROM t_one_part GROUP BY k);
SELECT 'overlapping parts', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT k, sum(v) FROM t_overlapping GROUP BY k);
SELECT 'disjoint parts: number of parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_disjoint' AND active;
SELECT 'disjoint parts', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT k, sum(v) FROM t_disjoint GROUP BY k);
SELECT 'frequent key', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT k, sum(v) FROM t_skewed GROUP BY k);
SELECT 'prefix with two values', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT a, sum(v) FROM t_prefix GROUP BY a);
SELECT 'full prefix', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT a, b, sum(v) FROM t_prefix GROUP BY a, b);
SELECT 'fixed prefix', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT b, sum(v) FROM t_prefix WHERE a = 1 GROUP BY b);
SELECT 'more keys', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT k, v % 3 AS r, sum(v) FROM t_one_part GROUP BY k, r);
SELECT 'monotonic function', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT intDiv(k, 100) AS d, sum(v) FROM t_one_part GROUP BY d);
SELECT 'string key', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT k, sum(v) FROM t_string GROUP BY k);
SELECT 'function of the key', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT formatDateTime(dt, '%M') AS m, count() FROM t_function_settings GROUP BY m);
SELECT 'function of the key and its argument', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT formatDateTime(dt, '%M') AS m, dt, count() FROM t_function_settings GROUP BY m, dt);
SELECT 'function of the key and a key column', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT formatDateTime(dt, '%M') AS m, b, count() FROM t_function_settings GROUP BY m, b);
SELECT 'limit of several blocks', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT k, sum(v) FROM t_limit GROUP BY k ORDER BY k LIMIT 1500);
SELECT 'limit of one block', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT k, sum(v) FROM t_limit GROUP BY k ORDER BY k LIMIT 10);
SELECT 'max_rows_to_group_by', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT k, sum(v) FROM t_one_part GROUP BY k SETTINGS max_rows_to_group_by = 1000000);
SELECT 'many rows per key', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT k, sum(v) FROM t_many_rows_per_key GROUP BY k);
SELECT 'many rows per key, no statistics', countIf(explain LIKE '%Skip merging: 1%') FROM (EXPLAIN actions = 1 SELECT k, sum(v) FROM t_many_rows_per_key GROUP BY k SETTINGS use_statistics = 0);

SELECT 'results';
SELECT count(), sum(s), sum(c), sum(m) FROM (SELECT k, sum(v) AS s, count() AS c, max(v) AS m FROM t_one_part GROUP BY k);
SELECT count(), sum(s), sum(c), sum(m) FROM (SELECT k, sum(v) AS s, count() AS c, max(v) AS m FROM t_one_part GROUP BY k) SETTINGS optimize_aggregation_in_order = 0;
SELECT count(), sum(s), sum(cityHash64(k, s)) FROM (SELECT k, sum(v) AS s FROM t_disjoint GROUP BY k);
SELECT count(), sum(s), sum(cityHash64(k, s)) FROM (SELECT k, sum(v) AS s FROM t_disjoint GROUP BY k) SETTINGS optimize_aggregation_in_order = 0;
SELECT count(), sum(s) FROM (SELECT a, b, sum(v) AS s FROM t_prefix GROUP BY a, b);
SELECT count(), sum(s) FROM (SELECT a, b, sum(v) AS s FROM t_prefix GROUP BY a, b) SETTINGS optimize_aggregation_in_order = 0;
SELECT count(), sum(s) FROM (SELECT b, sum(v) AS s FROM t_prefix WHERE a = 1 GROUP BY b);
SELECT count(), sum(s) FROM (SELECT b, sum(v) AS s FROM t_prefix WHERE a = 1 GROUP BY b) SETTINGS optimize_aggregation_in_order = 0;
SELECT count(), sum(s), sum(cityHash64(k, r, s)) FROM (SELECT k, v % 3 AS r, sum(v) AS s FROM t_one_part GROUP BY k, r);
SELECT count(), sum(s), sum(cityHash64(k, r, s)) FROM (SELECT k, v % 3 AS r, sum(v) AS s FROM t_one_part GROUP BY k, r) SETTINGS optimize_aggregation_in_order = 0;
SELECT count(), sum(s), sum(cityHash64(d, s)) FROM (SELECT intDiv(k, 100) AS d, sum(v) AS s FROM t_one_part GROUP BY d);
SELECT count(), sum(s), sum(cityHash64(d, s)) FROM (SELECT intDiv(k, 100) AS d, sum(v) AS s FROM t_one_part GROUP BY d) SETTINGS optimize_aggregation_in_order = 0;
SELECT count(), sum(s), sum(cityHash64(k, s)) FROM (SELECT k, sum(v) AS s FROM t_string GROUP BY k);
SELECT count(), sum(s), sum(cityHash64(k, s)) FROM (SELECT k, sum(v) AS s FROM t_string GROUP BY k) SETTINGS optimize_aggregation_in_order = 0;
SELECT count(), sum(s) FROM (SELECT k, sum(v) AS s FROM remote('127.0.0.{1,2}', currentDatabase(), t_one_part) GROUP BY k);
SELECT k, sum(v) FROM t_one_part GROUP BY k WITH TOTALS ORDER BY k LIMIT 1;
SELECT groupArray(k) = arraySort(groupArray(k)), count() FROM (SELECT k, sum(v) FROM t_one_part GROUP BY k ORDER BY k);
SELECT count(), sum(s) FROM (SELECT k, sum(v) AS s FROM t_limit GROUP BY k ORDER BY k LIMIT 1500);
SELECT k, sum(v) FROM t_one_part GROUP BY k ORDER BY k LIMIT 3;
SELECT k, sum(v) FROM t_one_part GROUP BY k ORDER BY k DESC LIMIT 3;
SELECT k, max(v) AS m FROM t_one_part GROUP BY k HAVING m % 999 = 0 ORDER BY k;
SELECT a, sum(s) FROM (SELECT a, b, sum(v) AS s FROM t_prefix GROUP BY a, b WITH ROLLUP) GROUP BY a ORDER BY a;
SELECT count(), sum(s) FROM (SELECT k, sum(v) AS s FROM t_one_part GROUP BY k) SETTINGS max_threads = 1;
SELECT count(), sum(s) FROM (SELECT k, sum(v) AS s FROM t_one_part GROUP BY k) SETTINGS max_threads = 16;
SELECT count(), sum(s) FROM (SELECT k, sum(v) AS s FROM t_one_part GROUP BY k) SETTINGS max_rows_to_group_by = 1000000;

DROP TABLE t_one_part;
DROP TABLE t_overlapping;
DROP TABLE t_disjoint;
DROP TABLE t_skewed;
DROP TABLE t_prefix;
DROP TABLE t_string;
DROP TABLE t_function_settings;
DROP TABLE t_limit;
DROP TABLE t_many_rows_per_key;
