-- The dictionary of a `LowCardinality` column is read for the number of distinct values only when it is small in
-- bytes, not only in the number of keys, see the setting `estimate_distinct_values_from_metadata`.

SET use_statistics = 1;
SET estimate_distinct_values_from_metadata = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS small_keys;
DROP TABLE IF EXISTS large_keys;

SELECT 'A dictionary of 300 short keys: the number of its keys';
CREATE TABLE small_keys (id UInt64, s LowCardinality(String))
ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = 0;
INSERT INTO small_keys SELECT number, toString(intHash64(number % 300)) FROM numbers(1500);
SELECT 1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) BETWEEN 299 AND 302
FROM (EXPLAIN SELECT count() FROM small_keys AS a JOIN small_keys AS b ON a.s = b.s);

SELECT 'A dictionary of 300 keys that takes more than 8 MiB: it is not read, and there is no number';
CREATE TABLE large_keys (id UInt64, s LowCardinality(String))
ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = 0;
INSERT INTO large_keys SELECT number, repeat(toString(intHash64(number % 300)), 2000) FROM numbers(1500);
SELECT 1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) > 1000
FROM (EXPLAIN SELECT count() FROM large_keys AS a JOIN large_keys AS b ON a.s = b.s);

DROP TABLE small_keys;
DROP TABLE large_keys;
