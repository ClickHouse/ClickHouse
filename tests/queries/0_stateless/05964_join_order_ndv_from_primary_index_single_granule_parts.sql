-- The number of distinct values of the first column of the primary key, estimated from the primary key index, leaves
-- out the parts of a single granule. They can have a distinct value in each row, and the estimate is taken for all
-- rows of the table: when their rows outnumber the estimate of the other parts, there is no estimate.

SET use_statistics = 1;
SET estimate_distinct_values_from_metadata = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;
SET max_partitions_per_insert_block = 0;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS big;

SELECT 'One part of two granules with a single value and 128 parts of one granule with unique values: no estimate';
CREATE TABLE t (p UInt64, k UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY k
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = 0, index_granularity = 64, index_granularity_bytes = 0, use_primary_key_cache = 0;
INSERT INTO t SELECT 0, 0 FROM numbers(128);
INSERT INTO t SELECT 1 + intDiv(number, 64), number + 1 FROM numbers(8192);
SELECT 1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) >= 4096
FROM (EXPLAIN SELECT count() FROM t AS a JOIN t AS b ON a.k = b.k);
SELECT count() FROM t AS a JOIN t AS b ON a.k = b.k;

SELECT 'A part with 1000 values in runs longer than a granule and a part of one granule with fewer rows: an estimate';
CREATE TABLE big (p UInt64, k UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY k
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = 0, index_granularity = 64, index_granularity_bytes = 0, use_primary_key_cache = 0;
INSERT INTO big SELECT 0, intDiv(number, 200) FROM numbers(200000);
INSERT INTO big SELECT 1, 1000 + number FROM numbers(10);
SELECT 1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) BETWEEN 500 AND 2000
FROM (EXPLAIN SELECT count() FROM big AS a JOIN big AS b ON a.k = b.k);

DROP TABLE t;
DROP TABLE big;
