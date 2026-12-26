-- A number of distinct values estimated from metadata (`estimate_distinct_values_from_metadata`) stays marked as such
-- through `UNION ALL` and `INTERSECT ALL` in the Cascades optimizer, so that an equi-join with a key without a known
-- number of distinct values also takes the row count of that key instead of inflating the estimate.

SET use_statistics = 1;
SET estimate_distinct_values_from_metadata = 1;
SET materialize_statistics_on_insert = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;
SET enable_cascades_optimizer = 1, make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 4, explain_query_plan_default = 'legacy';

DROP TABLE IF EXISTS facts;
DROP TABLE IF EXISTS dim;

-- `fk` is 0 in 9 rows of 10, so its compressed size gives a small estimate far below its actual number of distinct values.
CREATE TABLE facts (id UInt32 CODEC(LZ4), fk UInt32 CODEC(ZSTD(1))) ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = 'basic', min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0;
INSERT INTO facts SELECT number, if(number % 10 = 0, intHash32(number) % 100000, 0) FROM numbers(100000);

-- `key` is unique and gets no estimate.
CREATE TABLE dim (key UInt32 CODEC(LZ4), name String) ENGINE = MergeTree ORDER BY name
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0;
INSERT INTO dim SELECT number, toString(intHash64(number)) FROM numbers(100000);

SELECT 'UNION ALL';
SELECT toFloat64OrZero(extract(arrayStringConcat(arrayFilter(x -> x LIKE '%JoinLogical%', groupArray(explain)), '\n'), 'rows: ~([0-9.e+]+)')) BETWEEN 1 AND 2000000
FROM (EXPLAIN estimates = 1 SELECT count() FROM (SELECT fk FROM facts UNION ALL SELECT fk FROM facts) f JOIN dim d ON f.fk = d.key);

SELECT 'INTERSECT ALL';
SELECT toFloat64OrZero(extract(arrayStringConcat(arrayFilter(x -> x LIKE '%JoinLogical%', groupArray(explain)), '\n'), 'rows: ~([0-9.e+]+)')) BETWEEN 1 AND 2000000
FROM (EXPLAIN estimates = 1 SELECT count() FROM (SELECT fk FROM facts INTERSECT ALL SELECT fk FROM facts) f JOIN dim d ON f.fk = d.key);

SELECT count() FROM (SELECT fk FROM facts UNION ALL SELECT fk FROM facts) f JOIN dim d ON f.fk = d.key;

DROP TABLE facts;
DROP TABLE dim;
