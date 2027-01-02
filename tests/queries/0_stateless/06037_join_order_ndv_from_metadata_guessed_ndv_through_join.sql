-- A join of two keys takes the minimum of their numbers of distinct values. When that minimum is guessed
-- (`SyntheticFallback`, with `basic` statistics only), the key that takes it stays marked as a guess, also when its
-- own number was measured. Joined with a key that has a number of distinct values estimated from metadata
-- (`estimate_distinct_values_from_metadata`), such a key gives its row count, see the test
-- `05980_join_order_ndv_from_metadata_guessed_ndv_of_unique_key`: the join is not estimated at ten times its size.

SET use_statistics = 1;
SET estimate_distinct_values_from_metadata = 1;
SET materialize_statistics_on_insert = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS facts;
DROP TABLE IF EXISTS dim_guessed;
DROP TABLE IF EXISTS dim_measured;

-- `fk` is 0 in 9 rows of 10, so its compressed size gives a small estimate far below its actual number of distinct values.
CREATE TABLE facts (id UInt32 CODEC(LZ4), fk UInt32 CODEC(ZSTD(1))) ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = 'basic', min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0;
INSERT INTO facts SELECT number, if(number % 10 = 0, intHash32(number) % 100000, 0) FROM numbers(1000000);

-- The same unique key: with a guessed number of distinct values of 10000, and with a measured one.
CREATE TABLE dim_guessed (k UInt32 CODEC(LZ4)) ENGINE = MergeTree ORDER BY k
SETTINGS auto_statistics_types = 'basic', min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0;
INSERT INTO dim_guessed SELECT number FROM numbers(100000);

CREATE TABLE dim_measured (k UInt32 CODEC(LZ4)) ENGINE = MergeTree ORDER BY k
SETTINGS auto_statistics_types = 'uniq', min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0;
INSERT INTO dim_measured SELECT number FROM numbers(100000);

SELECT 'DPsub', toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([0-9.]+) million')) BETWEEN 0.5 AND 4
FROM (EXPLAIN SELECT count() FROM facts AS f INNER JOIN (SELECT m.k AS k FROM dim_guessed AS g INNER JOIN dim_measured AS m ON g.k = m.k LIMIT 100001) AS d ON f.fk = d.k);

SELECT count() FROM facts AS f INNER JOIN (SELECT m.k AS k FROM dim_guessed AS g INNER JOIN dim_measured AS m ON g.k = m.k LIMIT 100001) AS d ON f.fk = d.k;

SET enable_cascades_optimizer = 1, make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 4, explain_query_plan_default = 'legacy';

SELECT 'Cascades', toFloat64OrZero(extract(arrayStringConcat(arrayFilter(x -> x LIKE '%JoinLogical%', groupArray(explain)), '\n'), 'rows: ~([0-9.e+]+)')) BETWEEN 500000 AND 4000000
FROM (EXPLAIN estimates = 1 SELECT count() FROM facts AS f INNER JOIN (SELECT m.k AS k FROM dim_guessed AS g INNER JOIN dim_measured AS m ON g.k = m.k LIMIT 100001) AS d ON f.fk = d.k);

DROP TABLE facts;
DROP TABLE dim_guessed;
DROP TABLE dim_measured;
