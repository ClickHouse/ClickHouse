-- A number of distinct values estimated from the compressed size of a column (`estimate_distinct_values_from_metadata`)
-- keeps its origin through `INTERSECT` and `UNION` in the Cascades optimizer, whatever the order of their inputs: a
-- join of their result with a unique key without a known number of distinct values is not estimated larger than its inputs.
-- The local disk is set explicitly: on a remote disk no part tells the codec that its files were written with.

SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS facts;
DROP TABLE IF EXISTS dim;
DROP TABLE IF EXISTS measured;

-- `fk` is a foreign key into `dim`: 90% of the rows have the key 0, so it compresses well and gets a small estimate.
CREATE TABLE facts (id UInt32 CODEC(LZ4), fk UInt32 CODEC(LZ4))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO facts SELECT number, if(number % 10 = 0, intHash32(number) % 100000, 0) FROM numbers(100000);

-- Dimension tables with a unique key that does not compress: without statistics, and with `uniq` statistics.
CREATE TABLE dim (key UInt32 CODEC(LZ4), name String)
ENGINE = MergeTree ORDER BY name
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO dim SELECT number, toString(intHash64(number)) FROM numbers(100000);

CREATE TABLE measured (key UInt32 CODEC(LZ4), name String)
ENGINE = MergeTree ORDER BY name
SETTINGS storage_policy = 'default', auto_statistics_types = 'uniq', min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO measured SELECT number, toString(intHash64(number)) FROM numbers(100000);

SET enable_cascades_optimizer = 1, make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 4, explain_query_plan_default = 'legacy';

SELECT 'INTERSECT ALL of a measured key with the foreign key, joined with the unique key: 1 if the join has at most the rows of its larger input.';
SELECT toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')) BETWEEN 1 AND 100000
FROM
(
    EXPLAIN estimates = 1 SELECT count()
    FROM (SELECT key FROM measured INTERSECT ALL SELECT fk AS key FROM facts) AS j
    JOIN dim AS d ON j.key = d.key
);

SELECT 'The same with the inputs of INTERSECT ALL in the other order.';
SELECT toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')) BETWEEN 1 AND 100000
FROM
(
    EXPLAIN estimates = 1 SELECT count()
    FROM (SELECT fk AS key FROM facts INTERSECT ALL SELECT key FROM measured) AS j
    JOIN dim AS d ON j.key = d.key
);

SELECT 'UNION ALL of the foreign key with itself, joined with the unique key.';
SELECT toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')) BETWEEN 1 AND 200000
FROM
(
    EXPLAIN estimates = 1 SELECT count()
    FROM (SELECT fk AS key FROM facts UNION ALL SELECT fk AS key FROM facts) AS j
    JOIN dim AS d ON j.key = d.key
);

SET enable_cascades_optimizer = 0, make_distributed_plan = 0;

DROP TABLE facts;
DROP TABLE dim;
DROP TABLE measured;
