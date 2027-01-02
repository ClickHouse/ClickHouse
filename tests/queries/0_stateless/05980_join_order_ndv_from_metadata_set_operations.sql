-- A number of distinct values estimated from the compressed size of a column (`estimate_distinct_values_from_metadata`)
-- describes the rows of a read, so `INTERSECT` and `UNION` do not pass it on in the Cascades optimizer, whatever the
-- order of their inputs: the join of their result is estimated as without it, while the join of the read itself is not.
-- The local disk is set explicitly: on a remote disk no part tells the codec that its files were written with.

SET estimate_distinct_values_from_metadata = 1;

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

-- The estimated rows of the join of each query, with the estimate from the compressed size and without it.
CREATE TEMPORARY TABLE join_rows (query String, with_estimate UInt8, rows Float64);

SET enable_cascades_optimizer = 1, make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 4, explain_query_plan_default = 'legacy';

INSERT INTO join_rows SELECT 'INTERSECT ALL of a measured key with the foreign key', 1, toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)'))
FROM (EXPLAIN estimates = 1 SELECT count() FROM (SELECT key FROM measured INTERSECT ALL SELECT fk AS key FROM facts) AS j JOIN dim AS d ON j.key = d.key);
INSERT INTO join_rows SELECT 'INTERSECT ALL of a measured key with the foreign key', 0, toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)'))
FROM (EXPLAIN estimates = 1 SELECT count() FROM (SELECT key FROM measured INTERSECT ALL SELECT fk AS key FROM facts) AS j JOIN dim AS d ON j.key = d.key)
SETTINGS estimate_distinct_values_from_metadata = 0;

INSERT INTO join_rows SELECT 'INTERSECT ALL of the foreign key with a measured key', 1, toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)'))
FROM (EXPLAIN estimates = 1 SELECT count() FROM (SELECT fk AS key FROM facts INTERSECT ALL SELECT key FROM measured) AS j JOIN dim AS d ON j.key = d.key);
INSERT INTO join_rows SELECT 'INTERSECT ALL of the foreign key with a measured key', 0, toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)'))
FROM (EXPLAIN estimates = 1 SELECT count() FROM (SELECT fk AS key FROM facts INTERSECT ALL SELECT key FROM measured) AS j JOIN dim AS d ON j.key = d.key)
SETTINGS estimate_distinct_values_from_metadata = 0;

INSERT INTO join_rows SELECT 'UNION ALL of the foreign key with itself', 1, toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)'))
FROM (EXPLAIN estimates = 1 SELECT count() FROM (SELECT fk AS key FROM facts UNION ALL SELECT fk AS key FROM facts) AS j JOIN dim AS d ON j.key = d.key);
INSERT INTO join_rows SELECT 'UNION ALL of the foreign key with itself', 0, toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)'))
FROM (EXPLAIN estimates = 1 SELECT count() FROM (SELECT fk AS key FROM facts UNION ALL SELECT fk AS key FROM facts) AS j JOIN dim AS d ON j.key = d.key)
SETTINGS estimate_distinct_values_from_metadata = 0;

INSERT INTO join_rows SELECT 'The foreign key itself', 1, toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)'))
FROM (EXPLAIN estimates = 1 SELECT count() FROM facts AS f JOIN dim AS d ON f.fk = d.key);
INSERT INTO join_rows SELECT 'The foreign key itself', 0, toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)'))
FROM (EXPLAIN estimates = 1 SELECT count() FROM facts AS f JOIN dim AS d ON f.fk = d.key)
SETTINGS estimate_distinct_values_from_metadata = 0;

SET enable_cascades_optimizer = 0, make_distributed_plan = 0;

SELECT 'Joins with the unique key: 1 if the join is estimated at the same rows with the estimate from the compressed size and without it.';
SELECT query, count(), min(rows) > 0 AND min(rows) = max(rows) FROM join_rows GROUP BY query ORDER BY query;
SELECT 'With the estimate, the join of the foreign key itself has at most the rows of its larger input',
    rows BETWEEN 1 AND 100000 FROM join_rows WHERE query = 'The foreign key itself' AND with_estimate;

DROP TABLE facts;
DROP TABLE dim;
DROP TABLE measured;
