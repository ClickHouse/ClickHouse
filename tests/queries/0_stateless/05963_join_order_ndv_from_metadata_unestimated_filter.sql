-- The number of distinct values estimated from the metadata of the parts (`estimate_distinct_values_from_metadata`)
-- describes all rows of the parts. A read with a filter returns a part of them, which can hold other values than most
-- rows, so it gets none: whether the primary key index estimates the rows of the filter or nothing does.
-- The local disk is set explicitly: on a remote disk no part tells the codec that its files were written with.

SET estimate_distinct_values_from_metadata = 1;

SET use_statistics = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS facts;
DROP TABLE IF EXISTS dim;

-- `fk` has 128 equally frequent values in random order, compressed by `ZSTD` to about 7 bits per row, and `x` is 1 in
-- one row of 1000. No statistics and wide parts, so that the sizes of the columns are known.
CREATE TABLE facts (id UInt32 CODEC(LZ4), x UInt8 CODEC(LZ4), fk UInt8 CODEC(ZSTD(1)))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0, index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;

-- A dimension table of 16 rows with a unique key, which gets no estimate.
CREATE TABLE dim (key UInt8 CODEC(LZ4), name String)
ENGINE = MergeTree ORDER BY name
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = 0, index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;

INSERT INTO facts SELECT number, number % 1000 = 0, intHash32(number) % 128 FROM numbers(100000);
INSERT INTO dim SELECT number, toString(intHash64(number)) FROM numbers(16);

SELECT 'Without a filter the join takes the estimate of `fk` from its compressed size, about 128 distinct values.';
SELECT 1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) BETWEEN 100 AND 160
FROM (EXPLAIN SELECT count() FROM facts AS f JOIN dim AS d ON f.fk = d.key);

SELECT 'A filter by the primary key gives a row estimate, but not the values of the rows it keeps: 0, `fk` gets no estimate from the size of all rows.';
SELECT 1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) BETWEEN 100 AND 160
FROM (EXPLAIN SELECT count() FROM facts AS f JOIN dim AS d ON f.fk = d.key WHERE f.id < 50000);

SELECT 'A filter that is not estimated gives no row estimate either: the join is taken as a join with the unique key of the 16 rows.';
SELECT round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')))
FROM (EXPLAIN SELECT count() FROM facts AS f JOIN dim AS d ON f.fk = d.key WHERE f.x = 1);

SELECT 'The same with the filter in a subquery.';
SELECT round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')))
FROM (EXPLAIN SELECT count() FROM (SELECT fk FROM facts WHERE x = 1) AS f JOIN dim AS d ON f.fk = d.key);

DROP TABLE facts;
DROP TABLE dim;
