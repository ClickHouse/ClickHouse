-- Tags: no-parallel
-- no-parallel: the reads below must be served from the columns cache, which is server-wide: `SYSTEM DROP COLUMNS CACHE`
-- drops the entries of every test, and the tests that fill the cache at the same time lower its admission probability,
-- so that the first read may write nothing to it.

-- A read that needs a part of an entry of the columns cache gets columns that refer to the memory of the cached columns
-- instead of copies of the rows. Whatever the query does with such columns - filters them, appends to them,
-- sorts them, aggregates them - the results are the same as without the cache, and the cached columns stay intact
-- for the next read.

DROP TABLE IF EXISTS t_cc_slices_wide;
DROP TABLE IF EXISTS t_cc_slices_compact;
DROP TABLE IF EXISTS t_cc_slices_copy;
DROP TABLE IF EXISTS t_cc_slices_fixed;

CREATE TABLE t_cc_slices_wide
(
    k UInt64,
    n UInt32,
    d Decimal(18, 3),
    f FixedString(5),
    s String,
    ns Nullable(String),
    nn Nullable(Int64),
    a Array(UInt16),
    ans Array(Nullable(String)),
    t Tuple(x UInt64, y String),
    m Map(String, UInt64),
    lc LowCardinality(String),
    lcn LowCardinality(Nullable(String)),
    v Variant(String, UInt64),
    sp UInt64
)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 32, index_granularity_bytes = '1G', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    ratio_of_defaults_for_sparse_serialization = 0.9;

CREATE TABLE t_cc_slices_compact AS t_cc_slices_wide
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 256, index_granularity_bytes = '1G', min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000,
    ratio_of_defaults_for_sparse_serialization = 0.9;

CREATE TABLE t_cc_slices_copy AS t_cc_slices_wide ENGINE = MergeTree ORDER BY k;

-- Two wide columns, 4 MB in memory, in a part that is smaller than a stripe of the cache.
CREATE TABLE t_cc_slices_fixed (k UInt64, n UInt32, f1 FixedString(100), f2 FixedString(100))
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '1G', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

-- A stripe of the columns cache is 256 granules. The wide part has 625 granules of 32 rows: two whole stripes and a part
-- of one. The compact part has 79 granules of 256 rows, less than a stripe: an entry of the cache is the whole part,
-- and the blocks of the reads below are parts of it. It has few granules because a compact part has a compressed block
-- for every column of every granule, and the test has to be fast under sanitizers.
INSERT INTO t_cc_slices_wide SELECT
    number,
    number % 1000,
    toDecimal64(number, 3) / 7,
    toFixedString(toString(number % 100000), 5),
    repeat(toString(number % 97), number % 5),
    if(number % 3 = 0, NULL, toString(number)),
    if(number % 5 = 0, NULL, toInt64(number) - 10000),
    arrayMap(x -> toUInt16(x + number % 10), range(number % 4)),
    arrayMap(x -> if(x % 2 = 0, NULL, toString(x + number)), range(number % 3)),
    (number * 3, toString(number % 13)),
    mapFromArrays(arrayMap(x -> toString(x), range(number % 3)), arrayMap(x -> x + number, range(number % 3))),
    toString(number % 50),
    if(number % 7 = 0, NULL, toString(number % 20)),
    multiIf(number % 3 = 0, NULL::Variant(String, UInt64), number % 3 = 1, toString(number)::Variant(String, UInt64), number::Variant(String, UInt64)),
    if(number % 100 = 0, number, 0)
FROM numbers(20000);

INSERT INTO t_cc_slices_compact SELECT * FROM t_cc_slices_wide SETTINGS use_columns_cache = 0;

INSERT INTO t_cc_slices_fixed SELECT number, number % 100, toFixedString(toString(number), 100), toFixedString(toString(number * 3), 100) FROM numbers(20000);

SELECT table, groupUniqArray(part_type), sum(rows) FROM system.parts
WHERE database = currentDatabase() AND table IN ('t_cc_slices_wide', 't_cc_slices_compact') AND active GROUP BY table ORDER BY table;

-- `clickhouse-test` randomizes the reads from and writes to the columns cache: a read is served from it only with both.
SET use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1;
-- With parallel replicas another replica may do the reads, and their `ProfileEvents` never reach the `query_log` rows checked below.
SET enable_parallel_replicas = 0;

-- The tests that ran before may have lowered the admission probability of the cache; dropping the cache resets it.
SYSTEM DROP COLUMNS CACHE;

-- Every query below runs with the cache, on both tables, and without it on the wide one: the tables have the same rows.

-- The first reads fill the cache, on one thread: with several, each stream writes the granules it reads, and the cache
-- keeps only the larger of two parts of a stripe with a gap between them, so that the stripe may miss the granules
-- that the range read below needs.
SELECT 'full scan';
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_wide SETTINGS max_threads = 1;
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_wide SETTINGS use_columns_cache = 0;
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_compact SETTINGS max_threads = 1;

SELECT 'blocks smaller than a stripe';
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_wide SETTINGS max_block_size = 1024, log_comment = 'cc_slices_wide_blocks';
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_wide SETTINGS max_block_size = 1024, use_columns_cache = 0;
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_compact SETTINGS max_block_size = 1024, log_comment = 'cc_slices_compact_blocks';

SELECT 'a range inside a stripe';
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_wide WHERE k BETWEEN 10000 AND 12500 SETTINGS log_comment = 'cc_slices_wide_range';
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_wide WHERE k BETWEEN 10000 AND 12500 SETTINGS use_columns_cache = 0;
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_compact WHERE k BETWEEN 10000 AND 12500 SETTINGS log_comment = 'cc_slices_compact_range';

SELECT 'rows filtered by the read';
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_wide PREWHERE n % 3 = 1 SETTINGS max_block_size = 2048, log_comment = 'cc_slices_wide_prewhere';
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_wide PREWHERE n % 3 = 1 SETTINGS max_block_size = 2048, use_columns_cache = 0;
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_compact PREWHERE n % 3 = 1 SETTINGS max_block_size = 2048, log_comment = 'cc_slices_compact_prewhere';

SELECT 'rows filtered after the read';
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_wide WHERE n % 3 = 1 AND length(s) > 2 SETTINGS max_block_size = 2048, optimize_move_to_prewhere = 0;
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_wide WHERE n % 3 = 1 AND length(s) > 2 SETTINGS max_block_size = 2048, optimize_move_to_prewhere = 0, use_columns_cache = 0;

SELECT 'sorting';
SELECT k, s, ns, a, ans, m, lcn, v FROM t_cc_slices_wide ORDER BY s DESC, k DESC LIMIT 3 SETTINGS max_block_size = 1024;
SELECT k, s, ns, a, ans, m, lcn, v FROM t_cc_slices_wide ORDER BY s DESC, k DESC LIMIT 3 SETTINGS max_block_size = 1024, use_columns_cache = 0;

SELECT 'aggregation';
SELECT lc, count(), sum(n), max(s), uniqExact(ns), sum(length(a)), sum(t.x), min(lcn) FROM t_cc_slices_compact GROUP BY lc ORDER BY lc LIMIT 3 SETTINGS max_block_size = 1024;
SELECT lc, count(), sum(n), max(s), uniqExact(ns), sum(length(a)), sum(t.x), min(lcn) FROM t_cc_slices_wide GROUP BY lc ORDER BY lc LIMIT 3 SETTINGS max_block_size = 1024, use_columns_cache = 0;

-- The blocks of the read are squashed for the insertion: the rows of the next blocks are appended to the columns of the first one.
SELECT 'appending to the columns of a block';
INSERT INTO t_cc_slices_copy SELECT * FROM t_cc_slices_wide SETTINGS max_block_size = 1024, log_comment = 'cc_slices_wide_insert';
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_copy SETTINGS use_columns_cache = 0;
TRUNCATE TABLE t_cc_slices_copy;
INSERT INTO t_cc_slices_copy SELECT * FROM t_cc_slices_compact WHERE k % 2 = 1 SETTINGS max_block_size = 1024;
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_copy SETTINGS use_columns_cache = 0;
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_wide WHERE k % 2 = 1 SETTINGS use_columns_cache = 0;

-- What keeps the blocks of a read counts their memory: here it is the right side of a join, against `max_bytes_in_join`.
-- A column that refers to the memory of a cached column counts the rows that it refers to, so the limit is reached
-- with the cache as it is without it. The rest of the join (the hash table, the references to rows) takes less than 1 MB.
SELECT 'the memory of the rows is counted';
SELECT count(), sum(cityHash64(*)) FROM t_cc_slices_fixed;
SELECT count(), sum(cityHash64(*)) FROM t_cc_slices_fixed SETTINGS use_columns_cache = 0;
SELECT count(), sum(cityHash64(r.k, r.f1, r.f2)) FROM (SELECT n FROM t_cc_slices_fixed WHERE k < 100) AS l INNER JOIN t_cc_slices_fixed AS r ON l.n = r.n
SETTINGS max_block_size = 4096, join_algorithm = 'hash', query_plan_join_swap_table = 0, max_bytes_before_external_join = 0, log_comment = 'cc_slices_join';
SELECT count(), sum(cityHash64(r.k, r.f1, r.f2)) FROM (SELECT n FROM t_cc_slices_fixed WHERE k < 100) AS l INNER JOIN t_cc_slices_fixed AS r ON l.n = r.n
SETTINGS max_block_size = 4096, join_algorithm = 'hash', query_plan_join_swap_table = 0, max_bytes_before_external_join = 0, use_columns_cache = 0;
SELECT count(), sum(cityHash64(r.k, r.f1, r.f2)) FROM (SELECT n FROM t_cc_slices_fixed WHERE k < 100) AS l INNER JOIN t_cc_slices_fixed AS r ON l.n = r.n
SETTINGS max_block_size = 4096, join_algorithm = 'hash', query_plan_join_swap_table = 0, max_bytes_before_external_join = 0, max_bytes_in_join = 2000000, join_overflow_mode = 'throw'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT count(), sum(cityHash64(r.k, r.f1, r.f2)) FROM (SELECT n FROM t_cc_slices_fixed WHERE k < 100) AS l INNER JOIN t_cc_slices_fixed AS r ON l.n = r.n
SETTINGS max_block_size = 4096, join_algorithm = 'hash', query_plan_join_swap_table = 0, max_bytes_before_external_join = 0, max_bytes_in_join = 2000000, join_overflow_mode = 'throw', use_columns_cache = 0; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT 'the cached columns are intact';
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_wide SETTINGS log_comment = 'cc_slices_wide_again';
SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM t_cc_slices_compact SETTINGS log_comment = 'cc_slices_compact_again';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['ColumnsCacheHits'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'cc\_slices\_%'
ORDER BY log_comment;

DROP TABLE t_cc_slices_wide;
DROP TABLE t_cc_slices_compact;
DROP TABLE t_cc_slices_copy;
DROP TABLE t_cc_slices_fixed;
