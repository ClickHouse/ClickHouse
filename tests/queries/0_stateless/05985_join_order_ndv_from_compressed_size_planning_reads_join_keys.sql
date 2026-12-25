-- The estimate of the number of distinct values from the compressed size of a column (`estimate_distinct_values_from_metadata`)
-- reads the headers of the data files of the column, to check that they are stored by general purpose codecs. It is
-- made only for the key columns of a join: the planning of a query reads nothing for the other columns of its
-- tables, and nothing at all without a join.
-- The local disk is set explicitly: on a remote disk no part tells the codec that its files were written with.

SET use_statistics = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;
SET estimate_distinct_values_from_metadata = 1;

DROP TABLE IF EXISTS t;

-- `k` and the columns `p1` to `p8` have 16 distinct values each and take a few bits per row, so each of them could get an estimate.
CREATE TABLE t
(
    id UInt32, k UInt32 CODEC(ZSTD(1)),
    p1 UInt32 CODEC(ZSTD(1)), p2 UInt32 CODEC(ZSTD(1)), p3 UInt32 CODEC(ZSTD(1)), p4 UInt32 CODEC(ZSTD(1)),
    p5 UInt32 CODEC(ZSTD(1)), p6 UInt32 CODEC(ZSTD(1)), p7 UInt32 CODEC(ZSTD(1)), p8 UInt32 CODEC(ZSTD(1))
)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;

SYSTEM STOP MERGES t;

-- Ten parts.
INSERT INTO t SELECT number, intHash32(number) % 16, intHash32(number + 1) % 16, intHash32(number + 2) % 16, intHash32(number + 3) % 16, intHash32(number + 4) % 16, intHash32(number + 5) % 16, intHash32(number + 6) % 16, intHash32(number + 7) % 16, intHash32(number + 8) % 16 FROM numbers(0, 20000);
INSERT INTO t SELECT number, intHash32(number) % 16, intHash32(number + 1) % 16, intHash32(number + 2) % 16, intHash32(number + 3) % 16, intHash32(number + 4) % 16, intHash32(number + 5) % 16, intHash32(number + 6) % 16, intHash32(number + 7) % 16, intHash32(number + 8) % 16 FROM numbers(20000, 20000);
INSERT INTO t SELECT number, intHash32(number) % 16, intHash32(number + 1) % 16, intHash32(number + 2) % 16, intHash32(number + 3) % 16, intHash32(number + 4) % 16, intHash32(number + 5) % 16, intHash32(number + 6) % 16, intHash32(number + 7) % 16, intHash32(number + 8) % 16 FROM numbers(40000, 20000);
INSERT INTO t SELECT number, intHash32(number) % 16, intHash32(number + 1) % 16, intHash32(number + 2) % 16, intHash32(number + 3) % 16, intHash32(number + 4) % 16, intHash32(number + 5) % 16, intHash32(number + 6) % 16, intHash32(number + 7) % 16, intHash32(number + 8) % 16 FROM numbers(60000, 20000);
INSERT INTO t SELECT number, intHash32(number) % 16, intHash32(number + 1) % 16, intHash32(number + 2) % 16, intHash32(number + 3) % 16, intHash32(number + 4) % 16, intHash32(number + 5) % 16, intHash32(number + 6) % 16, intHash32(number + 7) % 16, intHash32(number + 8) % 16 FROM numbers(80000, 20000);
INSERT INTO t SELECT number, intHash32(number) % 16, intHash32(number + 1) % 16, intHash32(number + 2) % 16, intHash32(number + 3) % 16, intHash32(number + 4) % 16, intHash32(number + 5) % 16, intHash32(number + 6) % 16, intHash32(number + 7) % 16, intHash32(number + 8) % 16 FROM numbers(100000, 20000);
INSERT INTO t SELECT number, intHash32(number) % 16, intHash32(number + 1) % 16, intHash32(number + 2) % 16, intHash32(number + 3) % 16, intHash32(number + 4) % 16, intHash32(number + 5) % 16, intHash32(number + 6) % 16, intHash32(number + 7) % 16, intHash32(number + 8) % 16 FROM numbers(120000, 20000);
INSERT INTO t SELECT number, intHash32(number) % 16, intHash32(number + 1) % 16, intHash32(number + 2) % 16, intHash32(number + 3) % 16, intHash32(number + 4) % 16, intHash32(number + 5) % 16, intHash32(number + 6) % 16, intHash32(number + 7) % 16, intHash32(number + 8) % 16 FROM numbers(140000, 20000);
INSERT INTO t SELECT number, intHash32(number) % 16, intHash32(number + 1) % 16, intHash32(number + 2) % 16, intHash32(number + 3) % 16, intHash32(number + 4) % 16, intHash32(number + 5) % 16, intHash32(number + 6) % 16, intHash32(number + 7) % 16, intHash32(number + 8) % 16 FROM numbers(160000, 20000);
INSERT INTO t SELECT number, intHash32(number) % 16, intHash32(number + 1) % 16, intHash32(number + 2) % 16, intHash32(number + 3) % 16, intHash32(number + 4) % 16, intHash32(number + 5) % 16, intHash32(number + 6) % 16, intHash32(number + 7) % 16, intHash32(number + 8) % 16 FROM numbers(180000, 20000);

-- The queries go from those that read nothing to the one that reads the files of `k`: a part keeps what it has read.
SELECT 'An aggregation without a join, in the Cascades optimizer.';
SELECT count() > 0 FROM (EXPLAIN SELECT sum(p1 + p2 + p3 + p4 + p5 + p6 + p7 + p8) FROM t)
SETTINGS enable_cascades_optimizer = 1, make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 4, log_comment = '05985_1_no_join';

SELECT 'A join on the sorting key, which gets no estimate.';
SELECT count() > 0 FROM (EXPLAIN SELECT sum(a.p1 + a.p2 + a.p3 + a.p4 + a.p5 + a.p6 + a.p7 + a.p8) FROM t AS a JOIN t AS b ON a.id = b.id)
SETTINGS log_comment = '05985_2_join_on_sorting_key';

SELECT 'A join on `k`.';
SELECT toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) BETWEEN 1 / 1024 AND 1 / 4
FROM (EXPLAIN SELECT sum(a.p1 + a.p2 + a.p3 + a.p4 + a.p5 + a.p6 + a.p7 + a.p8) FROM t AS a JOIN t AS b ON a.k = b.k)
SETTINGS log_comment = '05985_3_join_on_k';

SYSTEM FLUSH LOGS query_log;

-- The beginning of the first frame of a file, read to tell its codecs, is at most 281 bytes. `k` has a file in each
-- of the ten parts, and two files with the sparse serialization: at most 5620 bytes. The files of the eight other
-- columns would be eight times that.
SELECT log_comment, ProfileEvents['ReadBufferFromFileDescriptorReadBytes'] <= if(log_comment = '05985_3_join_on_k', 10 * 1024, 1024)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '05985_%' AND query LIKE '%EXPLAIN%'
ORDER BY log_comment;

DROP TABLE t;
