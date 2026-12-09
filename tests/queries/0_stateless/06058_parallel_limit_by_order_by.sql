-- Parallel `LIMIT BY` under `ORDER BY` sorts every input stream, scatters the sorted rows into partitions by
-- the hash of the `LIMIT BY` keys, merges the sorted pieces of every partition, keeps the first rows of every
-- group in it, and merges the partitions in the order of the sorting. A small cache of the keys seen last
-- drops rows twice: before the sort of a stream, the rows that cannot be among the first rows of their group,
-- by the best values of the first sort column for each key, and in the scatter, every row of a key after its
-- first ones on the sorted stream, which the per-stream `LIMIT BY` hint drops instead when the order starts
-- with the keys. The queries return the keys and the sort values, which do not depend on the choice among
-- equal values, and they equal those of the serial `LIMIT BY`, which the reference holds.

SET allow_parallel_limit_by = 1, max_threads = 4, max_block_size = 1024;
-- The free-memory limit would lower the stream count on a loaded server, and one stream is not scattered.
SET max_threads_min_free_memory_per_thread = 0;
-- The small table is read in several streams.
SET merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1;

CREATE TABLE limit_by_order
(
    id UInt64, k UInt64, k2 UInt64, s String,
    i8 Int8, u8 UInt8, i16 Int16, u16 UInt16, d32 Decimal32(2), u32 UInt32, dt64 DateTime64(3, 'UTC'), t64 Time64(3), u64 UInt64,
    sparse_k UInt64, sparse_o UInt64
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1024, min_bytes_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 0.5;

INSERT INTO limit_by_order SELECT
    number, number % 100, number % 7, toString(number % 100),
    toInt8(toInt64(h % 256) - 128), toUInt8(h % 256), toInt16(toInt64(h % 65536) - 32768), toUInt16(h % 65536),
    toDecimal32((toInt64(h % 2000001) - 1000000) / 100, 2), toUInt32(h % 4294967296),
    toDateTime64(toInt64(h % 2000000000) - 1000000000, 3, 'UTC'), toTime64((toInt64(h % 200000001) - 100000000) / 1000, 3), h,
    if(number % 16 = 0, number % 100 + 1, 0), if(number % 16 = 0, h, 0)
FROM (SELECT number, cityHash64(number) AS h FROM numbers(20000));

-- The cache maps the values of every integer size to unsigned numbers in the sort order, for signed and
-- unsigned types, ascending and descending. A window of one row keeps the best value in place, a longer
-- window keeps a heap.
SELECT 'Int8', count(), sum(cityHash64(k, i8)) FROM (SELECT k, i8 FROM limit_by_order ORDER BY i8 LIMIT 1 BY k);
SELECT 'UInt8 DESC', count(), sum(cityHash64(k, u8)) FROM (SELECT k, u8 FROM limit_by_order ORDER BY u8 DESC LIMIT 1 BY k);
SELECT 'Int16 DESC', count(), sum(cityHash64(k, i16)) FROM (SELECT k, i16 FROM limit_by_order ORDER BY i16 DESC LIMIT 3 OFFSET 1 BY k);
SELECT 'UInt16', count(), sum(cityHash64(k, u16)) FROM (SELECT k, u16 FROM limit_by_order ORDER BY u16 LIMIT 3 OFFSET 1 BY k);
SELECT 'Decimal32', count(), sum(cityHash64(k, d32)) FROM (SELECT k, d32 FROM limit_by_order ORDER BY d32 LIMIT 2 BY k);
SELECT 'UInt32', count(), sum(cityHash64(k, u32)) FROM (SELECT k, u32 FROM limit_by_order ORDER BY u32 LIMIT 2 BY k);
SELECT 'DateTime64 DESC', count(), sum(cityHash64(k, dt64)) FROM (SELECT k, dt64 FROM limit_by_order ORDER BY dt64 DESC LIMIT 2 BY k);
SELECT 'Time64', count(), sum(cityHash64(k, t64)) FROM (SELECT k, t64 FROM limit_by_order ORDER BY t64 LIMIT 2 BY k);
SELECT 'UInt64', count(), sum(cityHash64(k, u64)) FROM (SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 2 BY k);

-- A row that ties with the worst kept value passes when more sort columns follow, which can put it first.
SELECT 'ties', count(), sum(cityHash64(k, i8, id)) FROM (SELECT k, i8, id FROM limit_by_order ORDER BY i8, id LIMIT 2 BY k);

-- The key layouts of the cache: a string, and two numbers that take 16 bytes.
SELECT 'String key', count(), sum(cityHash64(s, u64)) FROM (SELECT s, u64 FROM limit_by_order ORDER BY u64 LIMIT 2 BY s);
SELECT 'two keys', count(), sum(cityHash64(k, k2, u64)) FROM (SELECT k, k2, u64 FROM limit_by_order ORDER BY u64 LIMIT 1 BY k, k2);

-- Sparse and constant columns are expanded before the lookups.
SELECT 'sparse', count(), sum(cityHash64(sparse_k, sparse_o, id)) FROM (SELECT sparse_k, sparse_o, id FROM limit_by_order ORDER BY sparse_o DESC, id LIMIT 1 BY sparse_k);
SELECT 'constant', count(), sum(cityHash64(k, o)) FROM (SELECT number % 100 AS k, cityHash64(number) AS o, 1 AS c FROM numbers_mt(20000) ORDER BY c, o, k LIMIT 1 BY k);

-- A constant key tells no groups apart, so the sorting is not partitioned by it, and the cache and the scatter leave
-- it out, as the serial `LIMIT BY` does. The constant also stays out of the sorting, whose merge of the partitions
-- would copy its value into every kept row: 10000 rows would take 1 GB.
SELECT 'large constant key', count() FROM (SELECT repeat('x', 100000) AS s, intDiv(number, 10) AS k, number AS n FROM numbers_mt(100000) ORDER BY n DESC LIMIT 1 BY s, k)
SETTINGS max_memory_usage = '100M';

-- The merge of the sorted partitions returns the rows in the order of the sorting.
SELECT k, u64 FROM limit_by_order WHERE k < 5 ORDER BY u64 DESC LIMIT 1 BY k;

-- The sorting is also partitioned when the order starts with the keys, and when a key is computed from the
-- sorted columns, which happens before the sorting then.
SELECT 'keys lead', count(), sum(cityHash64(k, u64)) FROM (SELECT k, u64 FROM limit_by_order ORDER BY k, u64 DESC LIMIT 2 BY k);
SELECT 'computed key', count(), sum(cityHash64(intDiv(k, 2), u64)) FROM (SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 1 BY intDiv(k, 2));
-- The sorting reads a column that only the key is computed from after the sorting.
SELECT 'computed key, sorted column', count(), sum(cityHash64(d)) FROM (SELECT intDiv(k, 2) AS d FROM limit_by_order ORDER BY k DESC LIMIT 1 BY d);

-- The queries below check the plans and the counters of the cache, so they read locally. Parallel replicas
-- change the plans: the replicas do not read in order, the initiator limits the stream of every replica
-- before it merges them, and a distributed plan (`parallel_replicas_plan_based`) is not partitioned.
SET enable_parallel_replicas = 0;

-- A table read in the whole sort order brings the rows of a group in that order, so the streams need no sort
-- before the scatter, which counts the first rows of every key. Here every row ties on the first sort column,
-- so a comparison of sort values could drop none of them.
CREATE TABLE limit_by_ties (a UInt64, b UInt64, k UInt64) ENGINE = MergeTree ORDER BY (a, b) SETTINGS index_granularity = 1024;
INSERT INTO limit_by_ties SELECT 0, number, number % 100 FROM numbers(20000);
SELECT 'read in order with ties', count(), sum(cityHash64(k, b)) FROM (SELECT k, b FROM limit_by_ties ORDER BY a, b LIMIT 2 OFFSET 1 BY k)
SETTINGS optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, log_comment = '06058_parallel_limit_by_order_by/ties';

-- When the order starts with the keys, the cache compares the rows of a key by the first sort column after
-- the keys, and drops the rows that come too late.
SELECT count() FROM (SELECT k, u64 FROM limit_by_order ORDER BY k, u64 DESC LIMIT 1 BY k) SETTINGS log_comment = '06058_parallel_limit_by_order_by/keys_lead';

-- The cache pauses on unique keys and resumes when its sample of keys repeats.
SELECT count() FROM (SELECT if(number < 200000, number, number % 1000) AS k, number % 7 AS o FROM numbers_mt(600000) ORDER BY o, k LIMIT 1 BY k)
SETTINGS max_block_size = 8192, log_comment = '06058_parallel_limit_by_order_by/resume';
SYSTEM FLUSH LOGS query_log;
SELECT 'the cache pauses and resumes', ProfileEvents['RecentKeysFilterPaused'] > 0, ProfileEvents['RecentKeysFilterDroppedRows'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06058_parallel_limit_by_order_by/resume' AND event_date >= yesterday();
SELECT 'the cache drops rows when the keys lead the order', ProfileEvents['RecentKeysFilterDroppedRows'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06058_parallel_limit_by_order_by/keys_lead' AND event_date >= yesterday();
SELECT 'the cache counts the rows of a read in the sort order', ProfileEvents['RecentKeysFilterDroppedRows'] > 10000
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06058_parallel_limit_by_order_by/ties' AND event_date >= yesterday();

-- The sorting is partitioned when the `LIMIT BY` keys are columns of the sorted rows, possibly renamed, or
-- expressions of them, also when they lead the order, and when the table is read in the order of the sorting.
SELECT 'partitioned', count() FROM (EXPLAIN SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 1 BY k)
WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';
SELECT 'renamed key', count() FROM (EXPLAIN SELECT k AS key, u64 FROM limit_by_order ORDER BY u64 LIMIT 1 BY key)
WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';
-- `EXPLAIN` shows the columns and the first rows of every group that the `LIMIT BY` reads, and where the cache
-- drops rows: before the sort of every stream, and in the scatter.
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 2 OFFSET 1 BY k)
WHERE explain LIKE '%Partitioned for LIMIT BY%' OR explain LIKE '%Recent keys filter%' SETTINGS explain_query_plan_default = 'legacy';
SELECT 'JSON', explain LIKE '%"Partitioned for LIMIT BY Length": 3,%"Recent keys filter before sort": true,%"Recent keys filter in scatter": true,%'
FROM (EXPLAIN json = 1, actions = 1 SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 2 OFFSET 1 BY k);
-- The cache drops no rows in the scatter when the per-stream `LIMIT BY` hint keeps the first rows of every
-- group, and none before the sort of streams that come in the whole sort order, or for a window whose heaps do
-- not fit its memory.
SELECT 'filters, keys lead', groupArray(trim(explain)) FROM (EXPLAIN actions = 1 SELECT k, u64 FROM limit_by_order ORDER BY k, u64 LIMIT 1 BY k
SETTINGS query_plan_push_limit_by_into_sort = 1) WHERE explain LIKE '%Recent keys filter%' SETTINGS explain_query_plan_default = 'legacy';
SELECT 'filters, read in order', groupArray(trim(explain)) FROM (EXPLAIN actions = 1 SELECT k, u64 FROM limit_by_order ORDER BY id LIMIT 1 BY k
SETTINGS optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1) WHERE explain LIKE '%Recent keys filter%'
SETTINGS explain_query_plan_default = 'legacy';
SELECT 'filters, long window', groupArray(trim(explain)) FROM (EXPLAIN actions = 1 SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 1100 BY k)
WHERE explain LIKE '%Recent keys filter%' SETTINGS explain_query_plan_default = 'legacy';
SELECT 'keys lead the order', count() FROM (EXPLAIN SELECT k, u64 FROM limit_by_order ORDER BY k, u64 LIMIT 1 BY k)
WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';
-- When the order starts with the keys, the per-stream `LIMIT BY` hint keeps the first rows of every group on
-- every sorted stream before the scatter, so the scatter needs no cache, and every partition limits its
-- groups again. Without the hint, the scatter counts the rows of every key instead.
SELECT 'limit before the scatter', count() FROM (EXPLAIN PIPELINE SELECT k, u64 FROM limit_by_order ORDER BY k, u64 LIMIT 1 BY k
SETTINGS query_plan_push_limit_by_into_sort = 1) WHERE explain LIKE '%LimitBySortedStreamTransform%';
SELECT 'without the hint', count() FROM (EXPLAIN PIPELINE SELECT k, u64 FROM limit_by_order ORDER BY k, u64 LIMIT 1 BY k
SETTINGS query_plan_push_limit_by_into_sort = 0) WHERE explain LIKE '%LimitBySortedStreamTransform%';
SELECT 'computed key', count() FROM (EXPLAIN SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 1 BY k + 1)
WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';
SELECT 'read in order', count() FROM (EXPLAIN SELECT k, u64 FROM limit_by_order ORDER BY id LIMIT 1 BY k
SETTINGS optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1) WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';
-- A table read in a prefix of the sort order is partitioned too, and every stream only sorts its rows that tie
-- on the prefix before the scatter. Every prefix value has two rows of every key, so the rest of the order
-- decides which of them come first.
CREATE TABLE limit_by_prefix (p UInt64, k UInt64, v UInt64) ENGINE = MergeTree ORDER BY p SETTINGS index_granularity = 1024;
INSERT INTO limit_by_prefix SELECT intDiv(number, 100), number % 50, cityHash64(number) FROM numbers(20000);
SELECT 'read in a prefix order', count(), sum(cityHash64(k, p, v)) FROM (SELECT k, p, v FROM limit_by_prefix ORDER BY p, v LIMIT 2 OFFSET 1 BY k)
SETTINGS optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1;
SELECT 'finished per stream', countIf(explain LIKE '%FinishSortingTransform%') > 0, countIf(explain LIKE '%ScatterByPartitionTransform%') > 0
FROM (EXPLAIN PIPELINE SELECT k, p, v FROM limit_by_prefix ORDER BY p, v LIMIT 1 BY k
SETTINGS optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1);
-- A table read in an order that starts with the keys is not partitioned: every stream keeps the first rows of
-- its groups exactly, and the merge of the streams holds only a block of each.
SELECT 'read in order, keys lead', count() FROM (EXPLAIN SELECT id, u64 FROM limit_by_order ORDER BY id LIMIT 1 BY id
SETTINGS optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)
WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';
-- With one thread, the partitions would run one after another.
SELECT 'one thread', count() FROM (EXPLAIN SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 1 BY k SETTINGS max_threads = 1)
WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';
-- An input of one stream is spread over all threads before the sort.
SELECT 'one stream', count(), sum(cityHash64(k, o)) FROM (SELECT number % 100 AS k, cityHash64(number) AS o FROM numbers(20000) ORDER BY o LIMIT 2 BY k);
SELECT 'one stream scattered', count() FROM (EXPLAIN PIPELINE SELECT number % 100 AS k, cityHash64(number) AS o FROM numbers(20000) ORDER BY o LIMIT 2 BY k)
WHERE explain LIKE '%ScatterByPartitionTransform%';
-- `max_rows_to_sort` and `max_bytes_to_sort` count the rows of every input stream before the scatter, as
-- without the partitions. The sorting is still partitioned, the same query exceeds the limit with and without
-- the partitions, and `sort_overflow_mode = 'break'` stops reading instead of failing.
SELECT 'size limits', count() FROM (EXPLAIN SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 1 BY k SETTINGS max_rows_to_sort = 100)
WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';
SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 1 BY k SETTINGS max_rows_to_sort = 100; -- { serverError TOO_MANY_ROWS_OR_BYTES }
SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 1 BY k SETTINGS max_rows_to_sort = 100, allow_parallel_limit_by = 0; -- { serverError TOO_MANY_ROWS_OR_BYTES }
SELECT 'break', count() FROM (SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 1 BY k SETTINGS max_rows_to_sort = 100, sort_overflow_mode = 'break');
-- A table read in the sort order is only merged without the partitions, which checks no size limits, so it
-- checks none with them either.
SELECT 'size limits, read in order', count() FROM (SELECT k, u64 FROM limit_by_order ORDER BY id LIMIT 1 BY k)
SETTINGS max_rows_to_sort = 100, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1;
-- An outer `LIMIT` reads only the first rows of the merge.
SELECT 'outer LIMIT', count() FROM (EXPLAIN SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 1 BY k LIMIT 10)
WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';
-- A stateful function would see fewer rows after the `LIMIT BY`.
SELECT 'stateful function', count() FROM (EXPLAIN SELECT k, u64, rowNumberInAllBlocks() FROM limit_by_order ORDER BY u64 LIMIT 1 BY k)
WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';
-- A constant key forms one group, and an empty window returns no rows.
SELECT 'constant key', count() FROM (EXPLAIN SELECT 1 AS c, u64 FROM limit_by_order ORDER BY u64 LIMIT 1 BY c)
WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';
SELECT 'empty window', count() FROM (EXPLAIN SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 0 BY k)
WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';
-- The sorting is partitioned for a window that the cache cannot hold in its memory: the scatter of the sorted
-- streams counts the first rows of every key anyway.
SELECT 'long window', count() FROM (EXPLAIN SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 1100 BY k)
WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';
SELECT 'not partitioned', count() FROM (EXPLAIN SELECT k, u64 FROM limit_by_order ORDER BY u64 LIMIT 1 BY k SETTINGS allow_parallel_limit_by = 0)
WHERE explain LIKE '%Merge sorted partitions of LIMIT BY%';

DROP TABLE limit_by_order;
DROP TABLE limit_by_ties;
DROP TABLE limit_by_prefix;
