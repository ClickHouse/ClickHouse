-- Squashing the replicated chunks of a join copies only the rows they reference.

SET log_queries = 1, log_processors_profiles = 1;
SET max_threads = 1, max_block_size = 65536, max_joined_block_size_rows = 0, max_joined_block_size_bytes = 0,
    joined_block_split_single_row = 0, min_joined_block_size_rows = 65536, min_joined_block_size_bytes = 0,
    join_algorithm = 'hash', max_bytes_before_external_join = 0, query_plan_join_swap_table = false,
    query_plan_optimize_join_order_limit = 1, query_plan_optimize_join_order_randomize = 0,
    enable_join_runtime_filters = 0, enable_lazy_columns_replication = 1;

-- A Memory table keeps its blocks, so the columns the first join returns over them are shared with the table.
DROP TABLE IF EXISTS squash_l;
CREATE TABLE squash_l (a UInt64, s1 String, s2 String, s3 String) ENGINE = Memory;
INSERT INTO squash_l SELECT number, repeat('x', 50) || toString(number), repeat('y', 50) || toString(number),
    repeat('z', 50) || toString(number) FROM numbers(262144)
SETTINGS max_insert_block_size = 65536, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0, max_insert_threads = 1;

-- The first join keeps 1 left row in 64 and repeats it 8 times: each 65536-row left block gives one 8192-row chunk whose
-- columns reference the whole block. The input squash of the second join concatenates the 4 chunks.

-- Lazy columns replication alone.
SELECT count(), sum(length(l.s1) + length(l.s2) + length(l.s3)), sum(cityHash64(l.s1, l.s2, l.s3))
FROM squash_l AS l
ALL INNER JOIN (SELECT intDiv(number, 8) * 64 AS a FROM numbers(40000)) AS r ON l.a = r.a
ALL INNER JOIN (SELECT number AS a FROM numbers(262144)) AS t ON l.a = t.a
SETTINGS query_plan_min_columns_for_join_lazy_indexing = 0, log_comment = 'squash_replication';

-- Lazy indexing alone.
SELECT count(), sum(length(l.s1) + length(l.s2) + length(l.s3)), sum(cityHash64(l.s1, l.s2, l.s3))
FROM squash_l AS l
ALL INNER JOIN (SELECT intDiv(number, 8) * 64 AS a FROM numbers(40000)) AS r ON l.a = r.a
ALL INNER JOIN (SELECT number AS a FROM numbers(262144)) AS t ON l.a = t.a
SETTINGS query_plan_min_columns_for_join_lazy_indexing = 1, enable_lazy_columns_replication = 0, log_comment = 'squash_indexing';

-- Neither: the first join copies the rows.
SELECT count(), sum(length(l.s1) + length(l.s2) + length(l.s3)), sum(cityHash64(l.s1, l.s2, l.s3))
FROM squash_l AS l
ALL INNER JOIN (SELECT intDiv(number, 8) * 64 AS a FROM numbers(40000)) AS r ON l.a = r.a
ALL INNER JOIN (SELECT number AS a FROM numbers(262144)) AS t ON l.a = t.a
SETTINGS query_plan_min_columns_for_join_lazy_indexing = 0, enable_lazy_columns_replication = 0, log_comment = 'squash_copy';

SYSTEM FLUSH LOGS query_log, processors_profile_log;

-- The only squash that consumes the 32768 rows of the first join (the other inputs have 262144 and 40000 rows).
-- Its input shows that the first join returned columns over whole blocks, its output that the squash kept only the rows they reference.
SELECT countIf(label = 'replication'), countIf(label = 'indexing'), countIf(label = 'copy'),
    sumIf(input_bytes, label = 'replication') >= 4 * sumIf(input_bytes, label = 'copy'),
    sumIf(input_bytes, label = 'indexing') >= 4 * sumIf(input_bytes, label = 'copy'),
    sumIf(output_bytes, label = 'replication') <= 1.5 * sumIf(output_bytes, label = 'copy'),
    sumIf(output_bytes, label = 'indexing') <= 1.5 * sumIf(output_bytes, label = 'copy')
FROM
(
    WITH
        (SELECT argMax(query_id, event_time_microseconds) FROM system.query_log WHERE current_database = currentDatabase()
            AND log_comment = 'squash_replication' AND type = 'QueryFinish' AND event_date >= yesterday()) AS replication_id,
        (SELECT argMax(query_id, event_time_microseconds) FROM system.query_log WHERE current_database = currentDatabase()
            AND log_comment = 'squash_indexing' AND type = 'QueryFinish' AND event_date >= yesterday()) AS indexing_id,
        (SELECT argMax(query_id, event_time_microseconds) FROM system.query_log WHERE current_database = currentDatabase()
            AND log_comment = 'squash_copy' AND type = 'QueryFinish' AND event_date >= yesterday()) AS copy_id
    SELECT multiIf(query_id = replication_id, 'replication', query_id = indexing_id, 'indexing', 'copy') AS label, input_bytes, output_bytes
    FROM system.processors_profile_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id IN (replication_id, indexing_id, copy_id)
        AND name = 'SimpleSquashingTransform' AND input_rows = 32768
);

DROP TABLE IF EXISTS squash_dst;
CREATE TABLE squash_dst (s1 String, s2 String, s3 String) ENGINE = MergeTree ORDER BY tuple();

-- No join squash (min_joined_block_size_rows = 0): strict insert block limits take 5000-row ranges of the 8192-row chunks.
INSERT INTO squash_dst SELECT l.s1, l.s2, l.s3
FROM squash_l AS l
ALL INNER JOIN (SELECT intDiv(number, 8) * 64 AS a FROM numbers(40000)) AS r ON l.a = r.a
ALL INNER JOIN (SELECT number AS a FROM numbers(262144)) AS t ON l.a = t.a
SETTINGS query_plan_min_columns_for_join_lazy_indexing = 1, min_joined_block_size_rows = 0, use_strict_insert_block_limits = 1,
    min_insert_block_size_rows = 5000, min_insert_block_size_bytes = 0, max_insert_block_size = 5000,
    max_insert_block_size_bytes = 0, max_insert_threads = 1;

SELECT count(), sum(length(s1) + length(s2) + length(s3)), sum(cityHash64(s1, s2, s3)) FROM squash_dst;

DROP TABLE squash_dst;

-- One chunk repeats a 64 KiB row 2048 times, the other has 2048 distinct rows: the squash keeps both replicated.
SELECT count(), sum(length(l.s)), sum(cityHash64(l.s))
FROM (SELECT number AS a, repeat('x', if(number = 0, 65536, 0)) || toString(number) AS s FROM numbers(8192)) AS l
ALL INNER JOIN (SELECT if(number < 2048, 0, number + 2048) AS a FROM numbers(4096)) AS r ON l.a = r.a
ALL INNER JOIN (SELECT number AS a FROM numbers(8192)) AS t ON l.a = t.a
SETTINGS max_block_size = 4096, min_joined_block_size_rows = 4096, query_plan_min_columns_for_join_lazy_indexing = 1,
    max_memory_usage = 100000000;

-- The same with the repeated row in the second chunk.
SELECT count(), sum(length(l.s)), sum(cityHash64(l.s))
FROM (SELECT number AS a, repeat('x', if(number = 4096, 65536, 0)) || toString(number) AS s FROM numbers(8192)) AS l
ALL INNER JOIN (SELECT if(number < 2048, number, 4096) AS a FROM numbers(4096)) AS r ON l.a = r.a
ALL INNER JOIN (SELECT number AS a FROM numbers(8192)) AS t ON l.a = t.a
SETTINGS max_block_size = 4096, min_joined_block_size_rows = 4096, query_plan_min_columns_for_join_lazy_indexing = 1,
    max_memory_usage = 100000000;

-- Arrays of nullable elements in 4-row blocks: the ARRAY JOIN repeats each row 16 times, the first join keeps one row of each
-- block, so the squash copies one nested row of each chunk. The second query copies the rows in the first join.
DROP TABLE IF EXISTS squash_arrays;
CREATE TABLE squash_arrays (a UInt64, s Array(Nullable(UInt8))) ENGINE = Memory;
INSERT INTO squash_arrays SELECT number, arrayMap(x -> if(x % 3 = 0, NULL, toUInt8(x + number)), range(number % 1000)) FROM numbers(512)
SETTINGS max_block_size = 4, max_insert_block_size = 4, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0, max_insert_threads = 1;

SELECT count(), sum(length(l.s)), sum(cityHash64(toString(l.s)))
FROM (SELECT a, s FROM squash_arrays ARRAY JOIN range(16) AS x) AS l
ALL INNER JOIN (SELECT number AS a FROM numbers(512) WHERE number % 4 = 2) AS r ON l.a = r.a
ALL INNER JOIN (SELECT number AS a FROM numbers(512)) AS t ON l.a = t.a
SETTINGS max_block_size = 8192, min_joined_block_size_rows = 64, query_plan_min_columns_for_join_lazy_indexing = 1;

SELECT count(), sum(length(l.s)), sum(cityHash64(toString(l.s)))
FROM (SELECT a, s FROM squash_arrays ARRAY JOIN range(16) AS x) AS l
ALL INNER JOIN (SELECT number AS a FROM numbers(512) WHERE number % 4 = 2) AS r ON l.a = r.a
ALL INNER JOIN (SELECT number AS a FROM numbers(512)) AS t ON l.a = t.a
SETTINGS max_block_size = 8192, min_joined_block_size_rows = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    enable_lazy_columns_replication = 0;

DROP TABLE squash_arrays;

DROP TABLE squash_l;
