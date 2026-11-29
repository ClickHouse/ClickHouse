-- Tags: no-parallel-replicas
-- Tag no-parallel-replicas: the last case checks a query plan, which parallel replicas change
-- Compact parts know the compressed size of each column from their marks, so PREWHERE orders their conditions by bytes.
-- https://github.com/ClickHouse/ClickHouse/issues/93976

SET mutations_sync = 2;

DROP TABLE IF EXISTS t_compact_sizes;
DROP TABLE IF EXISTS t_compact_sizes_before;
DROP TABLE IF EXISTS t_compact_sizes_shared;
DROP TABLE IF EXISTS t_compact_sizes_prewhere;
DROP TABLE IF EXISTS t_compact_sizes_subcolumn;
DROP TABLE IF EXISTS t_compact_sizes_heavy_path;

CREATE TABLE t_compact_sizes (id UInt64, n Int64, s String, j JSON, d DateTime)
ENGINE = MergeTree ORDER BY id
TTL d + INTERVAL 10 YEAR
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, compress_per_column_in_compact_parts = 1,
    min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, index_granularity = 8192, index_granularity_bytes = '10M',
    materialize_ttl_recalculate_only = 1, max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO t_compact_sizes SELECT number, number % 1000, repeat('s', number % 50),
    concat('{"k":"', toString(number % 100), '","p":"', repeat('p', number % 30), '"}'), now()
FROM numbers(50000);

SELECT 'Written: every column has a compressed size, the sizes add up to the data file';
SELECT column, countIf(column_data_compressed_bytes > 0) = count(), sum(column_data_uncompressed_bytes), sum(column_marks_bytes)
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_compact_sizes' AND active GROUP BY column ORDER BY column;
SELECT (SELECT sum(column_data_compressed_bytes) FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_compact_sizes' AND active)
    = (SELECT sum(data_compressed_bytes) FROM system.parts WHERE database = currentDatabase() AND table = 't_compact_sizes' AND active);

CREATE TABLE t_compact_sizes_before ENGINE = Memory AS
SELECT partition_id, min_block_number, max_block_number, column, column_data_compressed_bytes AS bytes
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_compact_sizes' AND active;

SELECT 'Loaded: the same sizes';
DETACH TABLE t_compact_sizes;
ATTACH TABLE t_compact_sizes;
SELECT count() > 0, countIf(before.bytes = after.bytes AND after.bytes > 0) = count()
FROM t_compact_sizes_before AS before
INNER JOIN (SELECT partition_id, min_block_number, max_block_number, column, column_data_compressed_bytes AS bytes
    FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_compact_sizes' AND active) AS after
USING (partition_id, min_block_number, max_block_number, column);

SELECT 'Recalculated TTL: the part with the same data files has the same sizes';
ALTER TABLE t_compact_sizes MATERIALIZE TTL;
SELECT count() > 0, countIf(before.bytes = after.bytes AND after.bytes > 0) = count()
FROM t_compact_sizes_before AS before
INNER JOIN (SELECT partition_id, min_block_number, max_block_number, column, column_data_compressed_bytes AS bytes
    FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_compact_sizes' AND active AND name LIKE '%\_%\_%\_%\_%') AS after
USING (partition_id, min_block_number, max_block_number, column);

SELECT 'Merged: the sizes add up to the data file and to the sizes of the table';
INSERT INTO t_compact_sizes SELECT number, number % 1000, repeat('s', number % 50), '{"k":"x"}', now() FROM numbers(50000, 10000);
OPTIMIZE TABLE t_compact_sizes FINAL;
SELECT (SELECT sum(column_data_compressed_bytes) FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_compact_sizes' AND active)
    = (SELECT sum(data_compressed_bytes) FROM system.parts WHERE database = currentDatabase() AND table = 't_compact_sizes' AND active);
SELECT count(), countIf(parts.bytes = columns.data_compressed_bytes AND parts.bytes > 0) = count()
FROM (SELECT column AS name, sum(column_data_compressed_bytes) AS bytes FROM system.parts_columns
    WHERE database = currentDatabase() AND table = 't_compact_sizes' AND active GROUP BY column) AS parts
INNER JOIN (SELECT name, data_compressed_bytes FROM system.columns WHERE database = currentDatabase() AND table = 't_compact_sizes') AS columns
USING (name);

SELECT 'Columns sharing compressed blocks: no sizes';
CREATE TABLE t_compact_sizes_shared (a String, b String)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, compress_per_column_in_compact_parts = 0, enable_adaptive_codec_selection = 0,
    min_compress_block_size = 65536, max_compress_block_size = 65536, index_granularity = 8192, index_granularity_bytes = '10M';
INSERT INTO t_compact_sizes_shared SELECT randomPrintableASCII(200), randomPrintableASCII(200) FROM numbers(20000);
SELECT column, sum(column_data_compressed_bytes)
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_compact_sizes_shared' AND active GROUP BY column ORDER BY column;

SELECT 'The cheap condition runs first';
CREATE TABLE t_compact_sizes_prewhere (id UInt64, activity_id Int64, event JSON)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, compress_per_column_in_compact_parts = 1,
    index_granularity = 8192, index_granularity_bytes = '10M', auto_statistics_types = 'basic, uniq';
INSERT INTO t_compact_sizes_prewhere SELECT number, 1 + 2 * (number % 10),
    concat('{"metadata":{"event_code":"c', toString(number % 50), '"},"payload":"', repeat('x', 100 + number % 100), '"}')
FROM numbers(100000) SETTINGS materialize_statistics_on_insert = 1;

SET explain_query_plan_default = 'legacy', optimize_move_to_prewhere = 1, move_all_conditions_to_prewhere = 1,
    allow_reorder_prewhere_conditions = 1, use_statistics = 1, min_marks_per_part_to_load_statistics = 0;
SELECT 0 < position(prewhere_line, 'activity_id') AND position(prewhere_line, 'activity_id') < position(prewhere_line, 'event_code') FROM (
    SELECT extractAll(explain, 'Prewhere filter column: ([^\n]+)')[1] AS prewhere_line FROM (
        EXPLAIN actions = 1 SELECT count() FROM t_compact_sizes_prewhere
        WHERE event.metadata.event_code = 'no-such-code' AND activity_id = 12
    ) WHERE explain LIKE '%Prewhere filter column%'
);
SELECT count() FROM t_compact_sizes_prewhere WHERE event.metadata.event_code = 'c1' AND activity_id = 3;

SELECT 'A subcolumn costs its column when statistics are not loaded';
CREATE TABLE t_compact_sizes_subcolumn (id UInt64, activity_id Int64, event JSON(code String))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, compress_per_column_in_compact_parts = 1,
    index_granularity = 8192, index_granularity_bytes = '10M', auto_statistics_types = '';
INSERT INTO t_compact_sizes_subcolumn SELECT number, 1 + 2 * (number % 10),
    concat('{"code":"', toString(cityHash64(number)), '","payload":"', repeat('x', 100 + number % 100), '"}')
FROM numbers(20000);
SELECT 0 < position(prewhere_line, 'activity_id') AND position(prewhere_line, 'activity_id') < position(prewhere_line, 'event.code') FROM (
    SELECT extractAll(explain, 'Prewhere filter column: ([^\n]+)')[1] AS prewhere_line FROM (
        EXPLAIN actions = 1 SELECT count() FROM t_compact_sizes_subcolumn
        WHERE activity_id = 12 AND event.code = 'no-such-code'
        SETTINGS use_statistics = 0, allow_calculating_subcolumns_sizes_for_merge_tree_reading = 1
    ) WHERE explain LIKE '%Prewhere filter column%'
);
SELECT 0 < position(prewhere_line, 'activity_id') AND position(prewhere_line, 'activity_id') < position(prewhere_line, 'event.code') FROM (
    SELECT extractAll(explain, 'Prewhere filter column: ([^\n]+)')[1] AS prewhere_line FROM (
        EXPLAIN actions = 1 SELECT count() FROM t_compact_sizes_subcolumn
        WHERE event.code = 'no-such-code' AND activity_id = 12
        SETTINGS use_statistics = 0, allow_calculating_subcolumns_sizes_for_merge_tree_reading = 1
    ) WHERE explain LIKE '%Prewhere filter column%'
);
DROP TABLE t_compact_sizes_subcolumn;

SELECT 'A String path heavier than its type estimate runs after a cheaper measured column';
CREATE TABLE t_compact_sizes_heavy_path (id UInt64, s String, event JSON(big String))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, compress_per_column_in_compact_parts = 1,
    index_granularity = 8192, index_granularity_bytes = '10M', auto_statistics_types = 'basic, uniq';
INSERT INTO t_compact_sizes_heavy_path SELECT number, hex(randomString(100)), concat('{"big":"', hex(randomString(300)), '"}')
FROM numbers(20000) SETTINGS materialize_statistics_on_insert = 1;
SELECT 0 < position(prewhere_line, 'equals(__table1.s,') AND position(prewhere_line, 'equals(__table1.s,') < position(prewhere_line, 'event.big') FROM (
    SELECT extractAll(explain, 'Prewhere filter column: ([^\n]+)')[1] AS prewhere_line FROM (
        EXPLAIN actions = 1 SELECT count() FROM t_compact_sizes_heavy_path
        WHERE event.big = 'no-such-code' AND s = 'no-such-code'
        SETTINGS use_statistics = 1, min_marks_per_part_to_load_statistics = 0, allow_calculating_subcolumns_sizes_for_merge_tree_reading = 1
    ) WHERE explain LIKE '%Prewhere filter column%'
);
DROP TABLE t_compact_sizes_heavy_path;

DROP TABLE t_compact_sizes;
DROP TABLE t_compact_sizes_before;
DROP TABLE t_compact_sizes_shared;
DROP TABLE t_compact_sizes_prewhere;
