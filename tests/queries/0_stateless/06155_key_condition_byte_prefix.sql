SET use_query_condition_cache = 0, use_skip_indexes = 0, enable_parallel_replicas = 0, optimize_use_implicit_projections = 0;

DROP TABLE IF EXISTS byte_prefix;
CREATE TABLE byte_prefix (s String, v UInt64) ENGINE = MergeTree ORDER BY s
    SETTINGS index_granularity = 1024, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
INSERT INTO byte_prefix
SELECT concat(multiIf(number < 10000, 'aa', number < 20000, 't_', 'zz'), toString(number)), number
FROM numbers(30000);

-- Only the middle third matches. Check that the primary index prunes granules for either operand order.
SELECT sum(v), getQueryProfileEvent('SelectedRows') BETWEEN 1 AND 29999 FROM byte_prefix WHERE left(s, 2) = 't_';
SELECT sum(v), getQueryProfileEvent('SelectedRows') BETWEEN 1 AND 29999 FROM byte_prefix WHERE 't_' = substring(s, 1, 2);
SELECT sum(v), getQueryProfileEvent('SelectedRows') BETWEEN 1 AND 29999 FROM byte_prefix WHERE position(s, 't_') = 1;

-- Each prefix occupies one Parquet row group. Generate the rows directly from `numbers` instead of reading them from
-- the `MergeTree` table: its blocks follow the granule boundaries, so a row group could span two prefixes.
DROP TABLE IF EXISTS byte_prefix_parquet;
CREATE TABLE byte_prefix_parquet (s String, v UInt64) ENGINE = File(Parquet)
    SETTINGS input_format_parquet_filter_push_down = 1, output_format_parquet_row_group_size = 10000,
        output_format_parquet_row_group_size_bytes = 536870912;
INSERT INTO byte_prefix_parquet
SELECT concat(multiIf(number < 10000, 'aa', number < 20000, 't_', 'zz'), toString(number)), number
FROM numbers(30000) SETTINGS max_block_size = 10000, max_threads = 1;

SELECT sum(v), getQueryProfileEvent('ParquetPrunedRowGroups') FROM byte_prefix_parquet WHERE 't_' = left(s, 2);
SELECT sum(v), getQueryProfileEvent('ParquetPrunedRowGroups') FROM byte_prefix_parquet WHERE substring(s, 1, 2) = 't_';
SELECT sum(v), getQueryProfileEvent('ParquetPrunedRowGroups') FROM byte_prefix_parquet WHERE 1 = position(s, 't_');

DROP TABLE byte_prefix_parquet;
DROP TABLE byte_prefix;

-- Verify byte boundaries, embedded zeros, short strings, and NULL in a disjunction.
DROP TABLE IF EXISTS byte_prefix_edges;
CREATE TABLE byte_prefix_edges (s Nullable(String)) ENGINE = MergeTree ORDER BY s
    SETTINGS allow_nullable_key = 1, index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
INSERT INTO byte_prefix_edges VALUES (NULL), (''), ('t'), ('t_'), ('t_x'), ('t\0'), ('t\0a'), ('é'), ('éx'), ('at_'), ('T_'), ('tZ');
SELECT count() FROM byte_prefix_edges WHERE left(s, 2) = 't\0';
SELECT count() FROM byte_prefix_edges WHERE substring(s, 1, 2) = 'é';
SELECT count() FROM byte_prefix_edges WHERE (left(s, 2) = 't_' AND s != 't_') OR position(s, 'é') = 1 OR s IS NULL;

-- The following comparisons do not describe the same byte prefix.
SELECT count(), getQueryProfileEvent('SelectedRows') = 12 FROM byte_prefix_edges WHERE left(s, 2) = 't';
SELECT count() FROM byte_prefix_edges WHERE substring(s, 2, 2) = 't_';
SELECT count() FROM byte_prefix_edges WHERE leftUTF8(s, 2) = 'é';
SELECT count() FROM byte_prefix_edges WHERE left(s, 2) = toFixedString('t', 2);
SELECT count() FROM byte_prefix_edges WHERE left(s, length(s)) = 't_';
SELECT count() FROM byte_prefix_edges WHERE left(CAST(s AS Nullable(FixedString(3))), 2) = 't\0';
SELECT count() FROM byte_prefix_edges WHERE position(s, '') = 1;
SELECT count() FROM byte_prefix_edges WHERE position(s, 't_', 2) = 1;
SELECT count() FROM byte_prefix_edges WHERE position(s, 't_') = 2;
SELECT count() FROM byte_prefix_edges WHERE NOT (position(s, 't_') = 1);

-- A prefix consisting of 0xFF has no finite upper bound.
INSERT INTO byte_prefix_edges VALUES ('\xFF'), ('\xFF\0');
SELECT count() FROM byte_prefix_edges WHERE left(s, 1) = '\xFF';

DROP TABLE byte_prefix_edges;
