-- A mutation that rewrites all the columns of a Wide part must not carry over a skip index together with a new index
-- granularity: the marks of the index would describe other rows. In every table the mutation reads or writes all the columns
-- because of the TTL, the index is on a column that does not change, and the granules are limited by their size in bytes.

SET mutations_sync = 2;
SET use_query_condition_cache = 0;
SET use_skip_indexes_on_data_read = 0;

DROP TABLE IF EXISTS t_shorter;
DROP TABLE IF EXISTS t_longer;
DROP TABLE IF EXISTS t_column_ttl;

-- The mutation only recalculates the TTL infos. The new values are shorter, so more rows would fit into a granule.
CREATE TABLE t_shorter (k UInt64, s String, INDEX idx k TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
TTL toDateTime('2100-01-01 00:00:00', 'UTC') + toIntervalSecond(k + length(s)) RECOMPRESS CODEC(ZSTD(3))
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, packed_skip_index_max_bytes = 0,
    index_granularity = 8192, index_granularity_bytes = 1024, use_const_adaptive_granularity = 0;
INSERT INTO t_shorter SELECT number, repeat('x', 2048) FROM numbers(8);
ALTER TABLE t_shorter UPDATE s = '' WHERE 1;
SELECT 'shorter', part_type, secondary_indices_compressed_bytes > 0 FROM system.parts WHERE database = currentDatabase() AND table = 't_shorter' AND active;
SELECT k, count() FROM t_shorter WHERE k = 7 GROUP BY k SETTINGS force_data_skipping_indices = 'idx';

-- The new values are longer, so there would be more granules than the index has.
CREATE TABLE t_longer AS t_shorter;
INSERT INTO t_longer SELECT number, '' FROM numbers(8);
ALTER TABLE t_longer UPDATE s = repeat('x', 2048) WHERE 1;
SELECT 'longer', part_type, secondary_indices_compressed_bytes > 0 FROM system.parts WHERE database = currentDatabase() AND table = 't_longer' AND active;
SELECT k, count() FROM t_longer WHERE k = 7 GROUP BY k SETTINGS force_data_skipping_indices = 'idx';

-- The mutation applies a column TTL. Then the granularity is calculated again, and the index has to be rebuilt for it.
CREATE TABLE t_column_ttl
(
    k UInt64,
    s String,
    x String TTL toDateTime('2100-01-01 00:00:00', 'UTC') + toIntervalSecond(k + length(s)),
    INDEX idx k TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, packed_skip_index_max_bytes = 0,
    index_granularity = 8192, index_granularity_bytes = 1024, use_const_adaptive_granularity = 0;
INSERT INTO t_column_ttl SELECT number, repeat('x', 2048), 'x' FROM numbers(8);
ALTER TABLE t_column_ttl UPDATE s = '' WHERE 1;
SELECT 'column_ttl', part_type, secondary_indices_compressed_bytes > 0 FROM system.parts WHERE database = currentDatabase() AND table = 't_column_ttl' AND active;
SELECT k, count() FROM t_column_ttl WHERE k = 7 GROUP BY k SETTINGS force_data_skipping_indices = 'idx';

DROP TABLE t_shorter;
DROP TABLE t_longer;
DROP TABLE t_column_ttl;
