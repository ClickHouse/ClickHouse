-- Tags: no-fasttest
-- no-fasttest: needs the JSON type.

-- `DROP COLUMN c, ADD COLUMN c` in one `ALTER` finishes when a skip index reads `c`.
-- https://github.com/ClickHouse/ClickHouse/issues/134094

SELECT 'wide part, packed index on a JSON subcolumn';
DROP TABLE IF EXISTS t_wide;
CREATE TABLE t_wide (id UInt32, j JSON(a UInt64), INDEX idx j.a TYPE minmax GRANULARITY 1) ENGINE = MergeTree
ORDER BY id SETTINGS index_granularity = 4, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, packed_skip_index_max_bytes = 1048576;
INSERT INTO t_wide SELECT number, toJSONString(map('a', number * 3)) FROM numbers(64);
ALTER TABLE t_wide DROP COLUMN j, ADD COLUMN j JSON(a UInt64) SETTINGS mutations_sync = 2;
SELECT count() FROM t_wide WHERE j.a = 0;
SELECT count() FROM t_wide WHERE j.a = 0 SETTINGS use_skip_indexes = 0;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_wide' AND NOT is_done;
OPTIMIZE TABLE t_wide FINAL;
SELECT count() FROM t_wide WHERE j.a = 0;
DROP TABLE t_wide;

SELECT 'compact part';
DROP TABLE IF EXISTS t_compact;
CREATE TABLE t_compact (id UInt32, s String, INDEX idx s TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree
ORDER BY id SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_compact SELECT number, 'x' FROM numbers(10);
ALTER TABLE t_compact DROP COLUMN s, ADD COLUMN s String SETTINGS mutations_sync = 2;
SELECT count() FROM t_compact WHERE s = '';
SELECT count() FROM t_compact WHERE s = '' SETTINGS use_skip_indexes = 0;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_compact' AND NOT is_done;
OPTIMIZE TABLE t_compact FINAL;
SELECT count() FROM t_compact WHERE s = '';
DROP TABLE t_compact;
