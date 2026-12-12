-- Tags: zookeeper, no-simple-replicated-merge-tree
-- Tag no-simple-replicated-merge-tree: lightweight updates are not supported

-- A lightweight update does not recalculate the TTL infos of the parts it patches, so it refuses to change
-- a column that a TTL expression depends on. Updates of the other columns still work.

SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_lwu_ttl_rows;
DROP TABLE IF EXISTS t_lwu_ttl_column;
DROP TABLE IF EXISTS t_lwu_ttl_where;
DROP TABLE IF EXISTS t_lwu_ttl_group_by;
DROP TABLE IF EXISTS t_lwu_ttl_recompress;
DROP TABLE IF EXISTS t_lwu_ttl_materialized;
DROP TABLE IF EXISTS t_lwu_ttl_replicated;

-- Rows TTL.
CREATE TABLE t_lwu_ttl_rows (id UInt64, ts DateTime, val String)
ENGINE = MergeTree ORDER BY id
TTL ts + INTERVAL 1 DAY DELETE
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_lwu_ttl_rows SELECT number, now(), 'x' FROM numbers(3);
UPDATE t_lwu_ttl_rows SET ts = '2099-01-01 00:00:00' WHERE id = 1; -- { serverError CANNOT_UPDATE_COLUMN }
UPDATE t_lwu_ttl_rows SET val = 'y' WHERE id = 1;
SELECT 'rows', id, toYear(ts) = 2099, val FROM t_lwu_ttl_rows ORDER BY id;

-- Column TTL: its target column can be updated.
CREATE TABLE t_lwu_ttl_column (id UInt64, ts DateTime, val String TTL ts + INTERVAL 1 DAY)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_lwu_ttl_column SELECT number, now(), 'x' FROM numbers(3);
UPDATE t_lwu_ttl_column SET ts = '2099-01-01 00:00:00' WHERE id = 1; -- { serverError CANNOT_UPDATE_COLUMN }
UPDATE t_lwu_ttl_column SET val = 'y' WHERE id = 1;
SELECT 'column', id, toYear(ts) = 2099, val FROM t_lwu_ttl_column ORDER BY id;

-- DELETE WHERE: the columns of the condition too.
CREATE TABLE t_lwu_ttl_where (id UInt64, ts DateTime, flag UInt8, val String)
ENGINE = MergeTree ORDER BY id
TTL ts + INTERVAL 1 DAY DELETE WHERE flag = 1
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_lwu_ttl_where SELECT number, now(), 0, 'x' FROM numbers(3);
UPDATE t_lwu_ttl_where SET flag = 1 WHERE id = 1; -- { serverError CANNOT_UPDATE_COLUMN }
UPDATE t_lwu_ttl_where SET ts = '2099-01-01 00:00:00' WHERE id = 1; -- { serverError CANNOT_UPDATE_COLUMN }
UPDATE t_lwu_ttl_where SET val = 'y' WHERE id = 1;
SELECT 'where', id, toYear(ts) = 2099, flag, val FROM t_lwu_ttl_where ORDER BY id;

-- GROUP BY: the aggregated column can be updated.
CREATE TABLE t_lwu_ttl_group_by (k UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY k
TTL ts + INTERVAL 1 DAY GROUP BY k SET v = max(v)
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_lwu_ttl_group_by SELECT number, now(), number FROM numbers(3);
UPDATE t_lwu_ttl_group_by SET ts = '2099-01-01 00:00:00' WHERE k = 1; -- { serverError CANNOT_UPDATE_COLUMN }
UPDATE t_lwu_ttl_group_by SET v = 100 WHERE k = 1;
SELECT 'group by', k, toYear(ts) = 2099, v FROM t_lwu_ttl_group_by ORDER BY k;

-- RECOMPRESS.
CREATE TABLE t_lwu_ttl_recompress (id UInt64, ts DateTime, val String)
ENGINE = MergeTree ORDER BY id
TTL ts + INTERVAL 1 DAY RECOMPRESS CODEC(ZSTD(1))
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_lwu_ttl_recompress SELECT number, now(), 'x' FROM numbers(3);
UPDATE t_lwu_ttl_recompress SET ts = '2099-01-01 00:00:00' WHERE id = 1; -- { serverError CANNOT_UPDATE_COLUMN }
UPDATE t_lwu_ttl_recompress SET val = 'y' WHERE id = 1;
SELECT 'recompress', id, toYear(ts) = 2099, val FROM t_lwu_ttl_recompress ORDER BY id;

-- A MATERIALIZED column read by the TTL is recalculated into the patch from the updated column.
CREATE TABLE t_lwu_ttl_materialized (id UInt64, created DateTime, expire_at DateTime MATERIALIZED created + INTERVAL 30 DAY, val String)
ENGINE = MergeTree ORDER BY id
TTL expire_at
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_lwu_ttl_materialized (id, created, val) SELECT number, now(), 'x' FROM numbers(3);
UPDATE t_lwu_ttl_materialized SET created = '2099-01-01 00:00:00' WHERE id = 1; -- { serverError CANNOT_UPDATE_COLUMN }
UPDATE t_lwu_ttl_materialized SET val = 'y' WHERE id = 1;
SELECT 'materialized', id, toYear(created) = 2099, toYear(expire_at) = 2099, val FROM t_lwu_ttl_materialized ORDER BY id;

-- ALTER TABLE ... UPDATE: 'lightweight' falls back to a heavy mutation, which recalculates the TTL.
ALTER TABLE t_lwu_ttl_rows UPDATE ts = '2099-01-01 00:00:00' WHERE id = 1 SETTINGS alter_update_mode = 'lightweight_force'; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE t_lwu_ttl_rows UPDATE ts = '2099-01-01 00:00:00' WHERE id = 1 SETTINGS alter_update_mode = 'lightweight', mutations_sync = 2;
SELECT 'heavy fallback', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_lwu_ttl_rows' AND is_done;
SELECT 'heavy fallback', id, toYear(ts) FROM t_lwu_ttl_rows WHERE id = 1;

-- ReplicatedMergeTree: the refused update releases its block numbers.
CREATE TABLE t_lwu_ttl_replicated (id UInt64, ts DateTime, val String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_lwu_ttl_replicated', '1') ORDER BY id
TTL ts + INTERVAL 1 DAY DELETE
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_lwu_ttl_replicated SELECT number, now(), 'x' FROM numbers(3);
UPDATE t_lwu_ttl_replicated SET ts = '2099-01-01 00:00:00' WHERE id = 1; -- { serverError CANNOT_UPDATE_COLUMN }
UPDATE t_lwu_ttl_replicated SET val = 'y' WHERE id = 1;
SELECT 'replicated', id, toYear(ts) = 2099, val FROM t_lwu_ttl_replicated ORDER BY id;

DROP TABLE t_lwu_ttl_rows;
DROP TABLE t_lwu_ttl_column;
DROP TABLE t_lwu_ttl_where;
DROP TABLE t_lwu_ttl_group_by;
DROP TABLE t_lwu_ttl_recompress;
DROP TABLE t_lwu_ttl_materialized;
DROP TABLE t_lwu_ttl_replicated;
