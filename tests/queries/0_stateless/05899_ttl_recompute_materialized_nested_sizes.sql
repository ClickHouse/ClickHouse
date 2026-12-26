-- A column TTL makes a merge or MATERIALIZE TTL recompute the MATERIALIZED columns that read the reset column.
-- With shared offsets, the arrays of a Nested column keep their stored values, so their sizes stay equal.
-- The TTL is added after the INSERT, so no background TTL merge runs before OPTIMIZE.

DROP TABLE IF EXISTS t_ttl_nested_wide;
DROP TABLE IF EXISTS t_ttl_nested_compact;
DROP TABLE IF EXISTS t_ttl_nested_mutation;
DROP TABLE IF EXISTS t_ttl_nested_unshared;

CREATE TABLE t_ttl_nested_wide (k UInt32, `n.a` Array(UInt32), d UInt32, `n.c` Array(UInt32) MATERIALIZED arrayResize([d + 1], d), s UInt32 MATERIALIZED d + 1)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1;

INSERT INTO t_ttl_nested_wide (k, `n.a`, d) VALUES (1, [1, 2], 2);
ALTER TABLE t_ttl_nested_wide MODIFY COLUMN d UInt32 TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_wide FINAL;
SELECT 'wide', k, `n.a`, d, `n.c`, s FROM t_ttl_nested_wide;

CREATE TABLE t_ttl_nested_compact (k UInt32, `n.a` Array(UInt32), d UInt32, `n.c` Array(UInt32) MATERIALIZED arrayResize([d + 1], d), s UInt32 MATERIALIZED d + 1)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000, share_nested_offsets = 1;

INSERT INTO t_ttl_nested_compact (k, `n.a`, d) VALUES (1, [1, 2], 2);
ALTER TABLE t_ttl_nested_compact MODIFY COLUMN d UInt32 TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_compact FINAL;
SELECT 'compact', k, `n.a`, d, `n.c`, s FROM t_ttl_nested_compact;

CREATE TABLE t_ttl_nested_mutation (k UInt32, `n.a` Array(UInt32), d UInt32, `n.c` Array(UInt32) MATERIALIZED arrayResize([d + 1], d), s UInt32 MATERIALIZED d + 1)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1;

INSERT INTO t_ttl_nested_mutation (k, `n.a`, d) VALUES (1, [1, 2], 2);
ALTER TABLE t_ttl_nested_mutation MODIFY COLUMN d UInt32 TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_ttl_nested_mutation MATERIALIZE TTL SETTINGS mutations_sync = 2;
SELECT 'mutation', k, `n.a`, d, `n.c`, s FROM t_ttl_nested_mutation;

-- Without shared offsets, each array has its own sizes and is recomputed.
CREATE TABLE t_ttl_nested_unshared (k UInt32, `n.a` Array(UInt32), d UInt32, `n.c` Array(UInt32) MATERIALIZED arrayResize([d + 1], d), s UInt32 MATERIALIZED d + 1)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 0;

INSERT INTO t_ttl_nested_unshared (k, `n.a`, d) VALUES (1, [1, 2], 2);
ALTER TABLE t_ttl_nested_unshared MODIFY COLUMN d UInt32 TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_unshared FINAL;
SELECT 'unshared', k, `n.a`, d, `n.c`, s FROM t_ttl_nested_unshared;

DROP TABLE t_ttl_nested_wide;
DROP TABLE t_ttl_nested_compact;
DROP TABLE t_ttl_nested_mutation;
DROP TABLE t_ttl_nested_unshared;
