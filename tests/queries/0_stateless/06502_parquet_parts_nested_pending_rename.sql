-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- A `Nested` member added and then renamed by pending mutations is read from a `Parquet` part
-- with default values and the offsets of the existing sibling.

SET allow_experimental_parquet_parts = 1;

DROP TABLE IF EXISTS t_parquet_nested_rename;

CREATE TABLE t_parquet_nested_rename (id UInt64, `n.a` Array(UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1;

INSERT INTO t_parquet_nested_rename VALUES (1, [1, 2]), (2, [3]);

SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_nested_rename' AND active;

SYSTEM STOP MERGES t_parquet_nested_rename;

ALTER TABLE t_parquet_nested_rename ADD COLUMN `n.b` Array(UInt64) SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_parquet_nested_rename RENAME COLUMN `n.b` TO `n.z` SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT id, n.z FROM t_parquet_nested_rename ORDER BY id;
SELECT id, n.z.size0 FROM t_parquet_nested_rename ORDER BY id;
SELECT id, n.a, n.z FROM t_parquet_nested_rename ORDER BY id;

DROP TABLE t_parquet_nested_rename;
