-- Tags: zookeeper, no-replicated-database, no-shared-merge-tree
-- zookeeper: the tables are `ReplicatedMergeTree`, which needs Keeper.
-- no-replicated-database: the oracle below counts the parts of a table, which the extra shard perturbs.
-- no-shared-merge-tree: the setup relies on a re-attached detached part keeping its older metadata version, so that
-- the `DROP COLUMN` and the `RENAME COLUMN` stay unapplied metadata mutations for it (the same reason as in
-- `05218_attach_partition_from_unapplied_metadata_mutation.sql`, which states what the refusal is for).

-- A marker renamed onto a dropped name still stands for its column, and a clone of the part must be refused.
-- The part omits the column `a` (all its values are defaults) and records a marker for it. The drop of `b` is a drop
-- of the column that had the name before the rename, which the part never stored, so the marker standing in for `a`
-- follows the rename: the source reads the value it records and not the re-declared `DEFAULT`. The destination has
-- no carrier for `b` at all, so a clone would read its `DEFAULT`.

DROP TABLE IF EXISTS t_mvclone_mark2_src SYNC;
DROP TABLE IF EXISTS t_mvclone_mark2_dst SYNC;

CREATE TABLE t_mvclone_mark2_src (id UInt64, a UInt32, p UInt8)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_mvclone_mark2_src', '1')
PARTITION BY p ORDER BY id
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns',
         ratio_of_defaults_for_sparse_serialization = 1.0;

INSERT INTO t_mvclone_mark2_src SELECT number, 0, 1 FROM numbers(10);
ALTER TABLE t_mvclone_mark2_src ADD COLUMN b UInt32;
ALTER TABLE t_mvclone_mark2_src DETACH PARTITION 1;
ALTER TABLE t_mvclone_mark2_src DROP COLUMN b;
ALTER TABLE t_mvclone_mark2_src RENAME COLUMN a TO b;
-- With `freeze_column_defaults_on_alter = 0` no default is frozen for the part, so the marker alone decides what it reads.
ALTER TABLE t_mvclone_mark2_src MODIFY COLUMN b UInt32 DEFAULT 555 SETTINGS freeze_column_defaults_on_alter = 0;
ALTER TABLE t_mvclone_mark2_src ATTACH PARTITION 1;
SYSTEM STOP MERGES t_mvclone_mark2_src;

SELECT 'src reads the value that the renamed marker records', count(), sum(b) FROM t_mvclone_mark2_src;

CREATE TABLE t_mvclone_mark2_dst (id UInt64, b UInt32 DEFAULT 555, p UInt8)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_mvclone_mark2_dst', '1')
PARTITION BY p ORDER BY id
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns',
         ratio_of_defaults_for_sparse_serialization = 1.0;

ALTER TABLE t_mvclone_mark2_dst ATTACH PARTITION 1 FROM t_mvclone_mark2_src; -- { serverError SUPPORT_IS_DISABLED }
SELECT 'after refused ATTACH FROM: renamed marker dst parts', count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_mvclone_mark2_dst' AND active;

DROP TABLE t_mvclone_mark2_src SYNC;
DROP TABLE t_mvclone_mark2_dst SYNC;
