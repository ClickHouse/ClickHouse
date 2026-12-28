-- A restored `basic` part is rejected when the columns of the table collide in its naming scheme: a mutation would
-- write them into it with that scheme.

DROP TABLE IF EXISTS t_naming_restore_src;
DROP TABLE IF EXISTS t_naming_restore_dst;

CREATE TABLE t_naming_restore_src (id UInt64, p UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, substream_naming_version = 'basic';

INSERT INTO t_naming_restore_src VALUES (1, 1);
BACKUP TABLE t_naming_restore_src TO Memory('06506_naming_restore') FORMAT Null;

CREATE TABLE t_naming_restore_dst (id UInt64, p UInt64, c Tuple(a Tuple(b UInt64), `a.b` UInt64))
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, substream_naming_version = 'namespaced';

RESTORE TABLE t_naming_restore_src AS t_naming_restore_dst FROM Memory('06506_naming_restore')
SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM t_naming_restore_dst;

-- Without the colliding column the part is restored and can be mutated.
DROP TABLE t_naming_restore_dst;
CREATE TABLE t_naming_restore_dst (id UInt64, p UInt64, c Tuple(a Tuple(b UInt64), d UInt64))
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, substream_naming_version = 'namespaced';

RESTORE TABLE t_naming_restore_src AS t_naming_restore_dst FROM Memory('06506_naming_restore')
SETTINGS allow_different_table_def = 1 FORMAT Null;
ALTER TABLE t_naming_restore_dst UPDATE c = tuple(tuple(42), 73) WHERE 1 SETTINGS mutations_sync = 2;
SELECT * FROM t_naming_restore_dst;

DROP TABLE t_naming_restore_src;
DROP TABLE t_naming_restore_dst;
