-- A missing array column takes the sizes of an array read from the part only when they are the same stream. Under
-- `namespaced` the sizes of the tuple element `a`.`b` and of the column `a.b` are different streams, so the missing
-- `a.b` is filled with empty arrays, in Wide and Compact parts, and keeps them after a merge.

DROP TABLE IF EXISTS t_naming_offsets_src;
DROP TABLE IF EXISTS t_naming_offsets_dst;

SELECT 'Wide';
CREATE TABLE t_naming_offsets_src (a Tuple(b Array(UInt64)))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS substream_naming_version = 'namespaced', share_nested_offsets = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_naming_offsets_src VALUES (([42, 73]));
BACKUP TABLE t_naming_offsets_src TO Memory('06508_naming_offsets_wide') FORMAT Null;
CREATE TABLE t_naming_offsets_dst (a Tuple(b Array(UInt64)), `a.b` Array(UInt64))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS substream_naming_version = 'namespaced', share_nested_offsets = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
RESTORE TABLE t_naming_offsets_src AS t_naming_offsets_dst FROM Memory('06508_naming_offsets_wide')
SETTINGS allow_different_table_def = 1 FORMAT Null;
SELECT a, `a.b`, length(`a.b`) FROM t_naming_offsets_dst;
INSERT INTO t_naming_offsets_dst VALUES (([55, 66, 77]), [88]);
OPTIMIZE TABLE t_naming_offsets_dst FINAL;
SELECT a, `a.b` FROM t_naming_offsets_dst ORDER BY a;
DROP TABLE t_naming_offsets_src;
DROP TABLE t_naming_offsets_dst;

SELECT 'Compact';
CREATE TABLE t_naming_offsets_src (a Tuple(b Array(UInt64)))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS substream_naming_version = 'namespaced', share_nested_offsets = 0, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_naming_offsets_src VALUES (([42, 73]));
BACKUP TABLE t_naming_offsets_src TO Memory('06508_naming_offsets_compact') FORMAT Null;
CREATE TABLE t_naming_offsets_dst (a Tuple(b Array(UInt64)), `a.b` Array(UInt64))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS substream_naming_version = 'namespaced', share_nested_offsets = 0, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
RESTORE TABLE t_naming_offsets_src AS t_naming_offsets_dst FROM Memory('06508_naming_offsets_compact')
SETTINGS allow_different_table_def = 1 FORMAT Null;
SELECT a, `a.b`, length(`a.b`) FROM t_naming_offsets_dst;
INSERT INTO t_naming_offsets_dst VALUES (([55, 66, 77]), [88]);
OPTIMIZE TABLE t_naming_offsets_dst FINAL;
SELECT a, `a.b` FROM t_naming_offsets_dst ORDER BY a;
DROP TABLE t_naming_offsets_src;
DROP TABLE t_naming_offsets_dst;
