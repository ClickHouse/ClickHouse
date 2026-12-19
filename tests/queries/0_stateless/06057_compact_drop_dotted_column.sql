DROP TABLE IF EXISTS t_compact_drop_dotted;
CREATE TABLE t_compact_drop_dotted (`a.b` UInt8, a UInt8)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 1000000, min_rows_for_wide_part = 1000000, share_nested_offsets = 1;

INSERT INTO t_compact_drop_dotted VALUES (3, 10), (4, 20);
ALTER TABLE t_compact_drop_dotted DROP COLUMN a SETTINGS alter_sync = 2;
SELECT part_type FROM system.parts
WHERE database = currentDatabase() AND table = 't_compact_drop_dotted' AND active;
SELECT `a.b` FROM t_compact_drop_dotted ORDER BY `a.b`;
DROP TABLE t_compact_drop_dotted;

-- An omitted column still has its own name in the part's default markers.
CREATE TABLE t_compact_drop_dotted (`a.b` UInt8, a UInt8)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 1000000, min_rows_for_wide_part = 1000000, share_nested_offsets = 1,
         skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';

INSERT INTO t_compact_drop_dotted VALUES (5, 0);
ALTER TABLE t_compact_drop_dotted DROP COLUMN a SETTINGS alter_sync = 2;
SELECT `a.b` FROM t_compact_drop_dotted;
DROP TABLE t_compact_drop_dotted;

-- A pending drop of a flattened `Nested` group must still hide all its old values.
SET flatten_nested = 1;
CREATE TABLE t_compact_drop_dotted (id UInt8, n Nested(x UInt8, y UInt8))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000, min_rows_for_wide_part = 1000000, share_nested_offsets = 1;

INSERT INTO t_compact_drop_dotted VALUES (1, [7], [8]);
SYSTEM STOP MERGES t_compact_drop_dotted;
ALTER TABLE t_compact_drop_dotted DROP COLUMN n SETTINGS alter_sync = 0;
ALTER TABLE t_compact_drop_dotted ADD COLUMN n Nested(x UInt8, y UInt8);
SELECT id, n.x, n.y FROM t_compact_drop_dotted;
SYSTEM START MERGES t_compact_drop_dotted;
DROP TABLE t_compact_drop_dotted;
