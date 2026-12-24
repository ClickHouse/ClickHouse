-- A leaf of a `Nested` structure omitted from a part with a `MissingColumnInfo` marker
-- (`skip_empty_columns_on_insert`) keeps the type default frozen at write time, even with
-- `share_nested_offsets`, where the leaf is read as a subcolumn of its `Nested` parent.
-- Recomputing it from a later `DEFAULT` would disagree with the shared offsets of its siblings,
-- and a merge would write the extra array elements into the data of the other rows.

SET optimize_functions_to_subcolumns = 0;

DROP TABLE IF EXISTS t_nested_leaf_marker;

CREATE TABLE t_nested_leaf_marker
(
    id UInt32,
    `n.a` Array(UInt32)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    skip_empty_columns_on_insert = 1,
    serialization_info_version = 'with_missing_columns',
    min_bytes_for_wide_part = 1,
    share_nested_offsets = 1;

SYSTEM STOP MERGES t_nested_leaf_marker;

INSERT INTO t_nested_leaf_marker VALUES (2, [10, 20]);

ALTER TABLE t_nested_leaf_marker ADD COLUMN `n.b` Array(String);
-- Both `n.a` and `n.b` are omitted from this part with a marker. Its row sorts first in the merged part.
INSERT INTO t_nested_leaf_marker VALUES (1, [], []);

ALTER TABLE t_nested_leaf_marker MODIFY COLUMN `n.b` Array(String) DEFAULT ['d'];

SELECT 'before merge';
SELECT id, `n.a`, `n.b` FROM t_nested_leaf_marker ORDER BY id;

SYSTEM START MERGES t_nested_leaf_marker;
OPTIMIZE TABLE t_nested_leaf_marker FINAL;

SELECT 'after merge';
SELECT count(), countDistinct(_part) FROM t_nested_leaf_marker;
SELECT id, `n.a`, `n.b`, `n.b`.size0 FROM t_nested_leaf_marker ORDER BY id;

DROP TABLE t_nested_leaf_marker;
