DROP TABLE IF EXISTS missing_tuple_array;
CREATE TABLE missing_tuple_array (id UInt32, x Tuple(a Int32, b Array(Int32)))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 100000000, min_rows_for_wide_part = 1000000, share_nested_offsets = 1;

SYSTEM STOP MERGES missing_tuple_array;
INSERT INTO missing_tuple_array VALUES (0, (1, [11, 12])), (1, (2, [])), (2, (3, [31]));
ALTER TABLE missing_tuple_array MODIFY COLUMN x Tuple(a Int32, b Array(Int32), c Array(Int32))
SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT id, x.b, x.c FROM missing_tuple_array ORDER BY id;
DROP TABLE missing_tuple_array;

-- A newly added flattened Nested sibling must retain the shared offsets.
SET flatten_nested = 1;
DROP TABLE IF EXISTS missing_nested_array;
CREATE TABLE missing_nested_array (id UInt32, n Nested(a UInt32, b String))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 100000000, min_rows_for_wide_part = 1000000, share_nested_offsets = 1;
SYSTEM STOP MERGES missing_nested_array;
INSERT INTO missing_nested_array (id, n.a, n.b) VALUES (0, [1, 2], ['a', 'b']), (1, [], []);
ALTER TABLE missing_nested_array ADD COLUMN n.c Array(UInt32);
SELECT id, n.c FROM missing_nested_array ORDER BY id;
DROP TABLE missing_nested_array;

-- Positional tuple values must survive when an ALTER assigns names.
DROP TABLE IF EXISTS renamed_tuple_array;
CREATE TABLE renamed_tuple_array (id UInt32, x Tuple(Int8, Array(Int8)))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 100000000, min_rows_for_wide_part = 1000000, share_nested_offsets = 1;
SYSTEM STOP MERGES renamed_tuple_array;
INSERT INTO renamed_tuple_array VALUES (0, (5, [1, 2])), (1, (6, []));
ALTER TABLE renamed_tuple_array MODIFY COLUMN x Tuple(a Int32, b Array(Int32))
SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT (x.1, x.2) FROM renamed_tuple_array ORDER BY id;
DROP TABLE renamed_tuple_array;

-- Read the old parent even when the tuple is nullable.
DROP TABLE IF EXISTS missing_nullable_tuple_array;
CREATE TABLE missing_nullable_tuple_array (id UInt8, x Nullable(Tuple(a UInt32, b Array(UInt8))))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 100000000, min_rows_for_wide_part = 1000000, share_nested_offsets = 1;
SYSTEM STOP MERGES missing_nullable_tuple_array;
INSERT INTO missing_nullable_tuple_array VALUES (0, (1, [2, 3])), (1, NULL);
ALTER TABLE missing_nullable_tuple_array MODIFY COLUMN x Nullable(Tuple(a UInt32, b Array(UInt8), c Array(UInt8)))
SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT id, x.b, x.c FROM missing_nullable_tuple_array ORDER BY id;
DROP TABLE missing_nullable_tuple_array;

-- A new field inside an array of tuples still has one value for every existing element.
DROP TABLE IF EXISTS missing_array_tuple_field;
CREATE TABLE missing_array_tuple_field (id UInt8, x Tuple(k UInt8, n Array(Tuple(a UInt32))))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 100000000, min_rows_for_wide_part = 1000000, share_nested_offsets = 1;
SYSTEM STOP MERGES missing_array_tuple_field;
INSERT INTO missing_array_tuple_field SELECT 0, tuple(1, [tuple(toUInt32(11)), tuple(toUInt32(12))]);
ALTER TABLE missing_array_tuple_field MODIFY COLUMN x Tuple(k UInt8, n Array(Tuple(a UInt32, c UInt32)))
SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT x.n.a, x.n.c FROM missing_array_tuple_field;
DROP TABLE missing_array_tuple_field;
