-- Tags: no-replicated-database
-- Tag no-replicated-database: a `Replicated` database rejects columns that collide under `basic`, which the test alters

-- The array sizes the columns of a flattened Nested group share are named after the group, and the group can also be
-- a column with sizes of its own: a `String` named `col`, or a Tuple element `size`. Under `namespaced` both would be
-- `col.size`, so the shared sizes are `col.size-shared`. The lengths of the strings and of the arrays differ, so
-- reading one sizes stream for the other changes the result.

DROP TABLE IF EXISTS t_basic_wide;
DROP TABLE IF EXISTS t_basic_compact;
DROP TABLE IF EXISTS t_ns_wide;
DROP TABLE IF EXISTS t_ns_compact;
DROP TABLE IF EXISTS t_ns_array;

-- The hashing, sparse and `String` serialization settings are pinned: CI randomizes them, and they change the streams.
CREATE TABLE t_basic_wide (id UInt8, col String, `col.s` Array(UInt32), `col.u` Array(UInt32), tup Tuple(size UInt64), `tup.x` Array(UInt8))
ENGINE = MergeTree ORDER BY id
SETTINGS substream_naming_version = 'basic', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    replace_long_file_name_to_hash = 0, ratio_of_defaults_for_sparse_serialization = 1,
    serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream';

CREATE TABLE t_basic_compact (id UInt8, col String, `col.s` Array(UInt32), `col.u` Array(UInt32), tup Tuple(size UInt64), `tup.x` Array(UInt8))
ENGINE = MergeTree ORDER BY id
SETTINGS substream_naming_version = 'basic', min_bytes_for_wide_part = 10485760, min_rows_for_wide_part = 1048576,
    replace_long_file_name_to_hash = 0, ratio_of_defaults_for_sparse_serialization = 1,
    serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream';

CREATE TABLE t_ns_wide (id UInt8, col String, `col.s` Array(UInt32), `col.u` Array(UInt32), tup Tuple(size UInt64), `tup.x` Array(UInt8))
ENGINE = MergeTree ORDER BY id
SETTINGS substream_naming_version = 'namespaced', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    replace_long_file_name_to_hash = 0, ratio_of_defaults_for_sparse_serialization = 1,
    serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream';

CREATE TABLE t_ns_compact (id UInt8, col String, `col.s` Array(UInt32), `col.u` Array(UInt32), tup Tuple(size UInt64), `tup.x` Array(UInt8))
ENGINE = MergeTree ORDER BY id
SETTINGS substream_naming_version = 'namespaced', min_bytes_for_wide_part = 10485760, min_rows_for_wide_part = 1048576,
    replace_long_file_name_to_hash = 0, ratio_of_defaults_for_sparse_serialization = 1,
    serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream';

INSERT INTO t_basic_wide VALUES (1, 'abcde', [10, 20], [30, 40], (7), [1, 2, 3]);
INSERT INTO t_basic_wide VALUES (2, 'abc', [50], [60], (8), [4]);
INSERT INTO t_basic_compact VALUES (1, 'abcde', [10, 20], [30, 40], (7), [1, 2, 3]);
INSERT INTO t_basic_compact VALUES (2, 'abc', [50], [60], (8), [4]);
INSERT INTO t_ns_wide VALUES (1, 'abcde', [10, 20], [30, 40], (7), [1, 2, 3]);
INSERT INTO t_ns_wide VALUES (2, 'abc', [50], [60], (8), [4]);
INSERT INTO t_ns_compact VALUES (1, 'abcde', [10, 20], [30, 40], (7), [1, 2, 3]);
INSERT INTO t_ns_compact VALUES (2, 'abc', [50], [60], (8), [4]);

-- Every sizes stream in one query, then the shared sizes read before the column's own.
SELECT 'basic wide';
SELECT id, col, col.size, col.s, col.s.size0, col.u, tup, tup.size, tup.x, tup.x.size0 FROM t_basic_wide ORDER BY id;
SELECT id, col.s.size0, col.size, col.u, col FROM t_basic_wide ORDER BY id;
SELECT 'basic compact';
SELECT id, col, col.size, col.s, col.s.size0, col.u, tup, tup.size, tup.x, tup.x.size0 FROM t_basic_compact ORDER BY id;
SELECT id, col.s.size0, col.size, col.u, col FROM t_basic_compact ORDER BY id;
SELECT 'namespaced wide';
SELECT id, col, col.size, col.s, col.s.size0, col.u, tup, tup.size, tup.x, tup.x.size0 FROM t_ns_wide ORDER BY id;
SELECT id, col.s.size0, col.size, col.u, col FROM t_ns_wide ORDER BY id;
SELECT 'namespaced compact';
SELECT id, col, col.size, col.s, col.s.size0, col.u, tup, tup.size, tup.x, tup.x.size0 FROM t_ns_compact ORDER BY id;
SELECT id, col.s.size0, col.size, col.u, col FROM t_ns_compact ORDER BY id;

-- A merge writes the shared sizes once more, then the stream names of the merged part.
OPTIMIZE TABLE t_basic_wide FINAL;
OPTIMIZE TABLE t_basic_compact FINAL;
OPTIMIZE TABLE t_ns_wide FINAL;
OPTIMIZE TABLE t_ns_compact FINAL;

SELECT 'after merge';
SELECT id, col, col.size, col.s, col.s.size0, col.u, tup, tup.size, tup.x, tup.x.size0 FROM t_basic_wide ORDER BY id;
SELECT id, col, col.size, col.s, col.s.size0, col.u, tup, tup.size, tup.x, tup.x.size0 FROM t_basic_compact ORDER BY id;
SELECT id, col, col.size, col.s, col.s.size0, col.u, tup, tup.size, tup.x, tup.x.size0 FROM t_ns_wide ORDER BY id;
SELECT id, col, col.size, col.s, col.s.size0, col.u, tup, tup.size, tup.x, tup.x.size0 FROM t_ns_compact ORDER BY id;

SELECT 'stream names';
SELECT table, column, arraySort(substreams) FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('t_basic_wide', 't_basic_compact', 't_ns_wide', 't_ns_compact') AND active
    AND column NOT IN ('id', '_block_number', '_block_offset')
ORDER BY table, column;

DROP TABLE t_basic_wide;
DROP TABLE t_basic_compact;
DROP TABLE t_ns_wide;
DROP TABLE t_ns_compact;

-- Under `namespaced` the column named like the group can also be an `Array`, which `basic` rejects (both sizes are
-- `col.size0` there, see 02869_insert_filenames_collisions). Its sizes stay independent of the group's.
SELECT 'array named like the group';
CREATE TABLE t_ns_array (id UInt8, col Array(String), `col.s` Array(UInt32), `col.u` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS substream_naming_version = 'namespaced', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    replace_long_file_name_to_hash = 0, ratio_of_defaults_for_sparse_serialization = 1,
    serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream',
    propagate_types_serialization_versions_to_nested_types = 1;

INSERT INTO t_ns_array VALUES (1, ['a', 'b', 'c'], [10], [20]);
INSERT INTO t_ns_array VALUES (2, [], [30, 40], [50, 60]);
SELECT id, col, col.size0, col.s, col.s.size0, col.u FROM t_ns_array ORDER BY id;
SELECT id, col.s.size0, col.size0, col FROM t_ns_array ORDER BY id;
OPTIMIZE TABLE t_ns_array FINAL;
SELECT id, col, col.size0, col.s, col.s.size0, col.u FROM t_ns_array ORDER BY id;
SELECT column, arraySort(substreams) FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_ns_array' AND active AND column NOT IN ('id', '_block_number', '_block_offset')
ORDER BY column;

-- The mutation rewrites the sizes of `col` only.
ALTER TABLE t_ns_array MODIFY COLUMN col Array(LowCardinality(String)) SETTINGS mutations_sync = 2;
SELECT id, col, col.size0, col.s, col.s.size0 FROM t_ns_array ORDER BY id;

DROP TABLE t_ns_array;
