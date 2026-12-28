-- A projection part chooses its serialization kinds with its own settings, so a column that is sparse in the
-- inserted block may have to be written as a non-sparse column of the projection part.
-- async_insert = 0: the asynchronous insert queue route does not keep sparse columns.

DROP TABLE IF EXISTS t_src;
DROP TABLE IF EXISTS t_src_null;
DROP TABLE IF EXISTS t_compact;
DROP TABLE IF EXISTS t_wide;
DROP TABLE IF EXISTS t_skip_empty;

CREATE TABLE t_src (k UInt64, u UInt64, n Nullable(UInt64)) ENGINE = MergeTree ORDER BY k
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, nullable_serialization_version = 'allow_sparse', serialization_info_version = 'with_types';
INSERT INTO t_src SELECT number, if(number % 10 = 1, number, 0), if(number % 10 = 1, number, NULL) FROM numbers(100)
SETTINGS max_block_size = 1000, max_insert_block_size = 1000, max_threads = 1, max_insert_threads = 1;

CREATE TABLE t_src_null (k UInt64, n Nullable(UInt64)) ENGINE = MergeTree ORDER BY k
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, nullable_serialization_version = 'allow_sparse', serialization_info_version = 'with_types';
INSERT INTO t_src_null SELECT number, NULL FROM numbers(100)
SETTINGS max_block_size = 1000, max_insert_block_size = 1000, max_threads = 1, max_insert_threads = 1;

SELECT 'source', table, column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('t_src', 't_src_null') AND active ORDER BY table, column;

-- Compact projection part with a higher ratio_of_defaults_for_sparse_serialization than the table.
CREATE TABLE t_compact (k UInt64, u UInt64, n Nullable(UInt64),
    PROJECTION p (SELECT k, u, n ORDER BY u) WITH SETTINGS (ratio_of_defaults_for_sparse_serialization = 1, min_rows_for_wide_part = 1000000))
ENGINE = MergeTree ORDER BY k
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, nullable_serialization_version = 'allow_sparse', serialization_info_version = 'with_types';
INSERT INTO t_compact SELECT * FROM t_src SETTINGS async_insert = 0, max_block_size = 1000, max_insert_block_size = 1000, max_threads = 1, max_insert_threads = 1;
SELECT 'compact', (SELECT groupArray((k, u, n)) FROM (SELECT * FROM t_src ORDER BY k))
    = (SELECT groupArray((k, u, n)) FROM (SELECT k, u, n FROM mergeTreeProjection(currentDatabase(), t_compact, p) ORDER BY k));
SELECT 'compact', column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_compact' AND active ORDER BY column;
SELECT 'compact', name, part_type FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_compact' AND active;

-- Wide projection part with the 'basic' Nullable serialization while the table allows sparse Nullable columns.
CREATE TABLE t_wide (k UInt64, u UInt64, n Nullable(UInt64),
    PROJECTION p (SELECT k, n ORDER BY k) WITH SETTINGS (nullable_serialization_version = 'basic', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_level_for_wide_part = 0))
ENGINE = MergeTree ORDER BY k
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, nullable_serialization_version = 'allow_sparse', serialization_info_version = 'with_types';
INSERT INTO t_wide SELECT * FROM t_src SETTINGS async_insert = 0, max_block_size = 1000, max_insert_block_size = 1000, max_threads = 1, max_insert_threads = 1;
SELECT 'wide', (SELECT groupArray((k, n)) FROM (SELECT k, n FROM t_src ORDER BY k))
    = (SELECT groupArray((k, n)) FROM (SELECT k, n FROM mergeTreeProjection(currentDatabase(), t_wide, p) ORDER BY k));
SELECT 'wide', column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_wide' AND active ORDER BY column;
SELECT 'wide', name, part_type FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_wide' AND active;

-- The all-NULL column is omitted from the main part, but the projection part writes it.
CREATE TABLE t_skip_empty (k UInt64, n Nullable(UInt64), PROJECTION p (SELECT k, n ORDER BY k)) ENGINE = MergeTree ORDER BY k
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', nullable_serialization_version = 'basic', ratio_of_defaults_for_sparse_serialization = 0.5;
INSERT INTO t_skip_empty SELECT * FROM t_src_null SETTINGS async_insert = 0, max_block_size = 1000, max_insert_block_size = 1000, max_threads = 1, max_insert_threads = 1;
SELECT 'skip_empty', (SELECT groupArray((k, n)) FROM (SELECT k, n FROM t_src_null ORDER BY k))
    = (SELECT groupArray((k, n)) FROM (SELECT k, n FROM mergeTreeProjection(currentDatabase(), t_skip_empty, p) ORDER BY k));
SELECT 'skip_empty', column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_skip_empty' AND active ORDER BY column;

DROP TABLE t_src;
DROP TABLE t_src_null;
DROP TABLE t_compact;
DROP TABLE t_wide;
DROP TABLE t_skip_empty;
