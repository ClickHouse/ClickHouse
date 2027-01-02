-- The byte estimates of `EXPLAIN ESTIMATE` count the stored columns the read actually fetches:
-- the streams of a subcolumn, the inputs of the default of a column a part lacks, and the columns `FINAL` merges by.

SET optimize_use_projections = 0, optimize_use_implicit_projections = 0;

DROP TABLE IF EXISTS estimate_subcolumn;
CREATE TABLE estimate_subcolumn (id UInt64, t Tuple(x FixedString(128), y UInt8))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO estimate_subcolumn SELECT number, (toFixedString('x', 128), toUInt8(1)) FROM numbers(1000);

SELECT 'subcolumn x', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT id, t.x FROM estimate_subcolumn);
SELECT 'subcolumn y', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT id, t.y FROM estimate_subcolumn);
SELECT 'whole tuple', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT id, t FROM estimate_subcolumn);

-- The part does not have `d`, so it is calculated from `t.x`.
ALTER TABLE estimate_subcolumn ADD COLUMN d UInt64 DEFAULT length(t.x);
SELECT 'default', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT id, d FROM estimate_subcolumn);

DROP TABLE estimate_subcolumn;

DROP TABLE IF EXISTS estimate_final;
CREATE TABLE estimate_final (id UInt64, ver UInt64, value UInt8)
ENGINE = ReplacingMergeTree(ver) ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO estimate_final SELECT number, number, number % 2 FROM numbers(1000);

SELECT 'without final', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT value FROM estimate_final);
SELECT 'final', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT value FROM estimate_final FINAL
    SETTINGS enable_vertical_final = 0, split_parts_ranges_into_intersecting_and_non_intersecting_final = 0);

DROP TABLE estimate_final;
