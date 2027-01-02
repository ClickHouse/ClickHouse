-- Checks the values of `column_modification_time` in `system.parts_columns`, which are filled by a
-- pre-pass over the columns of each part, run in parallel for parts with many columns. Guards against
-- entries being dropped or attributed to the wrong part or column, including when parts of the same
-- table have different column lists.

DROP TABLE IF EXISTS t_parts_columns_mtime_wide;
DROP TABLE IF EXISTS t_parts_columns_mtime_compact;
DROP TABLE IF EXISTS t_parts_columns_mtime_empty;
DROP TABLE IF EXISTS t_parts_columns_mtime_many;

-- `PARTITION BY k` gives one part per row, so a single INSERT produces many parts. One part per
-- partition also means nothing can be merged away, so the part count is deterministic.
-- `min_bytes_for_full_part_storage = 0` pins Full storage against the test harness randomizing it:
-- in Packed storage every column reports the part directory's mtime, so the per-column `stat` path
-- this test covers would not run at all.
CREATE TABLE t_parts_columns_mtime_wide (k UInt64, a UInt64, b UInt64, c String, d UInt64)
    ENGINE = MergeTree PARTITION BY k ORDER BY k
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

CREATE TABLE t_parts_columns_mtime_compact (k UInt64, a UInt64, b UInt64, c String, d UInt64)
    ENGINE = MergeTree PARTITION BY k ORDER BY k
    SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;

INSERT INTO t_parts_columns_mtime_wide SELECT number, number, number, toString(number), number FROM numbers(0, 40);

-- Separate the batches in time, and add a column between them so that the two groups of parts have
-- different column lists -- that is where positional indexing in the pre-pass can go wrong.
SELECT sleep(2) FORMAT Null;
ALTER TABLE t_parts_columns_mtime_wide ADD COLUMN e UInt64;

INSERT INTO t_parts_columns_mtime_wide SELECT number, number, number, toString(number), number, number FROM numbers(40, 40);
INSERT INTO t_parts_columns_mtime_compact SELECT number, number, number, toString(number), number FROM numbers(40);

-- Each part must have the expected format, otherwise the rest of the test proves nothing.
SELECT count() = 80, countIf(part_type = 'Wide') = 80
FROM system.parts WHERE database = currentDatabase() AND table = 't_parts_columns_mtime_wide' AND active;

SELECT count() = 40, countIf(part_type = 'Compact') = 40
FROM system.parts WHERE database = currentDatabase() AND table = 't_parts_columns_mtime_compact' AND active;

-- One row per (part, column), each with a non-null time, for both part formats.
-- 40 parts of 5 columns plus 40 parts of 6 columns.
SELECT count() = 440, countIf(column_modification_time IS NULL) = 0
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_parts_columns_mtime_wide' AND active;

SELECT count() = 200, countIf(column_modification_time IS NULL) = 0
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_parts_columns_mtime_compact' AND active;

-- Every part must report its own column positions exactly once, with no gaps: an entry dropped,
-- duplicated or shifted by the pre-pass would break this pairing.
SELECT count() = 80
FROM (
    SELECT name FROM system.parts_columns
    WHERE database = currentDatabase() AND table = 't_parts_columns_mtime_wide' AND active
    GROUP BY name
    HAVING arraySort(groupArray(column_position)) = range(1, count() + 1)
       AND countIf(column_modification_time IS NOT NULL) = count()
);

-- The parts really do have two different column counts, so the check above is meaningful.
SELECT uniqExact(n) = 2, min(n) = 5, max(n) = 6
FROM (
    SELECT name, count() AS n FROM system.parts_columns
    WHERE database = currentDatabase() AND table = 't_parts_columns_mtime_wide' AND active
    GROUP BY name
);

-- Every part's time must belong to the batch that actually wrote it. If the pre-pass attributed a
-- part's times to a different part, the two batches would overlap here.
SELECT maxIf(column_modification_time, toUInt64(partition) < 40) < minIf(column_modification_time, toUInt64(partition) >= 40)
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_parts_columns_mtime_wide' AND active;

-- Times must be sane -- within the lifetime of the test, not an exact clock comparison.
SELECT countIf(column_modification_time < (now() - toIntervalDay(1)) OR column_modification_time > (now() + toIntervalMinute(10))) = 0
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_parts_columns_mtime_wide' AND active;

-- The pre-pass is skipped entirely when `column_modification_time` is not selected. Read a different
-- per-column field to cover that path.
SELECT count() = 440, countIf(column_ttl_min IS NULL) = 440
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_parts_columns_mtime_wide' AND active;

-- A table with no parts must not trip the pre-pass either.
CREATE TABLE t_parts_columns_mtime_empty (k UInt64) ENGINE = MergeTree ORDER BY k;
SELECT count() = 0 FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_parts_columns_mtime_empty' AND column_modification_time IS NOT NULL;

-- A part with many columns has them split into chunks that are handled by several workers.
-- Only the column rewritten by the mutation gets a new data file; the others are hard-linked from the
-- source part and keep their time. Each time must be attributed to its own column across chunks.
-- The `_block_number` and `_block_offset` columns are pinned off against the test harness randomizing
-- them: the mutation would persist them as extra columns of the part with a fresh time.
-- The table is pinned to the local `default` storage policy: on object storage, creating a hard link
-- rewrites the metadata file of the unchanged columns too, so they would get the mutation's time (see
-- `CreateHardlinkOperation::execute` and the `no-object-storage` tag of 02806).
CREATE TABLE t_parts_columns_mtime_many (c1 UInt8, c2 UInt8, c3 UInt8, c4 UInt8, c5 UInt8, c6 UInt8, c7 UInt8, c8 UInt8, c9 UInt8, c10 UInt8, c11 UInt8, c12 UInt8, c13 UInt8, c14 UInt8, c15 UInt8, c16 UInt8, c17 UInt8, c18 UInt8, c19 UInt8, c20 UInt8, c21 UInt8, c22 UInt8, c23 UInt8, c24 UInt8, c25 UInt8, c26 UInt8, c27 UInt8, c28 UInt8, c29 UInt8, c30 UInt8, c31 UInt8, c32 UInt8, c33 UInt8, c34 UInt8, c35 UInt8, c36 UInt8, c37 UInt8, c38 UInt8, c39 UInt8, c40 UInt8, c41 UInt8, c42 UInt8, c43 UInt8, c44 UInt8, c45 UInt8, c46 UInt8, c47 UInt8, c48 UInt8, c49 UInt8, c50 UInt8, c51 UInt8, c52 UInt8, c53 UInt8, c54 UInt8, c55 UInt8, c56 UInt8, c57 UInt8, c58 UInt8, c59 UInt8, c60 UInt8, c61 UInt8, c62 UInt8, c63 UInt8, c64 UInt8, c65 UInt8, c66 UInt8, c67 UInt8, c68 UInt8, c69 UInt8, c70 UInt8, c71 UInt8, c72 UInt8, c73 UInt8, c74 UInt8, c75 UInt8, c76 UInt8, c77 UInt8, c78 UInt8, c79 UInt8, c80 UInt8, c81 UInt8, c82 UInt8, c83 UInt8, c84 UInt8, c85 UInt8, c86 UInt8, c87 UInt8, c88 UInt8, c89 UInt8, c90 UInt8, c91 UInt8, c92 UInt8, c93 UInt8, c94 UInt8, c95 UInt8, c96 UInt8, c97 UInt8, c98 UInt8, c99 UInt8, c100 UInt8, c101 UInt8, c102 UInt8, c103 UInt8, c104 UInt8, c105 UInt8, c106 UInt8, c107 UInt8, c108 UInt8, c109 UInt8, c110 UInt8, c111 UInt8, c112 UInt8, c113 UInt8, c114 UInt8, c115 UInt8, c116 UInt8, c117 UInt8, c118 UInt8, c119 UInt8, c120 UInt8, c121 UInt8, c122 UInt8, c123 UInt8, c124 UInt8, c125 UInt8, c126 UInt8, c127 UInt8, c128 UInt8, c129 UInt8, c130 UInt8, c131 UInt8, c132 UInt8, c133 UInt8, c134 UInt8, c135 UInt8, c136 UInt8, c137 UInt8, c138 UInt8, c139 UInt8, c140 UInt8, c141 UInt8, c142 UInt8, c143 UInt8, c144 UInt8, c145 UInt8, c146 UInt8, c147 UInt8, c148 UInt8, c149 UInt8, c150 UInt8)
    ENGINE = MergeTree ORDER BY tuple()
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
        enable_block_number_column = 0, enable_block_offset_column = 0, storage_policy = 'default';

INSERT INTO t_parts_columns_mtime_many SELECT number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number, number FROM numbers(10);
SELECT sleep(2) FORMAT Null;
ALTER TABLE t_parts_columns_mtime_many UPDATE c120 = 1 WHERE 1 SETTINGS mutations_sync = 2;

SELECT count() = 150, countIf(column_modification_time IS NULL) = 0, arraySort(groupArray(column_position)) = range(1, 151)
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_parts_columns_mtime_many' AND active;

SELECT maxIf(column_modification_time, column != 'c120') < anyIf(column_modification_time, column = 'c120')
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_parts_columns_mtime_many' AND active;

DROP TABLE t_parts_columns_mtime_wide;
DROP TABLE t_parts_columns_mtime_compact;
DROP TABLE t_parts_columns_mtime_empty;
DROP TABLE t_parts_columns_mtime_many;
