-- MergeTree marks can be compressed into their in-memory representation while
-- the mark file is read, one 256-mark block at a time, instead of materializing
-- the whole plain marks array first. Setting `use_streaming_marks_compression`,
-- documented in src/Core/Settings.cpp: "When loading marks for MergeTree parts,
-- compress them into the in-memory representation one block at a time
-- (streaming) instead of materializing the full plain marks array first."
-- The streaming builder carries marks over from one call to the next and
-- flushes on every full block, so it must end up with exactly the same marks
-- as the default builder, and a read that seeks with those marks must return
-- the same rows. Both mark layouts are covered: adaptive granularity, where
-- the loader hands over one mark per granule, and constant granularity, where
-- it hands over whole blocks.

DROP TABLE IF EXISTS t_marks_adaptive;
DROP TABLE IF EXISTS t_marks_constant;
DROP TABLE IF EXISTS t_marks_reference;

-- index_granularity_bytes > 0 gives adaptive marks, 0 constant granularity.
-- prewarm_mark_cache = 0 keeps the mark cache cold, so the marks are read here.
CREATE TABLE t_marks_adaptive (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 1, index_granularity_bytes = 10485760,
    min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0,
    prewarm_mark_cache = 0, ratio_of_defaults_for_sparse_serialization = 1;

CREATE TABLE t_marks_constant (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 1, index_granularity_bytes = 0,
    min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0,
    prewarm_mark_cache = 0, ratio_of_defaults_for_sparse_serialization = 1;

-- 300 granules of one row each: 301 marks per stream with adaptive granularity
-- and 300 with constant granularity, so both cross a full 256-mark block.
INSERT INTO t_marks_adaptive SELECT number, number * 2 FROM numbers(300);
INSERT INTO t_marks_constant SELECT number, number * 2 FROM numbers(300);

CREATE TABLE t_marks_reference (layout String, n UInt64,
    ma Tuple(Nullable(UInt64), Nullable(UInt64)),
    mb Tuple(Nullable(UInt64), Nullable(UInt64))) ENGINE = Memory;

-- mergeTreeIndex does not put the marks it reads into the mark cache, so this
-- reference read does not hide the streaming read below from the mark loader.
INSERT INTO t_marks_reference
SELECT 'adaptive', mark_number, `a.mark`, `b.mark`
FROM mergeTreeIndex(currentDatabase(), t_marks_adaptive, with_marks = 1)
SETTINGS use_streaming_marks_compression = 0;

INSERT INTO t_marks_reference
SELECT 'constant', mark_number, `a.mark`, `b.mark`
FROM mergeTreeIndex(currentDatabase(), t_marks_constant, with_marks = 1)
SETTINGS use_streaming_marks_compression = 0;

-- Every mark read with the streaming builder equals the one read without it:
-- 2 x 301 and 2 x 300 rows collapse to 301 and 300 distinct marks.
SELECT 'adaptive marks', count(), uniqExact(n, ma, mb)
FROM
(
    SELECT mark_number AS n, `a.mark` AS ma, `b.mark` AS mb
    FROM mergeTreeIndex(currentDatabase(), t_marks_adaptive, with_marks = 1)
    UNION ALL
    SELECT n, ma, mb FROM t_marks_reference WHERE layout = 'adaptive'
)
SETTINGS use_streaming_marks_compression = 1;

SELECT 'constant marks', count(), uniqExact(n, ma, mb)
FROM
(
    SELECT mark_number AS n, `a.mark` AS ma, `b.mark` AS mb
    FROM mergeTreeIndex(currentDatabase(), t_marks_constant, with_marks = 1)
    UNION ALL
    SELECT n, ma, mb FROM t_marks_reference WHERE layout = 'constant'
)
SETTINGS use_streaming_marks_compression = 1;

-- Reading only some of the granules seeks with the marks the streaming builder
-- produced, and must return exactly the rows of those granules.
SELECT 'adaptive rows', count(), sum(a), sum(b) FROM t_marks_adaptive
WHERE a >= 100 AND a < 200 SETTINGS use_streaming_marks_compression = 1;

SELECT 'constant rows', count(), sum(a), sum(b) FROM t_marks_constant
WHERE a >= 100 AND a < 200 SETTINGS use_streaming_marks_compression = 1;

DROP TABLE t_marks_reference;
DROP TABLE t_marks_constant;
DROP TABLE t_marks_adaptive;
