-- `use_streaming_marks_compression`, documented in src/Core/Settings.cpp, makes
-- the mark loader "compress them into the in-memory representation one block at
-- a time (streaming) instead of materializing the full plain marks array first".
-- The streaming builder only runs while the loader itself reads the mark file.
-- A compressed mark file small enough to be kept as it is (at most 4 bytes per
-- mark) is never read into marks at all: it stays in memory and single blocks of
-- it are decoded on demand. `compress_marks = 0` is therefore what puts the
-- loader on the reading path, for both mark layouts: constant granularity
-- (`index_granularity_bytes = 0`), where the loader hands whole blocks of up to
-- 256 marks to the builder, and adaptive granularity, where it hands over the
-- marks of one granule at a time.
-- The builder keeps marks that do not fill a block pending until the next call,
-- so it must end up with the same marks as the plain array it replaces. A mark
-- it got wrong would make the reader seek to the wrong offset, which is why the
-- rows of a range of granules in the middle of the part are the assertion.

DROP TABLE IF EXISTS t_plain_marks_fixed;
DROP TABLE IF EXISTS t_plain_marks_adaptive;

-- Only a Wide part can have the constant (non-adaptive) mark layout, hence
-- `min_bytes_for_wide_part = 0`. `prewarm_mark_cache = 0` keeps the mark cache
-- cold, so the SELECTs below are what loads the marks.
CREATE TABLE t_plain_marks_fixed (id UInt64, mul UInt64, txt String)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, index_granularity_bytes = 0, compress_marks = 0,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    prewarm_mark_cache = 0, ratio_of_defaults_for_sparse_serialization = 1;

CREATE TABLE t_plain_marks_adaptive (id UInt64, mul UInt64, txt String)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, index_granularity_bytes = 8388608, compress_marks = 0,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    prewarm_mark_cache = 0, ratio_of_defaults_for_sparse_serialization = 1,
    use_const_adaptive_granularity = 0, enable_index_granularity_compression = 0;

-- 2500 rows in granules of 4 rows give 625 marks per stream with the constant
-- layout and 626 with the adaptive one, so the builder fills two whole blocks
-- of 256 marks and keeps the rest pending until the mark file ends. `txt` grows
-- from one to four characters, so the mark offsets do not grow uniformly.
INSERT INTO t_plain_marks_fixed SELECT number, number * 3, toString(number) FROM numbers(2500);
INSERT INTO t_plain_marks_adaptive SELECT number, number * 3, toString(number) FROM numbers(2500);

-- The ids 1000 to 1999 are 250 whole granules in the middle of the part; every
-- one of their rows has four characters in `txt`.
SELECT 'fixed', count(), sum(id), sum(mul), sum(length(txt)) FROM t_plain_marks_fixed
WHERE id >= 1000 AND id < 2000 SETTINGS use_streaming_marks_compression = 1;

SELECT 'adaptive', count(), sum(id), sum(mul), sum(length(txt)) FROM t_plain_marks_adaptive
WHERE id >= 1000 AND id < 2000 SETTINGS use_streaming_marks_compression = 1;

DROP TABLE t_plain_marks_fixed;
DROP TABLE t_plain_marks_adaptive;
