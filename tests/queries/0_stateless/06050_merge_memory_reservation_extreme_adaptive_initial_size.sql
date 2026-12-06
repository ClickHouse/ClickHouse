-- Tags: no-random-merge-tree-settings
-- The merge memory estimate must not overflow with an extreme `adaptive_write_buffer_initial_size`:
-- the writer clamps the initial buffer to the block size, and so does the estimate.

DROP TABLE IF EXISTS t_extreme_adaptive_initial;

CREATE TABLE t_extreme_adaptive_initial (x UInt64, s String, t Tuple(a UInt64, b String))
    ENGINE = MergeTree ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
        min_columns_to_activate_adaptive_write_buffer = 1,
        adaptive_write_buffer_initial_size = 9223372036854775807;

SYSTEM STOP MERGES t_extreme_adaptive_initial;
INSERT INTO t_extreme_adaptive_initial SELECT number, toString(number), (number, toString(number)) FROM numbers(1000);
INSERT INTO t_extreme_adaptive_initial SELECT number + 1000, toString(number), (number, toString(number)) FROM numbers(1000);
INSERT INTO t_extreme_adaptive_initial SELECT number + 2000, toString(number), (number, toString(number)) FROM numbers(1000);
SYSTEM START MERGES t_extreme_adaptive_initial;

OPTIMIZE TABLE t_extreme_adaptive_initial FINAL;

SELECT count(), sum(x), count(DISTINCT s), sum(t.a) FROM t_extreme_adaptive_initial;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_extreme_adaptive_initial' AND active;

DROP TABLE t_extreme_adaptive_initial;
