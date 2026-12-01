-- The memory-derived merge width cap is set automatically, so it may fall below a configured
-- `min_parts_to_merge_at_once`. The minimum must then be lowered to the cap; otherwise no merge
-- could ever be selected and the number of parts would grow until inserts are rejected.
--
-- An absurdly large `merge_memory_estimate_per_source_part_column` lowers the cap to its floor of two
-- parts, below `min_parts_to_merge_at_once = 4`. `merge_selector_base = 1000` keeps background merges
-- away from the parts, so `OPTIMIZE` merges them synchronously.

DROP TABLE IF EXISTS t_merge_width_min_parts;

CREATE TABLE t_merge_width_min_parts (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS merge_memory_estimate_per_source_part_column = 1000000000000,
    min_parts_to_merge_at_once = 4,
    merge_selector_enable_heuristic_to_lower_max_parts_to_merge_at_once = 0,
    merge_selector_algorithm = 'Simple',
    merge_selector_base = 1000;

SYSTEM STOP MERGES t_merge_width_min_parts;
INSERT INTO t_merge_width_min_parts SELECT number, number FROM numbers(6)
SETTINGS max_block_size = 1, max_threads = 1, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SYSTEM START MERGES t_merge_width_min_parts;

SELECT 'before', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_merge_width_min_parts' AND active;

SET optimize_throw_if_noop = 1;

OPTIMIZE TABLE t_merge_width_min_parts;
SELECT 'capped', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_merge_width_min_parts' AND active;

SELECT sum(k), sum(v), count() FROM t_merge_width_min_parts;

DROP TABLE t_merge_width_min_parts;
