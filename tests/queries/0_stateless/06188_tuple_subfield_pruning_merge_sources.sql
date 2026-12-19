-- A merge must not prune a named-`Tuple` subfield that every source part has pruned when the merge
-- itself produces non-default values for it: a lightweight update applied on merge, or a due
-- `TTL ... GROUP BY ... SET` assignment.

SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_tsp_patch;

CREATE TABLE t_tsp_patch (id UInt64, x Tuple(a UInt64, b UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 1;

INSERT INTO t_tsp_patch VALUES (1, (10, 0)), (2, (20, 0));
UPDATE t_tsp_patch SET x = tuple(x.a, 99) WHERE id = 1;
SELECT 'patch before', id, x FROM t_tsp_patch ORDER BY id;
OPTIMIZE TABLE t_tsp_patch FINAL;
SELECT 'patch after', id, x FROM t_tsp_patch ORDER BY id;

DROP TABLE t_tsp_patch;

DROP TABLE IF EXISTS t_tsp_ttl;

CREATE TABLE t_tsp_ttl (id UInt64, d DateTime, x Tuple(a UInt64, b UInt64))
ENGINE = MergeTree ORDER BY id
TTL d + INTERVAL 1 DAY GROUP BY id SET x = tuple(max(x.a), sum(x.a))
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    enable_vertical_merge_algorithm = 0;

-- Keep a background TTL merge from applying the `GROUP BY` before the first `SELECT`.
SYSTEM STOP MERGES t_tsp_ttl;
INSERT INTO t_tsp_ttl VALUES (1, '2000-01-01', (10, 0));
SELECT 'ttl before', x FROM t_tsp_ttl;
SYSTEM START MERGES t_tsp_ttl;
OPTIMIZE TABLE t_tsp_ttl FINAL;
SELECT 'ttl after', x FROM t_tsp_ttl;

DROP TABLE t_tsp_ttl;
