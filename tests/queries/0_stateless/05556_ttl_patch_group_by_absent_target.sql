-- A patch that moves the TTL input into the past forces the TTL step of the merge.
-- A GROUP BY SET target that no part stores must still get the rolled-up values.

SET allow_experimental_lightweight_update = 1;
SET mutations_sync = 2;

DROP TABLE IF EXISTS t_ttl_patch_rollup SYNC;

CREATE TABLE t_ttl_patch_rollup (k UInt64, x UInt64, v UInt64, d DateTime)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, enable_block_number_column = 1, enable_block_offset_column = 1,
         max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO t_ttl_patch_rollup SELECT number % 10, 1, 0, now() + INTERVAL 1 HOUR FROM numbers(100);

-- The rollup target is no longer stored in the part.
ALTER TABLE t_ttl_patch_rollup CLEAR COLUMN v IN PARTITION tuple();

-- A lightweight update of the TTL input is refused once a TTL depends on it, so the TTL is
-- added after the patch: the merge still carries a patch part and must recalculate the infos.
UPDATE t_ttl_patch_rollup SET d = now() - INTERVAL 2 DAY WHERE 1;

ALTER TABLE t_ttl_patch_rollup MODIFY TTL d + INTERVAL 1 DAY GROUP BY k SET v = sum(x);

OPTIMIZE TABLE t_ttl_patch_rollup FINAL;

SELECT count(), sum(v) FROM t_ttl_patch_rollup;
SELECT group_by_ttl_info.max > now() + INTERVAL 30 MINUTE
FROM system.parts
WHERE database = currentDatabase() AND table = 't_ttl_patch_rollup' AND active;

DROP TABLE t_ttl_patch_rollup;
