-- The fast `MATERIALIZE TTL` path (a constant shift of the rows TTL) clones the part and only keeps the
-- projections it already has. A part with a deferred commit-order projection must take the regular
-- path, which builds the projection.

SET mutations_sync = 2;

DROP TABLE IF EXISTS t_ttl_shift_projection;

CREATE TABLE t_ttl_shift_projection
(
    k UInt64,
    ts DateTime('UTC'),
    payload String,
    PROJECTION p
    (
        SELECT *, _block_number, _block_offset
        ORDER BY _block_number, _block_offset
    )
)
ENGINE = MergeTree ORDER BY k
TTL ts + INTERVAL 365 DAY
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000,
         min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1,
         allow_commit_order_projection = 1, materialize_projections_on_insert = 1,
         materialize_ttl_recalculate_only = 1;

SYSTEM STOP TTL MERGES t_ttl_shift_projection;
INSERT INTO t_ttl_shift_projection VALUES (1, '2100-01-01', 'a');

ALTER TABLE t_ttl_shift_projection MODIFY TTL ts + INTERVAL 366 DAY;

SELECT count() FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_ttl_shift_projection' AND name = 'p' AND active;
SELECT k, payload FROM mergeTreeProjection(currentDatabase(), 't_ttl_shift_projection', 'p') ORDER BY k;

DROP TABLE t_ttl_shift_projection;
