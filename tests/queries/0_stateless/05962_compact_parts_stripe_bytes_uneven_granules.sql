-- Tags: no-random-merge-tree-settings

-- A stripe of a Compact part must not exceed `compact_parts_max_bytes_to_buffer` when each of its granules fits:
-- the sizes of the granules are estimated from their own rows, not from the average row of the block, which is
-- diluted by the small rows that follow a few big ones.

DROP TABLE IF EXISTS t_stripe_bytes;

CREATE TABLE t_stripe_bytes (id UInt64, payload String) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1, min_bytes_for_wide_part = '1Gi',
    ratio_of_defaults_for_sparse_serialization = 1,
    compact_parts_max_bytes_to_buffer = 65536, compact_parts_max_granules_to_buffer = 128;

INSERT INTO t_stripe_bytes SELECT number, if(number < 2, repeat('x', 40960), '') FROM numbers(128);

-- The granules of the first stripe: the column `id` of these granules precedes the column `payload` of the first granule.
-- The two big granules do not fit into one stripe together, so the first stripe has only the first granule.
SELECT count(), sumIf(40960, mark_number < 2)
FROM mergeTreeIndex(currentDatabase(), t_stripe_bytes, with_marks = true)
WHERE id.mark.1 <
    (SELECT payload.mark.1 FROM mergeTreeIndex(currentDatabase(), t_stripe_bytes, with_marks = true)
     WHERE mark_number = 0);

SELECT count(), sum(length(payload)) FROM t_stripe_bytes;

DROP TABLE t_stripe_bytes;
