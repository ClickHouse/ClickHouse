-- Tags: no-random-merge-tree-settings

-- A stripe of a Compact part must not exceed `compact_parts_max_bytes_to_buffer` when each of its granules fits, also
-- for `AggregateFunction` states of different sizes: `ColumnAggregateFunction::byteSizeAt` is the same for every row,
-- so the size of a granule is estimated from the serialized size of its own states.

DROP TABLE IF EXISTS t_stripe_bytes_agg;

CREATE TABLE t_stripe_bytes_agg (id UInt64, s AggregateFunction(groupArray, UInt64), z UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1, min_bytes_for_wide_part = '1Gi',
    compact_parts_max_bytes_to_buffer = 65536, compact_parts_max_granules_to_buffer = 128,
    compress_per_column_in_compact_parts = 1, ratio_of_defaults_for_sparse_serialization = 1;

INSERT INTO t_stripe_bytes_agg SELECT number,
    arrayReduce('groupArrayState', range(toUInt64(if(number < 2, 5120, 0)))),
    number
FROM numbers(128);

-- The granules of the first stripe: the column `id` of these granules precedes the column `s` of the first granule.
-- The two big states do not fit into one stripe together, so the first stripe has only the first granule.
SELECT count(), sumIf(40960, mark_number < 2)
FROM mergeTreeIndex(currentDatabase(), t_stripe_bytes_agg, with_marks = true)
WHERE id.mark.1 <
    (SELECT s.mark.1 FROM mergeTreeIndex(currentDatabase(), t_stripe_bytes_agg, with_marks = true)
     WHERE mark_number = 0);

SELECT count(), sum(length(finalizeAggregation(s))), sum(z) FROM t_stripe_bytes_agg;

DROP TABLE t_stripe_bytes_agg;
