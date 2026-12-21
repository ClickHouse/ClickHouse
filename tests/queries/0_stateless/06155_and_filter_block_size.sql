SET max_threads = 1, max_block_size = 100, enable_parallel_replicas = 0;
SET group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0;

CREATE TABLE and_filter_block_size (k UInt64) ENGINE = Memory;
INSERT INTO and_filter_block_size SELECT number % 10 FROM numbers(100);

SET query_plan_filter_push_down = 0, query_plan_merge_filters = 1, short_circuit_function_evaluation = 'disable';

SELECT k, count()
FROM and_filter_block_size
GROUP BY k
HAVING k = 0 AND blockSize() > 1;

-- A lambda is as block-dependent as its body.
SELECT k, count()
FROM and_filter_block_size
GROUP BY k
HAVING k = 0 AND arrayExists(x -> blockSize() > x, [1]);

-- The second argument of `arrayPartialShuffle` is a limit. Only the third supplies a seed.
SELECT count() > 0
FROM
(
    EXPLAIN actions = 1, pretty = 0, compact = 1
    SELECT k FROM and_filter_block_size
    WHERE k = 0 AND arrayPartialShuffle([k, k + 1, k + 2], 2)[1] < 10
)
WHERE explain LIKE '%AND column:%';

SELECT count() > 0
FROM
(
    EXPLAIN actions = 1, pretty = 0, compact = 1
    SELECT k FROM and_filter_block_size
    WHERE k = 0 AND arrayPartialShuffle([k, k + 1, k + 2], 2, 42)[1] < 10
)
WHERE explain LIKE '%AND column:%';

-- A function of a `Dynamic` argument is wrapped into an adaptor, which keeps the property.
SELECT count() > 0
FROM
(
    EXPLAIN actions = 1, pretty = 0, compact = 1
    SELECT k FROM and_filter_block_size
    WHERE k = 0 AND length(arrayShuffle([k, k + 1]::Dynamic, 42)::Array(UInt64)) < 10
)
WHERE explain LIKE '%AND column:%';

DROP TABLE and_filter_block_size;
