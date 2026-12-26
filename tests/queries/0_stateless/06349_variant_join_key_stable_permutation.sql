-- A Variant column used as a JOIN key with the partial_merge algorithm. With read-in-order kept
-- through the join, MergeJoin probes the left block without reordering it and sorts only a copy of
-- the key column (MergeJoin::matchInOrder -> stableGetPermutation), so the result must still pair
-- each left row with the right row that holds the same variant. Native Variant comparison -- same
-- variant compares by value, different variants compare by type name -- is documented in
-- docs/reference/data-types/variant.mdx, "Comparing values of Variant type".
--
-- Every setting that selects this plan is pinned, because the stateless runner randomizes them:
--   query_plan_read_in_order_through_join = 'force' -- traverse the join; `force` also covers the
--     INNER queries, which otherwise need a virtual row from every part of the left table
--   optimize_read_in_order = 1                      -- the ORDER BY must become a read in order
--   join_algorithm = 'partial_merge'                -- MergeJoin, not a hash join
--   query_plan_join_swap_table = 'false'            -- the left table must stay the probe side
--   query_plan_optimize_join_order_limit = 0        -- no join reordering
--   query_plan_join_shard_by_pk_ranges = 0          -- the plain, unsharded merge join
--   query_plan_convert_outer_join_to_inner_join = 0 -- the LEFT join must stay LEFT
--   enable_join_runtime_filters = 0                 -- no extra filter above the read

DROP TABLE IF EXISTS variant_join_left;
DROP TABLE IF EXISTS variant_join_right;

CREATE TABLE variant_join_left (id UInt64, v Variant(UInt64, String)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE variant_join_right (v Variant(UInt64, String), tag String) ENGINE = MergeTree ORDER BY tuple();

-- `v` is deliberately not in Variant order, so the join key really has to be sorted.
INSERT INTO variant_join_left VALUES (1, 'z'), (2, 3), (3, 'a'), (4, 1), (5, 'm'), (6, 2), (7, '1');
INSERT INTO variant_join_right VALUES ('z', 'str_z'), (3, 'num_3'), ('a', 'str_a'), (1, 'num_1'), ('1', 'str_1');

-- Every matching pair, including the two rows that hold 1 and '1': they are different variants,
-- so UInt64 1 matches num_1 and String '1' matches str_1.
SELECT id, l.v AS value, variantType(l.v) AS variant, r.tag
FROM variant_join_left AS l
JOIN variant_join_right AS r ON l.v = r.v
ORDER BY id
SETTINGS join_algorithm = 'partial_merge', join_use_nulls = 0, max_threads = 1, max_block_size = 65505,
    optimize_read_in_order = 1, query_plan_read_in_order_through_join = 'force',
    query_plan_join_swap_table = 'false', query_plan_optimize_join_order_limit = 0,
    query_plan_join_shard_by_pk_ranges = 0, query_plan_convert_outer_join_to_inner_join = 0,
    enable_join_runtime_filters = 0;

SELECT count()
FROM variant_join_left AS l
JOIN variant_join_right AS r ON l.v = r.v
SETTINGS join_algorithm = 'partial_merge', join_use_nulls = 0, max_threads = 1, max_block_size = 65505,
    optimize_read_in_order = 1, query_plan_read_in_order_through_join = 'force',
    query_plan_join_swap_table = 'false', query_plan_optimize_join_order_limit = 0,
    query_plan_join_shard_by_pk_ranges = 0, query_plan_convert_outer_join_to_inner_join = 0,
    enable_join_runtime_filters = 0;

-- The same join as LEFT: the two left rows with no partner ('m' and 2) are kept. A LEFT ALL join
-- keeps every left row, so this query stays in order through the join with no virtual rows.
SELECT id, variantType(l.v) AS variant, if(r.tag = '', 'no match', r.tag) AS tag
FROM variant_join_left AS l
LEFT JOIN variant_join_right AS r ON l.v = r.v
ORDER BY id
SETTINGS join_algorithm = 'partial_merge', join_use_nulls = 0, max_threads = 1, max_block_size = 65505,
    optimize_read_in_order = 1, query_plan_read_in_order_through_join = 'force',
    query_plan_join_swap_table = 'false', query_plan_optimize_join_order_limit = 0,
    query_plan_join_shard_by_pk_ranges = 0, query_plan_convert_outer_join_to_inner_join = 0,
    enable_join_runtime_filters = 0;

DROP TABLE variant_join_left;
DROP TABLE variant_join_right;
