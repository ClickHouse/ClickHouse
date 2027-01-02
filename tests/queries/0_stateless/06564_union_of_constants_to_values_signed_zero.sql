-- A chain of `UNION` of constants that is replaced by the `values` table function is written back as the chain
-- into the query sent to a shard. Two columns of constants that differ only by the sign of zero must keep their constants.

SET enable_analyzer = 1;

SELECT 1 / a, 1 / b
FROM remote('127.0.0.1', numbers(1))
CROSS JOIN
(
    SELECT 0. AS a, -0. AS b
    UNION ALL SELECT 0., -0.
    UNION ALL SELECT 0., -0.
)
SETTINGS optimize_min_union_of_constants_chain_length = 3, prefer_localhost_replica = 0;

SELECT '-- default threshold, compound literals';

SELECT 1 / a, 1 / b, 1 / c[1], 1 / d[1], 1 / e.1, 1 / f.1
FROM remote('127.0.0.1', numbers(1))
CROSS JOIN
(
    SELECT 0. AS a, -0. AS b, [0.] AS c, [-0.] AS d, (0., 1) AS e, (-0., 1) AS f UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1) UNION ALL SELECT 0., -0., [0.], [-0.], (0., 1), (-0., 1)
)
LIMIT 2
SETTINGS prefer_localhost_replica = 0;

SELECT '-- query text';

EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 / a, 1 / b FROM (SELECT 0. AS a, -0. AS b UNION ALL SELECT 0., -0. UNION ALL SELECT 0., -0.)
SETTINGS optimize_min_union_of_constants_chain_length = 3;
