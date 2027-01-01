SET enable_analyzer = 1;
SET group_by_use_nulls = 0;

CREATE TABLE t_array_join_rollup (arr Array(UInt8)) ENGINE = Memory;
INSERT INTO t_array_join_rollup VALUES ([1, 2]);

-- the total must read the grouping key instead of evaluating the subquery again.
SELECT 1 IN (SELECT a FROM t_array_join_rollup ARRAY JOIN arr AS a) AS k, count()
FROM numbers(2)
GROUP BY k WITH ROLLUP
ORDER BY k;

-- both copies of the union need the same names, including a nested set.
SELECT 1 IN
(
    SELECT a FROM t_array_join_rollup ARRAY JOIN arr AS a
    WHERE a IN (SELECT b FROM t_array_join_rollup ARRAY JOIN arr AS b)
    UNION ALL
    SELECT toUInt8(3)
) AS k, grouping(k), count()
FROM numbers(2)
GROUP BY k WITH ROLLUP
ORDER BY grouping(k);

-- different sets must stay distinct, as must the two expressions of the outer array join.
SELECT x, y, x IN (SELECT a FROM t_array_join_rollup ARRAY JOIN arr AS a),
    y IN (SELECT a FROM t_array_join_rollup ARRAY JOIN arr AS a WHERE a = 1)
FROM t_array_join_rollup
ARRAY JOIN arr AS x, arrayReverse(arr) AS y
ORDER BY x;

-- the same constant in different clauses must not make two sets identical.
SELECT 0 IN (SELECT a FROM system.one ARRAY JOIN [0, 1] AS a ORDER BY a LIMIT 1),
       0 IN (SELECT a FROM system.one ARRAY JOIN [0, 1] AS a ORDER BY a OFFSET 1);

SELECT 1 GLOBAL IN (SELECT a FROM t_array_join_rollup ARRAY JOIN arr AS a) AS k, count()
FROM numbers(2)
GROUP BY k WITH CUBE
ORDER BY k NULLS LAST
SETTINGS group_by_use_nulls = 1;

DROP TABLE t_array_join_rollup;
