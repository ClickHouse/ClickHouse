-- `legacy_array_join_function_nondeterministic_evaluation` gives the results of the old `arrayJoin` function
SET query_plan_merge_filters = 1, query_plan_lower_array_join_function = 1;
SET legacy_array_join_function_nondeterministic_evaluation = 1;

-- a non-deterministic lambda inside a lambda: one draw per source row
SELECT number, uniqExact(r) FROM (SELECT number, arrayJoin([1, 2, 3]) AS e, arrayMap(y -> arrayMap(i -> rand64(i), [y])[1], [number])[1] AS r FROM numbers(2)) GROUP BY number ORDER BY number;

-- a random condition after the `arrayJoin` condition: one draw per element
SELECT DISTINCT c FROM (SELECT number, count() AS c FROM numbers(1000) WHERE arrayJoin([1, 2, 3]) > 0 AND randUniform(0, 1) < 0.5 GROUP BY number) ORDER BY c;

-- a random condition before the `arrayJoin` condition: one draw per source row
SELECT DISTINCT c FROM (SELECT number, count() AS c FROM numbers(1000) WHERE randUniform(0, 1) < 0.5 AND arrayJoin([1, 2, 3]) > 0 GROUP BY number) ORDER BY c;

-- a random column of a subquery: one draw per element
SELECT DISTINCT c FROM (SELECT number, count() AS c FROM (SELECT number, randUniform(0, 1) < 0.5 AS keep FROM numbers(1000)) WHERE arrayJoin([1, 2, 3]) > 0 AND keep GROUP BY number) ORDER BY c;
SELECT number, uniqExact(r) FROM (SELECT number, rand64() AS r FROM numbers(2)) WHERE arrayJoin([1, 2, 3]) > 0 GROUP BY number ORDER BY number;

-- the next step gets the whole expansion of a block
SELECT max(blockSize()) FROM (SELECT arrayJoin(range(10)) FROM numbers(100)) SETTINGS max_block_size = 10;
