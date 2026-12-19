-- Tags: no-replicated-database, no-parallel-replicas
-- no-replicated-database, no-parallel-replicas: the dictionary is not created there

-- an element of a dictGet tuple group by key reads the key after aggregation, not the dictionary key

SET optimize_dictget_tuple_element = 1;

DROP DICTIONARY IF EXISTS dict;
CREATE DICTIONARY dict (id UInt64, a String, b UInt64) PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY 'SELECT number AS id, [''zero'', ''one'', ''two''][number + 1] AS a, 100 + number AS b FROM numbers(3)'))
LAYOUT(FLAT()) LIFETIME(0);

SELECT dictGet(dict, ('a', 'b'), number) AS k, k.1, count() FROM numbers(3) GROUP BY k WITH ROLLUP HAVING k.1 = 'one';
SELECT arraySort(groupArray(e)) FROM (SELECT number, dictGet(dict, ('a', 'b'), number) AS k, k.2 AS e FROM numbers(3) GROUP BY number, k WITH ROLLUP);

-- before aggregation the rewrite still applies
SELECT count() FROM (EXPLAIN QUERY TREE run_passes = 1 SELECT dictGet(dict, ('a', 'b'), number) AS k, count() FROM numbers(3) WHERE k.1 = 'one' GROUP BY k WITH ROLLUP HAVING k.1 = 'one')
WHERE explain LIKE '%function_name: tupleElement,%';

DROP DICTIONARY dict;
