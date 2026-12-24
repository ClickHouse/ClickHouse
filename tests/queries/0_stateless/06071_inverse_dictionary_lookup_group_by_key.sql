-- Tags: no-replicated-database, no-parallel-replicas
-- no-replicated-database, no-parallel-replicas: the dictionary is not created there

-- a comparison of a dictGet group by key reads the key after aggregation, not the dictionary key

SET optimize_inverse_dictionary_lookup = 1;

DROP DICTIONARY IF EXISTS dict;
CREATE DICTIONARY dict (id UInt64, name String) PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY 'SELECT number AS id, [''a'', ''b'', ''c''][number % 3 + 1] AS name FROM numbers(6)'))
LAYOUT(FLAT()) LIFETIME(0);

SELECT dictGet(dict, 'name', number) AS v, v = 'b', count() FROM numbers(6) GROUP BY v HAVING v IN ('a', 'b') ORDER BY v;
SELECT count() FROM (SELECT dictGet(dict, 'name', number) AS v, number FROM numbers(6) GROUP BY ROLLUP(v, number) HAVING v = 'b');

-- before aggregation the rewrite still applies, also for an alias that having uses too
SELECT count() FROM (EXPLAIN QUERY TREE run_passes = 1 SELECT dictGet(dict, 'name', number) AS v, v = 'b' AS p, count() FROM numbers(6) WHERE p GROUP BY v HAVING p)
WHERE explain LIKE '%function_name: in,%';

DROP DICTIONARY dict;
