-- A non-deterministic expression used in two clauses has one value per row, also when the first clause executes it lazily.

SET short_circuit_function_evaluation = 'enable';

SELECT 'WHERE -> SELECT', countIf(s[1] != number)
FROM (SELECT number, arrayShuffle([number, number + 1, number + 2]) AS s FROM numbers(1000) WHERE number != 7 AND s[1] = number);

SELECT 'Lambda', countIf(m[1] != number)
FROM (SELECT number, arrayMap(x -> arrayShuffle([x, x + 1])[1], [number]) AS m FROM numbers(1000) WHERE number != 7 AND m[1] = number);

SELECT 'HAVING -> SELECT', countIf(s[1] != number)
FROM (SELECT number, arrayShuffle([sum(number), sum(number) + 1]) AS s FROM numbers(1000) GROUP BY number HAVING number != 7 AND s[1] = number);

SELECT 'WHERE -> GROUP BY', countIf(g != number)
FROM (SELECT number, arrayShuffle([number, number + 1])[1] AS g FROM numbers(1000) WHERE number != 7 AND g = number GROUP BY number, g);

SELECT 'force_enable', countIf(r != 0)
FROM (SELECT number, rand() % 2 AS r FROM numbers(1000) WHERE number != 7 AND r = 0)
SETTINGS short_circuit_function_evaluation = 'force_enable';

SELECT 'Guarded division over a random value', countIf(s = 0)
FROM (SELECT number, if(number != 0, intDiv(rand() % 100, number), 0) AS s FROM numbers(1000) WHERE if(number != 0, intDiv(rand() % 100, number) > 0, 0));

SELECT 'Guarded division over a lazily executed random value', countIf(s < 1)
FROM (SELECT number, if(number != 0, intDiv(arrayShuffle([100, number])[1], number), 0) AS s FROM numbers(1000) WHERE if(number != 0, intDiv(arrayShuffle([100, number])[1], number) >= 1, 0));

SELECT 'Guarded stateful function', count(), sum(v)
FROM (SELECT timeSeriesThrowDuplicateSeriesIf(number >= 10, toUInt64(0)) AS v FROM numbers(1000) WHERE number < 10 AND v = 0);

SELECT 'Guarded function with side effects', count(), sum(v)
FROM (SELECT if(number < 10, sleepEachRow(0.001), 1) AS v FROM numbers(1000) WHERE if(number < 10, sleepEachRow(0.001) = 0, 0))
SETTINGS function_sleep_max_microseconds_per_block = 100000;

SELECT 'Guarded lambda with side effects', count(), sum(v)
FROM (SELECT if(number < 10, arraySum(x -> sleepEachRow(0.001) + x, [number]), 1) AS v FROM numbers(1000)
      WHERE if(number < 10, arraySum(x -> sleepEachRow(0.001) + x, [number]) < 100, 0))
SETTINGS function_sleep_max_microseconds_per_block = 100000;

DROP TABLE IF EXISTS t_sc_random_mut;
CREATE TABLE t_sc_random_mut (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_sc_random_mut SELECT number, 0, 1000000 FROM numbers(1000);
ALTER TABLE t_sc_random_mut
    UPDATE b = b + 1 WHERE 1,
    DELETE WHERE if(a != 7, arrayShuffle([a, a + 1])[1] != a, 1),
    UPDATE c = arrayShuffle([a, a + 1])[1] WHERE 1
SETTINGS mutations_sync = 2, allow_nondeterministic_mutations = 1;
SELECT 'Mutation', countIf(c != a) FROM t_sc_random_mut;
DROP TABLE t_sc_random_mut;
