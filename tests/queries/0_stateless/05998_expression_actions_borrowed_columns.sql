-- Columns that are needed after a function: passed once, passed twice, and to lazily executed functions.

SELECT x, x + x AS a, plus(x, 1) AS b, x * 2 AS c, x AS d FROM (SELECT number AS x FROM numbers(5)) ORDER BY x;

SELECT x, x, x * 2, x FROM (SELECT number AS x FROM numbers(3)) ORDER BY x;

SELECT concat(s, s), s, length(s), concat(s, 'a', s) FROM (SELECT toString(number) AS s FROM numbers(3)) ORDER BY s;

SELECT arrayConcat(a, a), a, length(a), arrayConcat(a, [100], a) FROM (SELECT range(number) AS a FROM numbers(4)) ORDER BY length(a);

SELECT if(number > 2, intDiv(100, number), 0) AS r, number, intDiv(100, number + 1)
FROM numbers(5) ORDER BY number
SETTINGS short_circuit_function_evaluation = 'force_enable';

SELECT multiIf(number = 0, 'a', number = 1, toString(number), concat(toString(number), toString(number))) AS m, number, toString(number)
FROM numbers(4) ORDER BY number
SETTINGS short_circuit_function_evaluation = 'force_enable';

SELECT and(number > 0, intDiv(10, number) > 2) AS r, number, intDiv(10, number + 1) FROM numbers(5) ORDER BY number
SETTINGS short_circuit_function_evaluation = 'force_enable';

SELECT lc, concat(lc, lc), toString(lc) FROM (SELECT toLowCardinality(toString(number % 2)) AS lc FROM numbers(4)) ORDER BY lc, concat(lc, lc);
