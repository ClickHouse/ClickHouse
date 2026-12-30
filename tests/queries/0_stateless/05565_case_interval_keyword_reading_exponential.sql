-- CASE and INTERVAL used as identifiers or function names inside deep nesting.

SELECT (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + (interval + 1)))))))))))))))))))))))))))))) FROM (SELECT 1 AS `interval`);
SELECT (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + (case + 1)))))))))))))))))))))))))))))) FROM (SELECT 1 AS `case`);

SELECT length(formatQuery('SELECT ' || repeat('case(', 30) || '1' || repeat(')', 30))) > 0;
SELECT length(formatQuery('SELECT ' || repeat('interval(', 30) || '1' || repeat(')', 30))) > 0;

SELECT formatQuery('SELECT ' || repeat('CASE(', 30)); -- { serverError SYNTAX_ERROR }
SELECT defaultValueOfTypeName('SimpleAggregateFunction(any(' || repeat('CASE(', 30)); -- { serverError SYNTAX_ERROR }

SELECT formatQuerySingleLine('SELECT case(CASE WHEN 1 THEN 2 END), CASE (case(1)) WHEN 1 THEN 2 END, interval(INTERVAL 1 DAY), INTERVAL (interval(1)) DAY, INTERVAL 1 DAY + interval');

-- The same readings in separate parser calls: a type after `::` in the argument of `SimpleAggregateFunction`, and scalar subqueries.
SELECT defaultValueOfTypeName(repeat('SimpleAggregateFunction(f(CASE(1::', 10) || 'UInt8'); -- { serverError SYNTAX_ERROR }
SELECT length(formatQuery('SELECT ' || repeat('case + (SELECT ', 10) || '1' || repeat(')', 10))) > 0 SETTINGS max_parser_backtracks = 1600;
SELECT length(formatQuery('SELECT ' || repeat('interval + (SELECT ', 10) || '1' || repeat(')', 10))) > 0 SETTINGS max_parser_backtracks = 1600;

-- A completed INTERVAL or CASE reading, then a bracket, array or function call that is never closed.
SELECT formatQuery('SELECT ' || repeat(repeat('interval - 1 * ', 4) || 'interval - 1 year * (', 3) || repeat('x * ', 500) || 'x') SETTINGS max_parser_backtracks = 3000; -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SELECT ' || repeat('interval - 1 * ', 14) || 'interval - 1 year * ' || repeat('x * ', 100) || '(') SETTINGS max_parser_backtracks = 3000; -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SELECT ' || repeat(repeat('interval - 1 * ', 4) || 'interval - 1 year * [', 3)) SETTINGS max_parser_backtracks = 3000; -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SELECT ' || repeat(repeat('interval - 1 * ', 4) || 'interval - 1 year * f(', 3)) SETTINGS max_parser_backtracks = 3000; -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SELECT interval - 1 year * ' || repeat('x * ', 600) || '('); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SELECT case when 1 then 1 end * ' || repeat('x * ', 600) || '('); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('SELECT interval - 1 year * (interval - 1 year * [interval - 1 year], f(interval - 1 year)), x[1], interval - 1 year * (interval)');

-- SOME and ALL over brackets that do not hold one expression.
SELECT formatQuery('SELECT ' || repeat('1 < ALL(', 20) || '1') SETTINGS max_parser_backtracks = 10000; -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SELECT * FROM f(' || repeat('1 LIKE SOME(', 20) || '1') SETTINGS max_parser_backtracks = 10000; -- { serverError SYNTAX_ERROR }
SELECT length(formatQuery('SELECT ' || repeat('1 < ALL(', 20) || '1' || repeat(', 2)', 20))) > 0 SETTINGS max_parser_backtracks = 10000;
SELECT formatQuerySingleLine('SELECT 1 < ALL([2, 3]), 1 < ALL(2, 3), 1 < ALL(1 < ALL([2]), 3), 1 < ALL(1 < ALL(2, 3)), 1 LIKE SOME(1 LIKE SOME(x AS y), z)');
