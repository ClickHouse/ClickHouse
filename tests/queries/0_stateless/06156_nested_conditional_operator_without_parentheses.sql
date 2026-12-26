-- An unparenthesized nested conditional operator is a syntax error, never a function with an empty name.
SELECT formatQuerySingleLineOrNull('SELECT 1 ? 2 : 3 ? 4 : 5 : 6');
SELECT formatQuerySingleLineOrNull('SELECT 1 ? 2 ? 3 : 4 : 5 : 6');
SELECT formatQuerySingleLineOrNull('SELECT 1 ? 2 : 3 ? 4 : 5 +');
SELECT formatQuerySingleLineOrNull('SELECT 1 ? 2 : 3 ? 4 : f(5)::`Nullable(Tuple())`');
SELECT formatQuerySingleLineOrNull('SELECT 1 BETWEEN 2 ? 3 : 4 : 5 : 6');
SELECT formatQuerySingleLineOrNull('SELECT 1 NOT BETWEEN 2 ? 3 : 4 : 5 : 6');
SELECT 1 ? 2 : 3 ? 4 : 5 : 6; -- { clientError SYNTAX_ERROR }

SELECT formatQuerySingleLine('SELECT 1 ? 2 : (3 ? 4 : 5)');
SELECT formatQuerySingleLine('SELECT 1 ? (2 ? 3 : 4) : 5');
SELECT formatQuerySingleLine('SELECT (1 BETWEEN 2 AND 3) ? 4 : 5');
SELECT 0 ? 2 : (0 ? 4 : 6), 1 ? (0 ? 3 : 4) : 5;
