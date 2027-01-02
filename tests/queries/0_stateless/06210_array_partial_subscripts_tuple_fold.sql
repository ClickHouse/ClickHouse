-- A tuple whose elements become literals after the expansion of `[]` is a tuple literal, as after formatting and parsing back.
SELECT (1[], 2);
SELECT (1[], 2) AS t, toTypeName(t);
SELECT ((1, 2)[], 3);
SELECT ([1, 2][], 3);
SELECT formatQuery('SELECT (1[], 2)');
SELECT formatQuery('SELECT (1[], 2) AS t');
EXPLAIN AST SELECT (1[], 2);
EXPLAIN AST SELECT (1, 2);
