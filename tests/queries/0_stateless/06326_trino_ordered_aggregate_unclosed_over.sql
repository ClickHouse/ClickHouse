-- An ordered aggregate with an unclosed OVER clause is refused instead of reading past the end of the query.

SET enable_trino_dialect = 1;
SET dialect = 'trino';

SELECT array_agg(x ORDER BY x) OVER (PARTITION BY x FROM (VALUES 1) AS t(x); -- { clientError NOT_IMPLEMENTED }
