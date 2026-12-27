-- https://github.com/ClickHouse/ClickHouse/issues/145861
-- Nested Trino `to_unixtime` calls must grow the rewritten query linearly, not as 6^n.

SET enable_trino_dialect = 1;
SET dialect = 'trino';
SET session_timezone = 'UTC';

-- 8 nested calls failed with `TOO_BIG_AST` after seconds of parsing when the rewrite repeated its argument 6 times.
SELECT to_unixtime(from_unixtime(to_unixtime(from_unixtime(to_unixtime(from_unixtime(to_unixtime(from_unixtime(to_unixtime(TIMESTAMP '2024-01-01 00:00:00'), 'UTC')), 'UTC')), 'UTC')), 'UTC'));

-- The argument is in the rewritten query once: the second occurrence is the alias of the subquery.
SELECT countSubstrings(explain, 'my_column') FROM (EXPLAIN SYNTAX SELECT to_unixtime(my_column) FROM (SELECT DATE '2024-01-01' AS my_column));

-- The wrap of a `Date` after 2106 is still fixed through the lambda, with the precision of a `DateTime64` kept.
SELECT to_unixtime(DATE '2149-06-06'), to_unixtime(toNullable(DATE '2149-06-06')), to_unixtime(TIMESTAMP '2024-01-01 00:01:30.5');

SET dialect = 'clickhouse';
