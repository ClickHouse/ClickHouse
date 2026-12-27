-- Test that TTL WHERE expressions with aliases are formatted consistently
-- (wrapped in parentheses to avoid ambiguity)

-- ALTER TABLE with TTL WHERE with alias
SELECT formatQuerySingleLine('ALTER TABLE t (MODIFY TTL c0 DELETE WHERE (0.761 AS a0))');

-- Test round-trip parsing
SELECT formatQuerySingleLine(formatQuerySingleLine('ALTER TABLE t (MODIFY TTL c0 DELETE WHERE (0.761 AS a0))'));

-- A TTL expression starting with <column> = after a GROUP BY ... SET element is put in parentheses.
SELECT formatQuerySingleLine('CREATE TABLE t (c0 String, c1 Int8, d Date) ENGINE = MergeTree ORDER BY c1 TTL d GROUP BY c1 SET c0 = any(c0), +c1 = 1 DELETE WHERE c1 = 0');
SELECT formatQuerySingleLine(formatQuerySingleLine('CREATE TABLE t (c0 String, c1 Int8, d Date) ENGINE = MergeTree ORDER BY c1 TTL d GROUP BY c1 SET c0 = any(c0), +c1 = 1 DELETE WHERE c1 = 0'));
SELECT formatQuerySingleLine('CREATE TABLE t (c0 String, c1 Int8, d Date) ENGINE = MergeTree ORDER BY c1 TTL d GROUP BY c1 SET c0 = any(c0), +c1 = 1');
SELECT formatQuerySingleLine(formatQuerySingleLine('ALTER TABLE t MODIFY TTL d GROUP BY c1 SET c0 = any(c0), +`c 1` = 1 TO DISK \'x\', +c1 = 2 RECOMPRESS CODEC(ZSTD)'));
SELECT formatQuery(formatQuery('ALTER TABLE t MODIFY TTL d GROUP BY c1 SET c0 = any(c0), +c1 = 1 GROUP BY c1'));
-- Unchanged: a first element, the user's parentheses, the function-call spelling, a compound name, a valid TTL.
SELECT formatQuerySingleLine('CREATE TABLE t (c0 String, c1 Int8, d Date) ENGINE = MergeTree ORDER BY c1 TTL +c1 = 1, d GROUP BY c1 SET c0 = any(c0)');
SELECT formatQuerySingleLine('CREATE TABLE t (c0 String, c1 Int8, d Date) ENGINE = MergeTree ORDER BY c1 TTL d GROUP BY c1 SET c0 = any(c0), (c1 = 1), equals(c1, 2), t.c1 = 3');
SELECT formatQuerySingleLine('CREATE TABLE t (c0 String, c1 Int8, d Date) ENGINE = MergeTree ORDER BY c1 TTL d GROUP BY c1 SET c0 = any(c0), d + INTERVAL 1 DAY TO DISK \'x\'');
-- The server rejects the TTL type instead of failing the formatting check of a debug build.
CREATE TABLE t_ttl_set_assignment (c0 String, c1 Int8, d Date) ENGINE = MergeTree ORDER BY c1 TTL d GROUP BY c1 SET c0 = any(c0), +c1 = 1 DELETE WHERE c1 = 0; -- { serverError BAD_TTL_EXPRESSION }
