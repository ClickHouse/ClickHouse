-- Tags: no-old-analyzer

-- In pretty `EXPLAIN`, a sub-expression longer than `MAX_PRETTY_EXPRESSION_LENGTH` (1000) is shown
-- as `...`, and an alias of such a sub-expression is shown by its name.

DROP TABLE IF EXISTS t_explain_pretty_long;
CREATE TABLE t_explain_pretty_long (s String) ENGINE = Memory;

-- `concat(...)` is longer than 1000 characters: it is shown as `...`, its alias `c` is shown as `c`,
-- and `length(c)` refers to it by the alias.
EXPLAIN actions = 1, compact = 1, pretty = 1
SELECT concat(s, repeat('x', 600), repeat('y', 600)) AS c, length(c)
FROM t_explain_pretty_long;

-- A short expression is shown whole, as before.
EXPLAIN actions = 1, compact = 1, pretty = 1
SELECT concat(s, 'x') AS c, length(c)
FROM t_explain_pretty_long;

DROP TABLE t_explain_pretty_long;
