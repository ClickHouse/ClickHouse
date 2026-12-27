-- Tags: no-old-analyzer

DROP TABLE IF EXISTS t_explain_pretty_long;
CREATE TABLE t_explain_pretty_long (s String) ENGINE = Memory;

SELECT countIf(position(explain, '...') > 0) > 0
FROM
(
    EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT concat(s, repeat('x', 600), repeat('y', 600)) AS c, length(c)
    FROM t_explain_pretty_long
);

SELECT countIf(position(explain, '...') > 0) > 0
FROM
(
    EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT repeat('0123456789', 1000000)
)
SETTINGS max_memory_usage = 20000000;

SELECT count() > 0, countIf(position(explain, '...') > 0) = 0
FROM
(
    EXPLAIN actions = 1, compact = 1, pretty = 1
    SELECT concat(s, 'x') AS c, length(c)
    FROM t_explain_pretty_long
);

DROP TABLE t_explain_pretty_long;
