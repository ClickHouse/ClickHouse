-- `optimize_uniq_to_count` "rewrite[s] uniq and its variants(except uniqUpTo) to count if subquery
-- has distinct or group by clause" (the description of the setting, src/Core/Settings.cpp). The
-- rewrite must not change the value, so `expressionEquals` of RewriteUniqToCountVisitor has to
-- recognise the argument of `uniq` in the expressions the subquery makes distinct - plainly, through
-- a compound name, through an alias - and has to leave the query alone when two names only look
-- alike because one of them stands for something that is not a column.
--
-- That AST rewrite runs when a projection is analysed. A projection whose `WHERE` compares against
-- such a scalar subquery therefore stores exactly as many of the rows 0..7 as the value of the
-- subquery, and that value is also what the same subquery returns on its own: the two numbers of
-- every row below are the one value, counted once by the projection and once by a plain query.

SET optimize_uniq_to_count = 1;

DROP TABLE IF EXISTS t_uniq_to_count;
DROP TABLE IF EXISTS src_uniq_to_count;

CREATE TABLE src_uniq_to_count (a UInt32) ENGINE = MergeTree ORDER BY a;
INSERT INTO src_uniq_to_count SELECT number % 3 FROM numbers(21);

CREATE TABLE t_uniq_to_count
(
    x UInt64,
    -- `uniq(a)` and the distinct `a` are the same expression
    PROJECTION p_same
    (
        SELECT x
        WHERE x < (SELECT uniq(a) FROM (SELECT DISTINCT a FROM src_uniq_to_count))
        ORDER BY x
    ),
    -- `s.a` names the distinct `a` with the alias of the subquery in front
    PROJECTION p_compound
    (
        SELECT x
        WHERE x < (SELECT uniq(s.a) FROM (SELECT DISTINCT a FROM src_uniq_to_count) AS s)
        ORDER BY x
    ),
    -- `b` is the alias under which the subquery makes `a` distinct
    PROJECTION p_alias
    (
        SELECT x
        WHERE x < (SELECT uniq(b) FROM (SELECT DISTINCT a AS b FROM src_uniq_to_count))
        ORDER BY x
    ),
    -- `y` is not the group key `z`: it is the constant 1, so there is one distinct `y` for the three
    -- groups, and rewriting `uniq(y)` to `count(y)` would answer 3 instead
    PROJECTION p_no_match
    (
        SELECT x
        WHERE x < (SELECT uniq(y) FROM (SELECT 1 AS y, a AS z FROM src_uniq_to_count GROUP BY z))
        ORDER BY x
    )
)
ENGINE = MergeTree ORDER BY x;

INSERT INTO t_uniq_to_count SELECT number FROM numbers(8);

SELECT 'same',
       (SELECT sum(rows) FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_uniq_to_count' AND name = 'p_same' AND active),
       (SELECT uniq(a) FROM (SELECT DISTINCT a FROM src_uniq_to_count));

SELECT 'compound',
       (SELECT sum(rows) FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_uniq_to_count' AND name = 'p_compound' AND active),
       (SELECT uniq(s.a) FROM (SELECT DISTINCT a FROM src_uniq_to_count) AS s);

SELECT 'alias',
       (SELECT sum(rows) FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_uniq_to_count' AND name = 'p_alias' AND active),
       (SELECT uniq(b) FROM (SELECT DISTINCT a AS b FROM src_uniq_to_count));

SELECT 'no_match',
       (SELECT sum(rows) FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_uniq_to_count' AND name = 'p_no_match' AND active),
       (SELECT uniq(y) FROM (SELECT 1 AS y, a AS z FROM src_uniq_to_count GROUP BY z));

DROP TABLE t_uniq_to_count;
DROP TABLE src_uniq_to_count;
