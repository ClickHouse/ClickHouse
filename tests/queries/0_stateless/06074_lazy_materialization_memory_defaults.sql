-- Lazy materialization of a `Memory` table: the split between the main read and the lazy read.
-- A column that has a `DEFAULT` expression, and every column that expression reads, must stay in the
-- main read: the lazy read fills a column that a block does not have with the defaults of the type
-- instead of evaluating the expression. Only a column that no default expression touches is read
-- lazily, and the rows must be the same as with the optimization turned off. A declared column named
-- like the internal row index of the lazy read turns the lazy read off altogether.
-- `DEFAULT` and `EPHEMERAL` semantics: docs/reference/statements/create/table.mdx, sections
-- "### DEFAULT" and "### EPHEMERAL". Lazy materialization:
-- docs/concepts/features/performance/lazy-materialization.mdx.
-- Every plan check spells `actions = 1` in the `EXPLAIN` itself, which overrides
-- `explain_query_plan_default` and therefore any inherited `compatibility`
-- (src/Parsers/ParserExplainQuery.cpp: "Specifying any of these options explicitly in the `EXPLAIN`
-- statement ... always overrides the default"), and it prints the complete lazy column list rather
-- than a prefix of it.

SET query_plan_optimize_lazy_materialization = 1;
-- The lazy read is only considered for a LIMIT up to this value.
SET query_plan_max_limit_for_lazy_materialization = 10;

DROP TABLE IF EXISTS mem_defaults;
DROP TABLE IF EXISTS mem_row_index;
DROP TABLE IF EXISTS mem_dep;
DROP TABLE IF EXISTS mem_nodep;

CREATE TABLE mem_defaults
(
    a Int32,
    e Int32 EPHEMERAL,
    b Int32 DEFAULT e + 1,
    c Int32 DEFAULT a + 2,
    tup Tuple(x Int32, y Int32) DEFAULT (a, a),
    s String
)
ENGINE = Memory;

INSERT INTO mem_defaults (a, e, s) VALUES (1, 10, 'p'), (2, 20, 'q'), (3, 30, 'r');

SELECT '-- the DEFAULT columns keep their values: b = e + 1, c = a + 2, tup = (a, a)';
SELECT a, s, b, c, tup.x, tup.y FROM mem_defaults ORDER BY a LIMIT 2;

SELECT '-- the same rows with the optimization turned off';
SELECT a, s, b, c, tup.x, tup.y FROM mem_defaults ORDER BY a LIMIT 2
SETTINGS query_plan_optimize_lazy_materialization = 0;

SELECT '-- the complete lazy column list is `s`: no DEFAULT column and no input of one is in it';
SELECT trimLeft(extract(explain, 'Lazily read columns:(.*)$')) FROM (
    EXPLAIN actions = 1 SELECT a, s, b, c, tup.x, tup.y FROM mem_defaults ORDER BY a LIMIT 2)
WHERE explain LIKE '%Lazily read columns:%';

CREATE TABLE mem_row_index (a Int32, s String, `__global_row_index` Int32) ENGINE = Memory;
INSERT INTO mem_row_index VALUES (1, 'x', 7), (2, 'y', 8);

SELECT '-- a declared column named like the internal row index keeps its own value';
SELECT a, s, `__global_row_index` FROM mem_row_index ORDER BY a LIMIT 1;

SELECT '-- and there is no lazy read at all while it is selected: 0';
SELECT count() FROM (
    EXPLAIN actions = 1 SELECT a, s, `__global_row_index` FROM mem_row_index ORDER BY a LIMIT 1)
WHERE explain LIKE '%Lazily read columns:%';

SELECT '-- the same table reads `s` lazily when the row index column is not selected';
SELECT trimLeft(extract(explain, 'Lazily read columns:(.*)$')) FROM (
    EXPLAIN actions = 1 SELECT a, s FROM mem_row_index ORDER BY a LIMIT 1)
WHERE explain LIKE '%Lazily read columns:%';

-- A selected physical column that is only an input of another column's DEFAULT expression, and that
-- nothing else in the query needs, is excluded from the lazy read as well. The control table below
-- has the same shape without the DEFAULT, which shows that such a column is otherwise lazy-eligible.
CREATE TABLE mem_dep (k Int32, d Int32, f Int32 DEFAULT d * 10, s String) ENGINE = Memory;
CREATE TABLE mem_nodep (k Int32, d Int32, f Int32, s String) ENGINE = Memory;
INSERT INTO mem_dep (k, d, s) VALUES (1, 2, 'u'), (2, 3, 'v');
INSERT INTO mem_nodep VALUES (1, 2, 20, 'u'), (2, 3, 30, 'v');

SELECT '-- f = d * 10, and both tables hold the same rows';
SELECT k, d, f, s FROM mem_dep ORDER BY k;
SELECT k, d, f, s FROM mem_nodep ORDER BY k;

SELECT '-- with the DEFAULT, `d` is excluded as its input and only `s` is lazy';
SELECT trimLeft(extract(explain, 'Lazily read columns:(.*)$')) FROM (
    EXPLAIN actions = 1 SELECT k, d, f, s FROM mem_dep ORDER BY k LIMIT 1)
WHERE explain LIKE '%Lazily read columns:%';

SELECT '-- without the DEFAULT, the very same `d` and `f` are lazy';
SELECT trimLeft(extract(explain, 'Lazily read columns:(.*)$')) FROM (
    EXPLAIN actions = 1 SELECT k, d, f, s FROM mem_nodep ORDER BY k LIMIT 1)
WHERE explain LIKE '%Lazily read columns:%';

SELECT '-- and the rows are the same with the optimization turned off';
SELECT k, d, f, s FROM mem_dep ORDER BY k LIMIT 1
SETTINGS query_plan_optimize_lazy_materialization = 0;
SELECT k, d, f, s FROM mem_nodep ORDER BY k LIMIT 1
SETTINGS query_plan_optimize_lazy_materialization = 0;

DROP TABLE mem_defaults;
DROP TABLE mem_row_index;
DROP TABLE mem_dep;
DROP TABLE mem_nodep;
