-- A correlated subquery is refused over a remote table. A view or a `Buffer` is still an opaque
-- `TABLE` node when that check runs, so `validateCorrelatedSubqueries`
-- (src/Analyzer/ValidationUtils.cpp) first follows what such a table reads. Expected behaviour per
-- the doc comment at src/Analyzer/ValidationUtils.cpp:581-590, and for the `Buffer` cases per
-- docs/reference/engines/table-engines/special/buffer.mdx lines 84 and 90 (a read takes the
-- destination table into account only if there is one): the query is refused only when that walk
-- really reaches a remote table, and the walk always ends. The three ways it ends without reaching
-- anything - a chain longer than the depth cap, a table reached twice, and a destination table that
-- is not there - must therefore leave the query planned and answered like any local one.

SET allow_correlated_subqueries = 1;

-- Dropped top down first, so a second run in the same database starts from a clean fixture.
DROP TABLE IF EXISTS bf01_walk; DROP TABLE IF EXISTS bf02_walk; DROP TABLE IF EXISTS bf03_walk; DROP TABLE IF EXISTS bf04_walk;
DROP TABLE IF EXISTS bf05_walk; DROP TABLE IF EXISTS bf06_walk; DROP TABLE IF EXISTS bf07_walk; DROP TABLE IF EXISTS bf08_walk;
DROP TABLE IF EXISTS bf09_walk; DROP TABLE IF EXISTS bf10_walk; DROP TABLE IF EXISTS bf11_walk; DROP TABLE IF EXISTS bf12_walk;
DROP TABLE IF EXISTS bf13_walk; DROP TABLE IF EXISTS bf14_walk; DROP TABLE IF EXISTS bf15_walk; DROP TABLE IF EXISTS bf16_walk;
DROP VIEW IF EXISTS vd_top_walk; DROP VIEW IF EXISTS vd_leaf_walk;
DROP TABLE IF EXISTS buf_walk; DROP TABLE IF EXISTS buf_nodest_walk; DROP TABLE IF EXISTS src_walk;

CREATE TABLE src_walk (n UInt32, v Int64) ENGINE = MergeTree ORDER BY n;
INSERT INTO src_walk SELECT number, number * 10 FROM numbers(10);

SELECT 'a chain longer than the dependency depth cap';
-- The chain is built from `Buffer` tables rather than from views: a `Buffer` declares its
-- destination as a referential dependency just like a view declares its source, so the walk is the
-- same length, but reading it does not nest sixteen view expansions inside one another.
CREATE TABLE bf16_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), src_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf15_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf16_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf14_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf15_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf13_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf14_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf12_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf13_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf11_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf12_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf10_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf11_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf09_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf10_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf08_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf09_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf07_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf08_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf06_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf07_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf05_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf06_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf04_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf05_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf03_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf04_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf02_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf03_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE bf01_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), bf02_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
-- 16 buffers above the table, so the hop down to the table itself is the one that reaches the cap.
SELECT count() FROM bf01_walk AS o WHERE EXISTS (SELECT 1 FROM src_walk AS i WHERE i.n = o.n);

SELECT 'a table the walk reaches twice';
CREATE VIEW vd_leaf_walk AS SELECT n, v FROM src_walk;
CREATE VIEW vd_top_walk AS SELECT n, v FROM vd_leaf_walk WHERE n IN (SELECT n FROM src_walk);
-- `vd_top_walk` depends on both `vd_leaf_walk` and `src_walk`, and `vd_leaf_walk` depends on
-- `src_walk` too, so `src_walk` is reached twice whichever dependency the walk takes first.
SELECT count() FROM vd_top_walk AS o WHERE EXISTS (SELECT 1 FROM src_walk AS i WHERE i.n = o.n);

SELECT 'a Buffer whose destination table is there';
CREATE TABLE buf_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), src_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
-- A `Buffer` is not a view, but it does read another table, so the walk follows its destination.
SELECT count() FROM buf_walk AS o WHERE EXISTS (SELECT 1 FROM src_walk AS i WHERE i.n = o.n);

SELECT 'a Buffer whose destination table is not there';
CREATE TABLE buf_nodest_walk (n UInt32, v Int64)
    ENGINE = Buffer(currentDatabase(), absent_walk, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
-- The destination is still a declared dependency, but there is no table to ask, so the walk ends
-- there; nothing was inserted, so the read answers from the empty buffer alone.
SELECT count() FROM buf_nodest_walk AS o WHERE EXISTS (SELECT 1 FROM src_walk AS i WHERE i.n = o.n);

-- Dropped top down again, so the test leaves no object behind.
DROP TABLE bf01_walk; DROP TABLE bf02_walk; DROP TABLE bf03_walk; DROP TABLE bf04_walk; DROP TABLE bf05_walk;
DROP TABLE bf06_walk; DROP TABLE bf07_walk; DROP TABLE bf08_walk; DROP TABLE bf09_walk; DROP TABLE bf10_walk;
DROP TABLE bf11_walk; DROP TABLE bf12_walk; DROP TABLE bf13_walk; DROP TABLE bf14_walk; DROP TABLE bf15_walk;
DROP TABLE bf16_walk;
DROP VIEW vd_top_walk; DROP VIEW vd_leaf_walk;
DROP TABLE buf_walk; DROP TABLE buf_nodest_walk; DROP TABLE src_walk;
