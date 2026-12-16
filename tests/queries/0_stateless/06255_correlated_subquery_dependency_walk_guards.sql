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
DROP VIEW IF EXISTS vw01_walk; DROP VIEW IF EXISTS vw02_walk; DROP VIEW IF EXISTS vw03_walk;
DROP VIEW IF EXISTS vw04_walk; DROP VIEW IF EXISTS vw05_walk; DROP VIEW IF EXISTS vw06_walk;
DROP VIEW IF EXISTS vw07_walk; DROP VIEW IF EXISTS vw08_walk; DROP VIEW IF EXISTS vw09_walk;
DROP VIEW IF EXISTS vw10_walk; DROP VIEW IF EXISTS vw11_walk; DROP VIEW IF EXISTS vw12_walk;
DROP VIEW IF EXISTS vw13_walk; DROP VIEW IF EXISTS vw14_walk; DROP VIEW IF EXISTS vw15_walk;
DROP VIEW IF EXISTS vw16_walk; DROP VIEW IF EXISTS vd_top_walk; DROP VIEW IF EXISTS vd_leaf_walk;
DROP TABLE IF EXISTS buf_walk; DROP TABLE IF EXISTS buf_nodest_walk; DROP TABLE IF EXISTS src_walk;

CREATE TABLE src_walk (n UInt32, v Int64) ENGINE = MergeTree ORDER BY n;
INSERT INTO src_walk SELECT number, number * 10 FROM numbers(10);

SELECT 'a chain of views longer than the dependency depth cap';
CREATE VIEW vw16_walk AS SELECT n, v FROM src_walk;
CREATE VIEW vw15_walk AS SELECT n, v FROM vw16_walk;
CREATE VIEW vw14_walk AS SELECT n, v FROM vw15_walk;
CREATE VIEW vw13_walk AS SELECT n, v FROM vw14_walk;
CREATE VIEW vw12_walk AS SELECT n, v FROM vw13_walk;
CREATE VIEW vw11_walk AS SELECT n, v FROM vw12_walk;
CREATE VIEW vw10_walk AS SELECT n, v FROM vw11_walk;
CREATE VIEW vw09_walk AS SELECT n, v FROM vw10_walk;
CREATE VIEW vw08_walk AS SELECT n, v FROM vw09_walk;
CREATE VIEW vw07_walk AS SELECT n, v FROM vw08_walk;
CREATE VIEW vw06_walk AS SELECT n, v FROM vw07_walk;
CREATE VIEW vw05_walk AS SELECT n, v FROM vw06_walk;
CREATE VIEW vw04_walk AS SELECT n, v FROM vw05_walk;
CREATE VIEW vw03_walk AS SELECT n, v FROM vw04_walk;
CREATE VIEW vw02_walk AS SELECT n, v FROM vw03_walk;
CREATE VIEW vw01_walk AS SELECT n, v FROM vw02_walk;
-- 16 views above the table, so the hop down to the table itself is the one that reaches the cap.
SELECT count() FROM vw01_walk AS o WHERE EXISTS (SELECT 1 FROM src_walk AS i WHERE i.n = o.n);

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
DROP VIEW vw01_walk; DROP VIEW vw02_walk; DROP VIEW vw03_walk; DROP VIEW vw04_walk;
DROP VIEW vw05_walk; DROP VIEW vw06_walk; DROP VIEW vw07_walk; DROP VIEW vw08_walk;
DROP VIEW vw09_walk; DROP VIEW vw10_walk; DROP VIEW vw11_walk; DROP VIEW vw12_walk;
DROP VIEW vw13_walk; DROP VIEW vw14_walk; DROP VIEW vw15_walk; DROP VIEW vw16_walk;
DROP VIEW vd_top_walk; DROP VIEW vd_leaf_walk;
DROP TABLE buf_walk; DROP TABLE buf_nodest_walk; DROP TABLE src_walk;
