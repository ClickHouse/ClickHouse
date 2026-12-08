-- https://github.com/ClickHouse/ClickHouse/issues/134953
-- The right operand of `IN` in a view definition gets a database only when it is a table.

CREATE TABLE t (x UInt64, c Array(UInt64)) ENGINE = MergeTree ORDER BY x;
CREATE TABLE c (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE t2 (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dst (x UInt64, r UInt8) ENGINE = MergeTree ORDER BY x;

INSERT INTO c VALUES (2);
INSERT INTO t2 VALUES (1);

-- `c` is a column of `t`, although a table `c` exists too.
CREATE VIEW v_column AS SELECT x, x IN c AS r, 1 IN c AS one FROM t ORDER BY x;
CREATE VIEW v_column_list (x UInt64, r UInt8) AS SELECT x, x IN c AS r FROM t ORDER BY x;
CREATE MATERIALIZED VIEW mv_column TO dst AS SELECT x, x IN c AS r FROM t WHERE 1 IN c;
-- `t2` is a table.
CREATE VIEW v_table AS SELECT x, x IN t2 AS r FROM t ORDER BY x;

INSERT INTO t VALUES (1, [1, 5]), (2, [1]), (3, [3]);

SELECT 'v_column';
SELECT * FROM v_column;
SELECT 'v_column_list';
SELECT * FROM v_column_list;
SELECT 'mv_column';
SELECT * FROM dst ORDER BY x;
SELECT 'v_table';
SELECT * FROM v_table;

SELECT name, replaceAll(as_select, currentDatabase(), 'default')
FROM system.tables WHERE database = currentDatabase() AND name IN ('v_column', 'v_column_list', 'mv_column', 'v_table') ORDER BY name;

-- So the views do not depend on the table `c`, and `v_table` depends on `t2`.
SET check_referential_table_dependencies = 1;

DROP TABLE t2; -- { serverError HAVE_DEPENDENT_OBJECTS }
DROP TABLE c;

SELECT 'after drop';
SELECT * FROM v_column;

DETACH TABLE v_column;
ATTACH TABLE v_column;

SELECT 'after attach';
SELECT * FROM v_column;
