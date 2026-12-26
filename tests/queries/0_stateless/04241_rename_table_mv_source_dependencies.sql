-- Companion to https://github.com/ClickHouse/ClickHouse/issues/105021.
--
-- A materialized view refers to its source by name. `RENAME TABLE a TO c` does not rewrite the view, so:
--   * the subscription of the view stays on the name `a`, and `c` has no views;
--   * `INSERT INTO c` does not reach the view;
--   * a new table with the name `a` feeds the view, as after `EXCHANGE TABLES` and after a server restart.
--
-- A rename that also rewrites the view is requested in https://github.com/ClickHouse/ClickHouse/issues/76303.

DROP TABLE IF EXISTS mv;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS a;
DROP TABLE IF EXISTS c;

CREATE TABLE a (id Int32, key String) ENGINE = Null;
CREATE TABLE dst (id Int32, key String) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW mv TO dst AS SELECT id, key FROM a;

INSERT INTO a VALUES (1, 'a-before');
SELECT 'before rename, count in dst', count() FROM dst;

SELECT 'before rename, deps of a', dependencies_table
FROM system.tables WHERE database = currentDatabase() AND name = 'a';

RENAME TABLE a TO c;

SELECT 'after rename, name exists for a',
       count() FROM system.tables WHERE database = currentDatabase() AND name = 'a';
SELECT 'after rename, deps of c', dependencies_table
FROM system.tables WHERE database = currentDatabase() AND name = 'c';

-- The view still exists, and its definition still has the old name.
SELECT 'after rename, mv still exists',
       count() FROM system.tables WHERE database = currentDatabase() AND name = 'mv';
SELECT 'after rename, mv as_select', as_select
FROM system.tables WHERE database = currentDatabase() AND name = 'mv';
SELECT 'after rename, select * from mv reads dst', id, key FROM mv ORDER BY id;

INSERT INTO c VALUES (2, 'c-after');
SELECT 'after insert into c, count in dst', count() FROM dst;

-- A new table takes the name that the view refers to.
CREATE TABLE a (id Int32, key String) ENGINE = Null;
SELECT 'after recreating a, deps of new a', dependencies_table
FROM system.tables WHERE database = currentDatabase() AND name = 'a';

INSERT INTO a VALUES (99, 'new-a-after-recreate');
SELECT 'after insert into recreated a, count in dst', count() FROM dst;

DROP TABLE mv;
DROP TABLE dst;
DROP TABLE a;
DROP TABLE c;
