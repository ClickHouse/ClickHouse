-- `ALTER TABLE ... MODIFY QUERY` with a source table behind a CTE switches the table that fires the view,
-- also when the `ALTER` goes through an `Alias` table.

SET enable_materialized_cte = 1;

CREATE TABLE src1 (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE src2 (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x;

CREATE MATERIALIZED VIEW mv TO dst AS SELECT x FROM src1;
CREATE TABLE mv_alias ENGINE = Alias(mv);

INSERT INTO src1 VALUES (1);
INSERT INTO src2 VALUES (2);

ALTER TABLE mv MODIFY QUERY WITH a AS (SELECT x + 10 AS x FROM b), b AS (SELECT x FROM src2) SELECT x FROM a;

INSERT INTO src1 VALUES (3);
INSERT INTO src2 VALUES (4);

SELECT 'modify query';
SELECT replaceAll(as_select, currentDatabase(), 'default') FROM system.tables WHERE database = currentDatabase() AND name = 'mv';
SELECT * FROM dst ORDER BY x;

ALTER TABLE mv_alias MODIFY QUERY WITH a AS (SELECT x + 100 AS x FROM b), b AS MATERIALIZED (SELECT x FROM src1) SELECT x FROM a;

INSERT INTO src1 VALUES (5);
INSERT INTO src2 VALUES (6);

SELECT 'modify query through an alias';
SELECT replaceAll(as_select, currentDatabase(), 'default') FROM system.tables WHERE database = currentDatabase() AND name = 'mv';
SELECT * FROM dst ORDER BY x;

-- The new query is analyzed in both cases.
ALTER TABLE mv MODIFY QUERY WITH a AS (SELECT x FROM unknown_table) SELECT x FROM a; -- { serverError UNKNOWN_TABLE }
ALTER TABLE mv_alias MODIFY QUERY WITH a AS (SELECT x FROM unknown_table) SELECT x FROM a; -- { serverError UNKNOWN_TABLE }

DETACH TABLE mv;
ATTACH TABLE mv;

INSERT INTO src1 VALUES (7);
INSERT INTO src2 VALUES (8);

SELECT 'after attach';
SELECT * FROM dst ORDER BY x;
