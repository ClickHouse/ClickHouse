-- https://github.com/ClickHouse/ClickHouse/issues/136223
-- The type of a column of `merge` is derived from its types in all the tables, so that each table can be cast to it.

DROP TABLE IF EXISTS mv_merge;
DROP TABLE IF EXISTS mv_t1;
DROP TABLE IF EXISTS mv_t2;
DROP TABLE IF EXISTS mv_t3;
DROP TABLE IF EXISTS mv_a1;
DROP TABLE IF EXISTS mv_a2;
DROP TABLE IF EXISTS mv_a3;

CREATE TABLE mv_t1 (id UInt32, x UInt16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE mv_t2 (id UInt32, x UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE mv_t3 (id UInt32, x String) ENGINE = MergeTree ORDER BY id;

INSERT INTO mv_t1 VALUES (1, 1);
INSERT INTO mv_t2 VALUES (2, 2);
INSERT INTO mv_t3 VALUES (3, 'three');

SELECT _table, id, x FROM merge(currentDatabase(), '^mv_t[12]$') ORDER BY id;
SELECT _table, id, x FROM merge(currentDatabase(), '^mv_t[23]$') ORDER BY id;
SELECT _table, id, x FROM merge(currentDatabase(), '^mv_t[13]$') ORDER BY id;

DESCRIBE TABLE merge(currentDatabase(), '^mv_t') SETTINGS describe_compact_output = 1;
SELECT _table, id, x, variantType(x) FROM merge(currentDatabase(), '^mv_t') ORDER BY id;

CREATE TABLE mv_merge ENGINE = Merge(currentDatabase(), '^mv_t');
SELECT _table, id, x FROM mv_merge ORDER BY id;

CREATE TABLE mv_a1 (id UInt32, x Array(UInt16)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE mv_a2 (id UInt32, x Array(UInt64)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE mv_a3 (id UInt32, x Array(String)) ENGINE = MergeTree ORDER BY id;

INSERT INTO mv_a1 VALUES (1, [1]);
INSERT INTO mv_a2 VALUES (2, [2]);
INSERT INTO mv_a3 VALUES (3, ['three']);

DESCRIBE TABLE merge(currentDatabase(), '^mv_a') SETTINGS describe_compact_output = 1;
SELECT _table, id, x FROM merge(currentDatabase(), '^mv_a') ORDER BY id;

DROP TABLE mv_merge;
DROP TABLE mv_t1;
DROP TABLE mv_t2;
DROP TABLE mv_t3;
DROP TABLE mv_a1;
DROP TABLE mv_a2;
DROP TABLE mv_a3;
