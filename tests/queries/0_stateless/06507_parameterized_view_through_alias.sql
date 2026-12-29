-- A parameterized view can be called through an `Alias` table and through an `Overlay` database
-- (https://github.com/ClickHouse/ClickHouse/issues/147610).

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE mt (k UInt32, v String) ENGINE = MergeTree ORDER BY k;
INSERT INTO mt VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd');
CREATE VIEW vp AS SELECT k, v FROM mt WHERE k >= {x:UInt32};
-- The outer alias is created first, because an `Alias` of an existing `Alias` is refused.
CREATE TABLE vp_alias_2 ENGINE = Alias('vp_alias');
CREATE TABLE vp_alias ENGINE = Alias('vp');
CREATE TABLE mt_alias ENGINE = Alias('mt');
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay({CLICKHOUSE_DATABASE:String});

SELECT '-- alias';
SELECT vp_alias.k, v FROM vp_alias(x = 3) ORDER BY k;
SELECT '-- the same view with two values, also through an alias of an alias';
SELECT * FROM (SELECT 'one alias' AS source, * FROM vp_alias(x = 4) UNION ALL SELECT 'two aliases', * FROM vp_alias_2(x = 3)) ORDER BY ALL;
SELECT '-- overlay';
USE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT vp.k, v FROM vp(x = 3) ORDER BY k;
USE {CLICKHOUSE_DATABASE:Identifier};

SELECT '-- describe';
DESCRIBE TABLE vp_alias(x = 3);
SELECT '-- a table function wins over an alias of the same name';
CREATE TABLE numbers ENGINE = Alias('vp');
DESCRIBE TABLE numbers(3);
DROP TABLE numbers;

SELECT '-- a name with a dot';
CREATE TABLE `vp.dot_alias` ENGINE = Alias('vp');
SELECT k FROM `vp.dot_alias`(x = 4);
DESCRIBE TABLE `vp.dot_alias`(x = 4);
CREATE VIEW `vp.dot` AS SELECT k FROM mt WHERE k >= {x:UInt32};
USE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT k FROM `vp.dot`(x = 4);
USE {CLICKHOUSE_DATABASE:Identifier};

SELECT '-- insert select';
CREATE TABLE d (k UInt32, v String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/d', '1') ORDER BY k;
INSERT INTO d SELECT * FROM vp_alias(x = 3) SETTINGS parallel_distributed_insert_select = 2;
INSERT INTO d SELECT k + 10, v FROM `vp.dot_alias`(x = 4) SETTINGS parallel_distributed_insert_select = 2;
SELECT * FROM d ORDER BY k;

SELECT '-- the other server gets the name of the alias with its database';
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), mt) WHERE k IN (SELECT k FROM vp_alias(x = 3));

SELECT '-- row policies of the alias and of the view';
CREATE ROW POLICY policy_view_06507 ON vp USING k != 1 TO CURRENT_USER;
CREATE ROW POLICY policy_alias_06507 ON vp_alias USING k != 4 TO CURRENT_USER;
SELECT 'view', groupArraySorted(10)(k) FROM vp(x = 1);
SELECT 'alias', groupArraySorted(10)(k) FROM vp_alias(x = 1);
SELECT 'alias of the alias', groupArraySorted(10)(k) FROM vp_alias_2(x = 1);
USE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE ROW POLICY policy_overlay_06507 ON vp USING k != 3 TO CURRENT_USER;
SELECT 'overlay', groupArraySorted(10)(k) FROM vp(x = 1);
DROP ROW POLICY policy_overlay_06507 ON vp;
USE {CLICKHOUSE_DATABASE:Identifier};
DROP ROW POLICY policy_view_06507 ON vp;
DROP ROW POLICY policy_alias_06507 ON vp_alias;

-- An alias of a table is not a function.
SELECT * FROM mt_alias(x = 1); -- { serverError UNKNOWN_FUNCTION }
DESCRIBE TABLE mt_alias(x = 1); -- { serverError UNKNOWN_FUNCTION }

-- `LATERAL` over a view that is not inlined is refused, also through an alias.
CREATE VIEW vq AS SELECT k, generateUUIDv4() AS u FROM mt;
CREATE TABLE vq_alias ENGINE = Alias('vq');
SET enable_lateral_join = 1, allow_experimental_correlated_subqueries = 1;
SELECT count() FROM mt AS l INNER JOIN LATERAL (SELECT v FROM vp(x = 1) WHERE k = l.k) AS r ON 1; -- { serverError NOT_IMPLEMENTED }
SELECT count() FROM mt AS l INNER JOIN LATERAL (SELECT v FROM vp_alias(x = 1) WHERE k = l.k) AS r ON 1; -- { serverError NOT_IMPLEMENTED }
SELECT count() FROM mt AS l INNER JOIN LATERAL (SELECT u FROM vq_alias WHERE k = l.k) AS r ON 1; -- { serverError NOT_IMPLEMENTED }

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE vq_alias, vq, d, mt_alias, `vp.dot_alias`, `vp.dot`, vp_alias_2, vp_alias, vp, mt SYNC;
