-- Identifiers that differ only in where the dot falls must not share an AST tree hash.
-- `t.x` is column `x` of `t`, while `` `t.x` `` is column `t.x` of `u`.

SELECT * FROM
(
    SELECT * FROM view(SELECT t.x FROM (SELECT 1 AS x) AS t, (SELECT 2 AS `t.x`) AS u)
    UNION ALL
    SELECT * FROM view(SELECT `t.x` FROM (SELECT 1 AS x) AS t, (SELECT 2 AS `t.x`) AS u)
)
ORDER BY ALL;

SELECT t.x FROM (SELECT 1 AS x) AS t, (SELECT 2 AS `t.x`) AS u SETTINGS use_query_cache = 1;
SELECT `t.x` FROM (SELECT 1 AS x) AS t, (SELECT 2 AS `t.x`) AS u SETTINGS use_query_cache = 1;

-- `system.one` is table `one` of database `system`, while `` `system.one` `` is a table of the current database.
CREATE TABLE `system.one` (dummy UInt8) ENGINE = Memory;
INSERT INTO `system.one` VALUES (5);

SELECT * FROM
(
    SELECT * FROM view(SELECT dummy FROM `system.one`)
    UNION ALL
    SELECT * FROM view(SELECT dummy FROM system.one)
)
ORDER BY ALL;

SELECT dummy FROM `system.one` SETTINGS use_query_cache = 1, query_cache_system_table_handling = 'save';
SELECT dummy FROM system.one SETTINGS use_query_cache = 1, query_cache_system_table_handling = 'save';

-- A table path `db.ns.t` is formatted as ``db.`ns.t` ``, which must parse back to the same tree hash.
CREATE TABLE `ns.t` (x UInt8) ENGINE = Memory;
INSERT INTO `ns.t` VALUES (3);
SELECT x FROM {CLICKHOUSE_DATABASE:Identifier}.ns.t SETTINGS enable_table_namespaces = 1;
