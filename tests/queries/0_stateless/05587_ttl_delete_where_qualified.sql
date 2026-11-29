-- Tags: no-replicated-database, need-query-parameters
-- A table name in a TTL `DELETE WHERE v IN ttl_src_05587` was stored unqualified, while the TTL is analyzed without
-- the session database: `CREATE TABLE` failed with `UNKNOWN_TABLE` outside the `default` database, and in it every
-- TTL merge failed with `UNKNOWN_DATABASE`, so the expired rows were kept forever.

DROP TABLE IF EXISTS ttl_src_05587;
DROP TABLE IF EXISTS ttl_tw_05587;
DROP TABLE IF EXISTS ttl_sub_05587;
DROP TABLE IF EXISTS ttl_cte_05587;
DROP TABLE IF EXISTS ttl_dict_05587;
DROP TABLE IF EXISTS ttl_snapshot_05587;
DROP DICTIONARY IF EXISTS ttl_dct_05587;
DROP TABLE IF EXISTS ttl_dct_src_05587;

CREATE TABLE ttl_src_05587 (v UInt64) ENGINE = MergeTree ORDER BY v;
INSERT INTO ttl_src_05587 VALUES (100), (200);

CREATE TABLE ttl_tw_05587 (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND DELETE WHERE v IN ttl_src_05587;

-- The stored definition names the table with the database of the session.
SELECT countSubstrings(create_table_query, currentDatabase() || '.ttl_src_05587') AS stored_qualified
FROM system.tables WHERE database = currentDatabase() AND name = 'ttl_tw_05587';

-- Ten expired rows, of which only `v = 100` matches the predicate.
INSERT INTO ttl_tw_05587 SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(10);

OPTIMIZE TABLE ttl_tw_05587 FINAL;
SELECT count() AS rows_after_ttl_delete, countIf(v = 100) AS matching_rows_left FROM ttl_tw_05587;

-- The same for a table name inside a subquery.
CREATE TABLE ttl_sub_05587 (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND DELETE WHERE v IN (SELECT v FROM ttl_src_05587);

SELECT countSubstrings(create_table_query, currentDatabase() || '.ttl_src_05587') AS stored_qualified
FROM system.tables WHERE database = currentDatabase() AND name = 'ttl_sub_05587';

INSERT INTO ttl_sub_05587 SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(10);
OPTIMIZE TABLE ttl_sub_05587 FINAL;
SELECT count() AS rows_after_ttl_delete, countIf(v = 100) AS matching_rows_left FROM ttl_sub_05587;

-- The same for a table name inside a common table expression, whose own name is not a table.
CREATE TABLE ttl_cte_05587 (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND DELETE WHERE v IN (WITH t AS (SELECT v FROM ttl_src_05587) SELECT v FROM t);

SELECT countSubstrings(create_table_query, currentDatabase() || '.ttl_src_05587') AS stored_qualified
FROM system.tables WHERE database = currentDatabase() AND name = 'ttl_cte_05587';

INSERT INTO ttl_cte_05587 SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(10);
OPTIMIZE TABLE ttl_cte_05587 FINAL;
SELECT count() AS rows_after_ttl_delete, countIf(v = 100) AS matching_rows_left FROM ttl_cte_05587;

-- The same for a DDL dictionary name.
CREATE TABLE ttl_dct_src_05587 (v UInt64, x UInt8) ENGINE = MergeTree ORDER BY v;
INSERT INTO ttl_dct_src_05587 VALUES (100, 1), (200, 1);
CREATE DICTIONARY ttl_dct_05587 (v UInt64, x UInt8) PRIMARY KEY v
    SOURCE(CLICKHOUSE(TABLE 'ttl_dct_src_05587' DB currentDatabase())) LAYOUT(HASHED()) LIFETIME(0);

CREATE TABLE ttl_dict_05587 (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND DELETE WHERE dictGetOrDefault('ttl_dct_05587', 'x', v, 0) = 1;

SELECT countSubstrings(create_table_query, currentDatabase() || '.ttl_dct_05587') AS stored_qualified
FROM system.tables WHERE database = currentDatabase() AND name = 'ttl_dict_05587';

INSERT INTO ttl_dict_05587 SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(10);
OPTIMIZE TABLE ttl_dict_05587 FINAL;
SELECT count() AS rows_after_ttl_delete, countIf(v = 100) AS matching_rows_left FROM ttl_dict_05587;

-- A short `ATTACH` from another database replays the stored definition as it is.
CREATE TABLE ttl_snapshot_05587 ENGINE = Memory AS
SELECT create_table_query AS q FROM system.tables WHERE database = currentDatabase() AND name = 'ttl_tw_05587';

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
USE {CLICKHOUSE_DATABASE_1:Identifier};
DETACH TABLE {CLICKHOUSE_DATABASE:Identifier}.ttl_tw_05587;
ATTACH TABLE {CLICKHOUSE_DATABASE:Identifier}.ttl_tw_05587;
USE {CLICKHOUSE_DATABASE:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

SELECT create_table_query = (SELECT q FROM ttl_snapshot_05587) AS unchanged_after_attach
FROM system.tables WHERE database = currentDatabase() AND name = 'ttl_tw_05587';

DROP TABLE ttl_snapshot_05587;
DROP TABLE ttl_dict_05587;
DROP DICTIONARY ttl_dct_05587;
DROP TABLE ttl_dct_src_05587;
DROP TABLE ttl_cte_05587;
DROP TABLE ttl_sub_05587;
DROP TABLE ttl_tw_05587;
DROP TABLE ttl_src_05587;
