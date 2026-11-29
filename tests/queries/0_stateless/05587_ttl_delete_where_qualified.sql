-- Tags: no-replicated-database
-- A table name in a TTL `DELETE WHERE v IN ttl_src_05587` was stored unqualified, while the TTL is analyzed in the
-- global context, which has no session database: `CREATE TABLE` failed with `UNKNOWN_TABLE` outside the `default`
-- database, and in it every TTL merge failed with `UNKNOWN_DATABASE`, so the expired rows were kept forever.

DROP TABLE IF EXISTS ttl_src_05587;
DROP TABLE IF EXISTS ttl_tw_05587;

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

DROP TABLE ttl_tw_05587;
DROP TABLE ttl_src_05587;
