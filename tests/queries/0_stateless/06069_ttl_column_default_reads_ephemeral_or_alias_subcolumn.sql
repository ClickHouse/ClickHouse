-- Tags: zookeeper
-- zookeeper: the last case uses ReplicatedMergeTree.

-- A column TTL whose default reads a subcolumn of an EPHEMERAL or ALIAS column must not block the other TTLs and the mutations of the table.

DROP TABLE IF EXISTS t_json_compact;
CREATE TABLE t_json_compact (d Date, k UInt32, raw JSON EPHEMERAL, msg String DEFAULT raw.msg::String TTL d + INTERVAL 50 YEAR)
    ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY
    SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
INSERT INTO t_json_compact (d, k, raw) VALUES ('2000-01-01', 1, '{"msg": "old"}'), ('2050-01-01', 2, '{"msg": "new"}');
OPTIMIZE TABLE t_json_compact FINAL;
SELECT 'json compact optimize', k, msg FROM t_json_compact ORDER BY k;
ALTER TABLE t_json_compact MODIFY TTL d + INTERVAL 2 DAY SETTINGS mutations_sync = 2;
SELECT 'json compact modify ttl', k, msg FROM t_json_compact ORDER BY k;
DROP TABLE t_json_compact;

DROP TABLE IF EXISTS t_json_wide;
CREATE TABLE t_json_wide (d Date, k UInt32, raw JSON EPHEMERAL, msg String DEFAULT raw.msg::String TTL d + INTERVAL 50 YEAR)
    ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_json_wide (d, k, raw) VALUES ('2000-01-01', 1, '{"msg": "old"}'), ('2050-01-01', 2, '{"msg": "new"}');
OPTIMIZE TABLE t_json_wide FINAL;
SELECT 'json wide optimize', k, msg FROM t_json_wide ORDER BY k;
DROP TABLE t_json_wide;

DROP TABLE IF EXISTS t_alias_tuple;
CREATE TABLE t_alias_tuple (d Date, k UInt32, q String, a Tuple(x String) ALIAS tuple(q),
    w String DEFAULT a.x TTL d + INTERVAL 50 YEAR, z String DEFAULT 'zd' TTL d + INTERVAL 1 DAY)
    ENGINE = MergeTree ORDER BY k;
INSERT INTO t_alias_tuple (d, k, q, w, z) VALUES ('2000-01-01', 1, 'q', 'ww', 'zz');
OPTIMIZE TABLE t_alias_tuple FINAL;
SELECT 'alias tuple other column ttl', k, w, z FROM t_alias_tuple ORDER BY k;
DROP TABLE t_alias_tuple;

DROP TABLE IF EXISTS t_materialized;
CREATE TABLE t_materialized (d Date, k UInt32, raw JSON EPHEMERAL, m String MATERIALIZED raw.msg::String TTL d + INTERVAL 50 YEAR)
    ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY;
INSERT INTO t_materialized (d, k, raw) VALUES ('2000-01-01', 1, '{"msg": "old"}'), ('2050-01-01', 2, '{"msg": "new"}');
OPTIMIZE TABLE t_materialized FINAL;
SELECT 'materialized optimize', k, m FROM t_materialized ORDER BY k;
DROP TABLE t_materialized;

DROP TABLE IF EXISTS t_mutations;
CREATE TABLE t_mutations (d Date, k UInt32, raw JSON EPHEMERAL, msg String DEFAULT raw.msg::String TTL d + INTERVAL 50 YEAR)
    ENGINE = MergeTree ORDER BY k;
INSERT INTO t_mutations (d, k, raw) VALUES ('2000-01-01', 1, '{"msg": "old"}');
ALTER TABLE t_mutations UPDATE d = '2000-01-02' WHERE 1 SETTINGS mutations_sync = 2;
SELECT 'mutations update ttl input', k, d, msg FROM t_mutations ORDER BY k;
ALTER TABLE t_mutations MATERIALIZE TTL SETTINGS mutations_sync = 2;
SELECT 'mutations materialize ttl', k, d, msg FROM t_mutations ORDER BY k;
DROP TABLE t_mutations;

DROP TABLE IF EXISTS t_replicated;
CREATE TABLE t_replicated (d Date, k UInt32, raw JSON EPHEMERAL, msg String DEFAULT raw.msg::String TTL d + INTERVAL 50 YEAR)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_replicated', 'r1') ORDER BY k TTL d + INTERVAL 1 DAY;
INSERT INTO t_replicated (d, k, raw) VALUES ('2000-01-01', 1, '{"msg": "old"}'), ('2050-01-01', 2, '{"msg": "new"}');
OPTIMIZE TABLE t_replicated FINAL;
SELECT 'replicated optimize', k, msg FROM t_replicated ORDER BY k;
DROP TABLE t_replicated;
