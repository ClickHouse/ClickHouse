-- MODIFY COLUMN that turns a stored column into ALIAS or EPHEMERAL of another type changes metadata only.

SET mutations_sync = 2;

DROP TABLE IF EXISTS t_alias_type;
DROP TABLE IF EXISTS t_ephemeral_type;
DROP TABLE IF EXISTS t_lc_alias_type;
DROP TABLE IF EXISTS t_alias_and_conversion;

CREATE TABLE t_alias_type (a Int32, b Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_type VALUES (1, 10);
ALTER TABLE t_alias_type MODIFY COLUMN b Int64 ALIAS a + 100;
SELECT a, b, toTypeName(b) FROM t_alias_type;
SELECT type, default_kind, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_type' AND name = 'b';
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_alias_type';
DETACH TABLE t_alias_type;
ATTACH TABLE t_alias_type;
SELECT a, b, toTypeName(b) FROM t_alias_type;

CREATE TABLE t_ephemeral_type (a Int32, b Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_ephemeral_type VALUES (1, 10);
ALTER TABLE t_ephemeral_type MODIFY COLUMN b Int64 EPHEMERAL;
INSERT INTO t_ephemeral_type (a, b) VALUES (2, 5);
SELECT a FROM t_ephemeral_type ORDER BY a;
SELECT type, default_kind FROM system.columns WHERE database = currentDatabase() AND table = 't_ephemeral_type' AND name = 'b';

CREATE TABLE t_lc_alias_type (a Int32, b LowCardinality(String)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_lc_alias_type VALUES (1, 'x');
ALTER TABLE t_lc_alias_type MODIFY COLUMN b Int64 ALIAS a + 100 SETTINGS allow_non_metadata_alters = 0;
SELECT a, b FROM t_lc_alias_type;

CREATE TABLE t_alias_and_conversion (a Int32, b Int32, c Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_and_conversion VALUES (1, 10, 20);
ALTER TABLE t_alias_and_conversion MODIFY COLUMN b Int64 ALIAS a + 100, MODIFY COLUMN c Int64;
SELECT a, b, c, toTypeName(c) FROM t_alias_and_conversion;

DROP TABLE t_alias_type;
DROP TABLE t_ephemeral_type;
DROP TABLE t_lc_alias_type;
DROP TABLE t_alias_and_conversion;
