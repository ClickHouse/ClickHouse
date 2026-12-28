-- MODIFY COLUMN that turns a stored column into ALIAS of another type changes metadata only.
-- It is refused when the old data would still be read: the column becomes EPHEMERAL, or a skip index or projection reads it,
-- also through a default.
-- When a later command of the same ALTER changes the column again, the data is converted as before.

SET mutations_sync = 2;
SET flatten_nested = 1;

DROP TABLE IF EXISTS t_alias_type, t_alias_conversion, t_alias_projection, t_alias_implicit_index;

CREATE TABLE t_alias_type (a Int32, b Int32, c Int32, lc LowCardinality(String), arr Array(Int32)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_type VALUES (1, 10, 20, 'x', [123]);

ALTER TABLE t_alias_type MODIFY COLUMN b Int64 EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_alias_type MODIFY COLUMN b Int64 EPHEMERAL, MODIFY COLUMN c Int64; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_alias_type MODIFY COLUMN c Int64, MODIFY COLUMN b Int64 EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_alias_type MODIFY COLUMN b Int64 ALIAS a + 100, MODIFY COLUMN b EPHEMERAL a + 100, MODIFY COLUMN c Int64; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
ALTER TABLE t_alias_type MODIFY COLUMN arr Int64 ALIAS a + 100, MODIFY COLUMN arr DEFAULT a + 100; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT name, type, default_kind, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_type' ORDER BY position;
SELECT * FROM t_alias_type;

ALTER TABLE t_alias_type MODIFY COLUMN b Int64 ALIAS a + 100, MODIFY COLUMN lc Int64 ALIAS a + 200 SETTINGS allow_non_metadata_alters = 0;
SELECT name, type, default_kind, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_type' ORDER BY position;
SELECT a, b, toTypeName(b), c, lc, arr FROM t_alias_type;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_alias_type';
DETACH TABLE t_alias_type;
ATTACH TABLE t_alias_type;
SELECT a, b, toTypeName(b), c, lc, arr FROM t_alias_type;

-- The other columns of the ALTER are converted: `c`, `d` and `e` are stored after it, and `n.b` is created again.
CREATE TABLE t_alias_conversion (a Int32, b Int32, c Int32, d Int32, e Int32, n Nested(b Int32)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_conversion VALUES (1, 10, 20, 30, 40, [50]);
ALTER TABLE t_alias_conversion MODIFY COLUMN b Int64 ALIAS a + 100, MODIFY COLUMN c Int64;
ALTER TABLE t_alias_conversion MODIFY COLUMN d Int64 ALIAS a + 100, MODIFY COLUMN d DEFAULT a + 100, MODIFY COLUMN e Int64 ALIAS a + 100, MODIFY COLUMN e MATERIALIZED a + 100;
ALTER TABLE t_alias_conversion MODIFY COLUMN `n.b` Array(Int64) ALIAS [a + 100], DROP COLUMN n, ADD COLUMN n Nested(b Int64, c Int32);
SELECT name, type, default_kind FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_conversion' ORDER BY position;
SELECT column, type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_alias_conversion' AND column IN ('c', 'd', 'e', 'n.b') AND active ORDER BY column;
SELECT a, b, c, d, e FROM t_alias_conversion;

CREATE TABLE t_alias_projection
(
    a Int32,
    b Int32,
    b_default Int32, c Int32 DEFAULT b_default,
    b_index Int32,
    b_lambda Int32, c_lambda Array(Int32) DEFAULT arrayMap(b_lambda -> b_lambda + a, [1]),
    PROJECTION p (SELECT a, b ORDER BY b),
    PROJECTION p_default (SELECT a, c ORDER BY c),
    PROJECTION p_lambda (SELECT a, c_lambda ORDER BY c_lambda),
    INDEX ix b_index TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1, alter_column_secondary_index_mode = 'throw';
INSERT INTO t_alias_projection (a, b, b_default, b_index, b_lambda) SELECT number, 100000 - number, if(number = 2, 101, 10), 10, 10 FROM numbers(10);
ALTER TABLE t_alias_projection CLEAR COLUMN c;
ALTER TABLE t_alias_projection MODIFY COLUMN b Int64 ALIAS a + 100; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_alias_projection MODIFY COLUMN b_default Int64 ALIAS a + 100; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_alias_projection MODIFY COLUMN b_index Int64 ALIAS a + 100; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_alias_projection MODIFY SETTING alter_column_secondary_index_mode = 'rebuild';
ALTER TABLE t_alias_projection MODIFY COLUMN b_index Int64 ALIAS a + 100; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- The projection reads an argument of a lambda, not the column of the same name.
ALTER TABLE t_alias_projection MODIFY COLUMN b_lambda Int64 ALIAS a + 100;
SELECT a FROM t_alias_projection WHERE c = 101;
ALTER TABLE t_alias_projection
    MODIFY COLUMN b Int64 ALIAS a + 100, DROP PROJECTION p,
    MODIFY COLUMN b_default Int64 ALIAS a + 100, DROP PROJECTION p_default,
    MODIFY COLUMN b_index Int64 ALIAS a + 100, DROP INDEX ix;
SELECT a, b, b_index, b_lambda, c_lambda FROM t_alias_projection WHERE b = 101;
SELECT a FROM t_alias_projection WHERE c = 101;
SELECT a FROM t_alias_projection WHERE b_index = 101;

CREATE TABLE t_alias_implicit_index (a Int32, b Int32) ENGINE = MergeTree ORDER BY a SETTINGS add_minmax_index_for_numeric_columns = 1;
INSERT INTO t_alias_implicit_index VALUES (1, 10);
ALTER TABLE t_alias_implicit_index MODIFY COLUMN b Int64 ALIAS a + 100; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT a, b FROM t_alias_implicit_index WHERE b = 10;

DROP TABLE t_alias_type, t_alias_conversion, t_alias_projection, t_alias_implicit_index;
