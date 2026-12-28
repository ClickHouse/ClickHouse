-- A part that does not store a column computes it from its default expression, and so does a projection built for the part:
-- a change of the expression of a column that a projection computes from is rejected, as the projection would keep the old values.

DROP TABLE IF EXISTS t_projection_default;

CREATE TABLE t_projection_default (id UInt64, dt DateTime('UTC'))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_projection_default SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR FROM numbers(5);
ALTER TABLE t_projection_default ADD COLUMN d DateTime('UTC') DEFAULT dt;
ALTER TABLE t_projection_default ADD COLUMN h UInt8 DEFAULT toHour(d);
ALTER TABLE t_projection_default ADD COLUMN m UInt8 MATERIALIZED toMinute(dt);
ALTER TABLE t_projection_default ADD COLUMN other UInt8 DEFAULT 1;
ALTER TABLE t_projection_default ADD PROJECTION p (SELECT h, m, count() GROUP BY h, m);
ALTER TABLE t_projection_default MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;

SELECT '--- the default of a column the projection computes from';
ALTER TABLE t_projection_default MODIFY COLUMN h UInt8 DEFAULT toHour(d) + 10; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_default MODIFY COLUMN h REMOVE DEFAULT; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_default MODIFY COLUMN m UInt8 MATERIALIZED toMinute(dt) + 1; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT '--- the default of a column that the default of such a column reads';
ALTER TABLE t_projection_default MODIFY COLUMN d DateTime('UTC') DEFAULT dt + INTERVAL 10 HOUR; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT '--- the same results with and without the projection';
SELECT groupArray(h) FROM (SELECT h, count() FROM t_projection_default GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT h, count() FROM t_projection_default GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;

SELECT '--- other changes are allowed';
ALTER TABLE t_projection_default MODIFY COLUMN other UInt8 DEFAULT 2;
ALTER TABLE t_projection_default MODIFY COLUMN h COMMENT 'hour';
ALTER TABLE t_projection_default MODIFY COLUMN h UInt8 DEFAULT toHour(d);
-- A rename renames the column in the expressions that read it, which keeps the values.
ALTER TABLE t_projection_default RENAME COLUMN d TO d2;
ALTER TABLE t_projection_default RENAME COLUMN dt TO dt2;
SELECT name, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_projection_default' AND name IN ('d2', 'h') ORDER BY name;
ALTER TABLE t_projection_default DROP PROJECTION p, MODIFY COLUMN h UInt8 DEFAULT toHour(d2) + 10;
SELECT groupArray(h) FROM (SELECT h FROM t_projection_default ORDER BY h);

DROP TABLE t_projection_default;

SELECT '--- an ignored rename does not rename the column in the expression';
DROP TABLE IF EXISTS t_projection_default_rename;
CREATE TABLE t_projection_default_rename (id UInt64, x Tuple(v UInt64), c UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_projection_default_rename VALUES (1, tuple(10), 20);
ALTER TABLE t_projection_default_rename ADD COLUMN y UInt64 DEFAULT x.v;
ALTER TABLE t_projection_default_rename ADD PROJECTION p (SELECT y, count() GROUP BY y);
ALTER TABLE t_projection_default_rename MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
-- `x.v` is not a column but a subcolumn, so the rename is ignored, and the new expression reads another column.
ALTER TABLE t_projection_default_rename RENAME COLUMN IF EXISTS x.v TO c, MODIFY COLUMN y UInt64 DEFAULT c; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT y FROM t_projection_default_rename GROUP BY y SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT y FROM t_projection_default_rename GROUP BY y SETTINGS optimize_use_projections = 0;
DROP TABLE t_projection_default_rename;

SELECT '--- a parameter of a lambda is not the column with its name';
DROP TABLE IF EXISTS t_projection_default_lambda;
CREATE TABLE t_projection_default_lambda
(
    id UInt64,
    x UInt64 DEFAULT 1,
    k UInt64 DEFAULT 1,
    a Array(UInt64) DEFAULT arrayMap(x -> x + k, [1, 2]),
    PROJECTION p (SELECT id, a ORDER BY id)
)
ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_projection_default_lambda MODIFY COLUMN x UInt64 DEFAULT 2;
ALTER TABLE t_projection_default_lambda MODIFY COLUMN k UInt64 DEFAULT 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT name, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_projection_default_lambda' AND name IN ('x', 'k') ORDER BY name;
DROP TABLE t_projection_default_lambda;

SELECT '--- an alias inside a lambda is not the column with its name';
DROP TABLE IF EXISTS t_projection_default_lambda_alias;
CREATE TABLE t_projection_default_lambda_alias
(
    id UInt64,
    x UInt64 DEFAULT 41,
    a Array(UInt64) DEFAULT arrayMap(y -> (1 AS x) + x, [1, 2]),
    PROJECTION p (SELECT id, a ORDER BY id)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_projection_default_lambda_alias (id) VALUES (1);
ALTER TABLE t_projection_default_lambda_alias MODIFY COLUMN x UInt64 DEFAULT 42;
SELECT a FROM t_projection_default_lambda_alias;
DROP TABLE t_projection_default_lambda_alias;

SELECT '--- a Nested table read by its name reads its members';
DROP TABLE IF EXISTS t_projection_default_nested;
CREATE TABLE t_projection_default_nested (id UInt64, `n.b` Array(UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_projection_default_nested VALUES (1, [10]);
ALTER TABLE t_projection_default_nested ADD COLUMN `n.a` Array(UInt64);
ALTER TABLE t_projection_default_nested ADD COLUMN y String DEFAULT toString(n);
ALTER TABLE t_projection_default_nested ADD PROJECTION p (SELECT y, count() GROUP BY y);
ALTER TABLE t_projection_default_nested MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_projection_default_nested MODIFY COLUMN `n.a` Array(UInt64) DEFAULT [20]; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_projection_default_nested;

SELECT '--- an ALIAS column that the default of such a column reads';
DROP TABLE IF EXISTS t_projection_default_alias;
CREATE TABLE t_projection_default_alias (id UInt64, v UInt64, al UInt64 ALIAS v + 1, y UInt64 DEFAULT al * 10, PROJECTION p (SELECT id, y ORDER BY id))
ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_projection_default_alias MODIFY COLUMN al UInt64 ALIAS v + 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_projection_default_alias;

SELECT '--- a change between DEFAULT and MATERIALIZED keeps the values';
DROP TABLE IF EXISTS t_projection_default_kind;
CREATE TABLE t_projection_default_kind (id UInt64, y UInt64 DEFAULT id + 1, PROJECTION p (SELECT y, count() GROUP BY y))
ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_projection_default_kind MODIFY COLUMN y UInt64 MATERIALIZED id + 1;
ALTER TABLE t_projection_default_kind MODIFY COLUMN y UInt64 DEFAULT id + 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT default_kind, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_projection_default_kind' AND name = 'y';
DROP TABLE t_projection_default_kind;

SELECT '--- a projection replaced in the same ALTER';
DROP TABLE IF EXISTS t_projection_default_replace;
CREATE TABLE t_projection_default_replace (id UInt64, x UInt64 DEFAULT 1, PROJECTION p (SELECT id, x ORDER BY id))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_projection_default_replace (id) VALUES (1);
ALTER TABLE t_projection_default_replace DROP PROJECTION p, MODIFY COLUMN x UInt64 DEFAULT 2, ADD PROJECTION p (SELECT id ORDER BY id) SETTINGS mutations_sync = 2;
INSERT INTO t_projection_default_replace (id) VALUES (2);
SELECT id, x FROM t_projection_default_replace ORDER BY id;
-- `CLEAR PROJECTION` keeps the projection.
ALTER TABLE t_projection_default_replace DROP PROJECTION p, ADD PROJECTION p (SELECT id, x ORDER BY id) SETTINGS mutations_sync = 2;
ALTER TABLE t_projection_default_replace CLEAR PROJECTION p, MODIFY COLUMN x UInt64 DEFAULT 3; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_projection_default_replace;

SELECT '--- a projection that only counts rows does not depend on values';
DROP TABLE IF EXISTS t_projection_default_count;
CREATE TABLE t_projection_default_count (id UInt64, x UInt8 DEFAULT 1, PROJECTION p (SELECT count()))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_projection_default_count (id) VALUES (1);
ALTER TABLE t_projection_default_count MODIFY COLUMN x UInt8 DEFAULT 2;
SELECT count() FROM t_projection_default_count SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT count() FROM t_projection_default_count SETTINGS optimize_use_projections = 0;
DROP TABLE t_projection_default_count;

SELECT '--- a stored default is not checked against the settings of the ALTER';
DROP TABLE IF EXISTS t_projection_default_codec;
SET enable_wallaby_codec = 1;
CREATE TABLE t_projection_default_codec
(
    id UInt64,
    x Float64,
    r Float64 DEFAULT arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x]),
    other UInt64 DEFAULT 1,
    PROJECTION p (SELECT id, r ORDER BY id)
)
ENGINE = MergeTree ORDER BY id;
SET enable_wallaby_codec = 0;
ALTER TABLE t_projection_default_codec ADD COLUMN y UInt8;
ALTER TABLE t_projection_default_codec MODIFY COLUMN other UInt64 DEFAULT 2;
ALTER TABLE t_projection_default_codec MODIFY COLUMN x Float64 DEFAULT 5; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_projection_default_codec' ORDER BY position;
DROP TABLE t_projection_default_codec;

SELECT '--- an alias defined in the default of another column';
DROP TABLE IF EXISTS t_projection_default_shared;
CREATE TABLE t_projection_default_shared
(
    id UInt64,
    base UInt64 DEFAULT 1,
    x UInt64 DEFAULT ((id + base AS shared) * 1),
    y UInt64 DEFAULT shared,
    f UInt64 DEFAULT arrayMap((v -> v + 1) AS inc, [id])[1],
    g UInt64 DEFAULT inc(10),
    z UInt64 DEFAULT ((id + 7 AS not_used) * 1),
    a Array(UInt64) DEFAULT arrayMap(not_used -> not_used + 1, [1]),
    other UInt64 DEFAULT 1,
    PROJECTION p (SELECT id, y, g, a ORDER BY id)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_projection_default_shared (id) VALUES (1);
SELECT y, g, a FROM t_projection_default_shared;
ALTER TABLE t_projection_default_shared MODIFY COLUMN other UInt64 DEFAULT 2;
-- The alias is changed in the default of `x`, and `y` computes another value.
ALTER TABLE t_projection_default_shared MODIFY COLUMN x UInt64 DEFAULT ((id + 100 AS shared) * 1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_default_shared MODIFY COLUMN base UInt64 DEFAULT 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_default_shared MODIFY COLUMN f UInt64 DEFAULT arrayMap((v -> v + 2) AS inc, [id])[1]; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- A parameter of a lambda is not the alias with its name, and equal aliases in two defaults do not matter if no other default uses them.
ALTER TABLE t_projection_default_shared MODIFY COLUMN z UInt64 DEFAULT ((id + 8 AS not_used) * 1);
ALTER TABLE t_projection_default_shared ADD COLUMN z2 UInt64 DEFAULT ((id + 9 AS not_used) * 1);
ALTER TABLE t_projection_default_shared MODIFY COLUMN other UInt64 DEFAULT 3;
SELECT name, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_projection_default_shared' AND name IN ('other', 'z', 'z2') ORDER BY name;
DROP TABLE t_projection_default_shared;

SELECT '--- an alias of another default that the expression does not use';
DROP TABLE IF EXISTS t_projection_default_unused;
CREATE TABLE t_projection_default_unused
(
    id UInt64,
    z UInt64 DEFAULT ((id + 7 AS x) * 1),
    w UInt64 DEFAULT ((id + 7 AS plus) * 1),
    a Array(UInt64) DEFAULT arrayMap(y -> (1 AS x) + x, [1, 2]),
    PROJECTION p (SELECT id, a ORDER BY id)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_projection_default_unused (id) VALUES (1);
ALTER TABLE t_projection_default_unused MODIFY COLUMN z UInt64 DEFAULT ((id + 8 AS x) * 1);
ALTER TABLE t_projection_default_unused MODIFY COLUMN w UInt64 DEFAULT ((id + 8 AS plus) * 1);
SELECT a FROM t_projection_default_unused;
DROP TABLE t_projection_default_unused;

SELECT '--- an alias of a constant, of a tuple, of an identifier, and an alias that uses another one';
DROP TABLE IF EXISTS t_projection_default_forms;
CREATE TABLE t_projection_default_forms
(
    id UInt64,
    c UInt64 DEFAULT ((2 AS const) * 1),
    t UInt64 DEFAULT ((id, 7) AS tup).1,
    i UInt64 DEFAULT ((id AS ident) + 1),
    n1 UInt64 DEFAULT ((id + 1 AS inner_alias) * 1),
    n2 UInt64 DEFAULT ((inner_alias + 1 AS outer_alias) * 1),
    r_const Decimal(18, 2) DEFAULT toDecimal64(1, const),
    r_tuple UInt64 DEFAULT tup.2,
    r_ident UInt64 DEFAULT ident,
    r_chain UInt64 DEFAULT outer_alias,
    PROJECTION p (SELECT id, r_const, r_tuple, r_ident, r_chain ORDER BY id)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_projection_default_forms (id) VALUES (1);
SELECT r_const, r_tuple, r_ident, r_chain FROM t_projection_default_forms;
ALTER TABLE t_projection_default_forms MODIFY COLUMN c UInt64 DEFAULT ((1 AS const) * 1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_default_forms MODIFY COLUMN t UInt64 DEFAULT ((id, 8) AS tup).1; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_default_forms MODIFY COLUMN i UInt64 DEFAULT ((id + 5 AS ident) + 1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_default_forms MODIFY COLUMN n1 UInt64 DEFAULT ((id + 2 AS inner_alias) * 1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_default_forms MODIFY COLUMN n2 UInt64 DEFAULT ((id + 3 AS outer_alias) * 1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_projection_default_forms;

SELECT '--- an alias of another default that the expression reads through an ALIAS column';
DROP TABLE IF EXISTS t_projection_default_alias_column;
CREATE TABLE t_projection_default_alias_column
(
    id UInt64,
    x UInt64 DEFAULT ((id + 1 AS shared) * 1),
    a UInt64 ALIAS shared,
    y UInt64 DEFAULT a,
    other UInt64 DEFAULT 1,
    PROJECTION p (SELECT id, y ORDER BY id)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_projection_default_alias_column (id) VALUES (1);
SELECT y FROM t_projection_default_alias_column;
ALTER TABLE t_projection_default_alias_column MODIFY COLUMN other UInt64 DEFAULT 2;
ALTER TABLE t_projection_default_alias_column MODIFY COLUMN x UInt64 DEFAULT ((id + 2 AS shared) * 1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT y FROM t_projection_default_alias_column;
DROP TABLE t_projection_default_alias_column;

SELECT '--- a chain of other names of a lambda defined in other defaults';
DROP TABLE IF EXISTS t_projection_default_lambda_chain;
CREATE TABLE t_projection_default_lambda_chain
(
    id UInt64,
    f UInt64 DEFAULT arrayMap((v -> v + 1) AS inc, [id])[1],
    g UInt64 DEFAULT arrayMap(inc AS inc2, [id])[1],
    h UInt64 DEFAULT arrayMap(inc2 AS inc3, [id])[1],
    y UInt64 DEFAULT inc3(10),
    other UInt64 DEFAULT 1,
    PROJECTION p (SELECT id, y ORDER BY id)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_projection_default_lambda_chain (id) VALUES (1);
SELECT y FROM t_projection_default_lambda_chain;
ALTER TABLE t_projection_default_lambda_chain MODIFY COLUMN other UInt64 DEFAULT 2;
ALTER TABLE t_projection_default_lambda_chain MODIFY COLUMN f UInt64 DEFAULT arrayMap((v -> v + 2) AS inc, [id])[1]; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_default_lambda_chain MODIFY COLUMN g UInt64 DEFAULT arrayMap((v -> v * 3) AS inc2, [id])[1]; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_default_lambda_chain MODIFY COLUMN h UInt64 DEFAULT arrayMap((v -> v * 4) AS inc3, [id])[1]; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT y FROM t_projection_default_lambda_chain;
DROP TABLE t_projection_default_lambda_chain;

SELECT '--- an ALIAS column of the list is its expression with `prefer_column_name_to_alias` too, and `a.b` is not a part of `a`';
DROP TABLE IF EXISTS t_projection_default_prefer_column;
SET prefer_column_name_to_alias = 1;
CREATE TABLE t_projection_default_prefer_column
(
    id UInt64,
    x UInt64 DEFAULT ((id + 1 AS shared) * 1),
    a UInt64 ALIAS shared,
    `a.b` UInt64 DEFAULT 5,
    c UInt64 ALIAS a + 1,
    y UInt64 DEFAULT c + `a.b`,
    other UInt64 DEFAULT 1,
    PROJECTION p (SELECT id, y ORDER BY id)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_projection_default_prefer_column (id) VALUES (1);
SELECT y FROM t_projection_default_prefer_column;
ALTER TABLE t_projection_default_prefer_column MODIFY COLUMN other UInt64 DEFAULT 2;
ALTER TABLE t_projection_default_prefer_column MODIFY COLUMN x UInt64 DEFAULT ((id + 2 AS shared) * 1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_default_prefer_column MODIFY COLUMN `a.b` UInt64 DEFAULT 6; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SET prefer_column_name_to_alias = 0;
DROP TABLE t_projection_default_prefer_column;

SELECT '--- another name of a lambda with two parameters';
DROP TABLE IF EXISTS t_projection_default_lambda_two;
CREATE TABLE t_projection_default_lambda_two
(
    id UInt64,
    f UInt64 DEFAULT arrayMap(((u, v) -> u + v) AS add, [id], [id])[1],
    g UInt64 DEFAULT arrayMap(add AS add2, [id], [id])[1],
    y UInt64 DEFAULT add2(10, 20),
    other UInt64 DEFAULT 1,
    PROJECTION p (SELECT id, y ORDER BY id)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_projection_default_lambda_two (id) VALUES (1);
SELECT y FROM t_projection_default_lambda_two;
ALTER TABLE t_projection_default_lambda_two MODIFY COLUMN other UInt64 DEFAULT 2;
ALTER TABLE t_projection_default_lambda_two MODIFY COLUMN f UInt64 DEFAULT arrayMap(((u, v) -> u * v) AS add, [id], [id])[1]; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_default_lambda_two MODIFY COLUMN g UInt64 DEFAULT arrayMap(((u, v) -> u - v) AS add2, [id], [id])[1]; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_projection_default_lambda_two;
