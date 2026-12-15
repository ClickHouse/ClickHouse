-- A `DEFAULT`/`MATERIALIZED`/`ALIAS`/`EPHEMERAL` expression that fails every time it is computed (e.g. its type cannot be
-- converted to the declared column type) is rejected at `CREATE`/`ALTER` time, not deferred to `SELECT`/`INSERT`.
-- Tables stored before the check: `06135_default_expression_type_check_stored_definition`.
-- https://github.com/ClickHouse/ClickHouse/issues/44150

DROP TABLE IF EXISTS t_44150;
DROP TABLE IF EXISTS t_44150_str;
DROP TABLE IF EXISTS t_44150_modify;
DROP TABLE IF EXISTS t_44150_nested;
DROP TABLE IF EXISTS t_44150_alter;
DROP TABLE IF EXISTS t_44150_expr;
DROP TABLE IF EXISTS t_44150_safe;
DROP TABLE IF EXISTS t_44150_lambda;
DROP TABLE IF EXISTS t_44150_values;
DROP TABLE IF EXISTS t_44150_allowed;
DROP TABLE IF EXISTS t_44150_branch;
DROP TABLE IF EXISTS t_44150_compat;
DROP TABLE IF EXISTS t_44150_sphere;
DROP VIEW IF EXISTS v_44150;
DROP VIEW IF EXISTS mv_44150;
DROP TABLE IF EXISTS t_44150_mv_src;
DROP TABLE IF EXISTS t_44150_mv_dst;
DROP DICTIONARY IF EXISTS d_44150;

-- A `compatibility` with an earlier version turns the check off. It changes only settings the session has not set
-- itself, so it comes before any `SET allow_default_expressions_that_always_fail` in this test.
SET compatibility = '26.12';
CREATE TABLE t_44150_compat (v Array(Float32), b Float32 DEFAULT v) ENGINE = MergeTree ORDER BY tuple();
SET compatibility = '';

-- Structurally-impossible cast (`Array(Float32)` -> `Float32`): rejected at `CREATE`, for every kind of default.
CREATE TABLE t_44150 (vector Array(Float32), bad Float32 MATERIALIZED vector) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150 (vector Array(Float32), bad Float32 DEFAULT vector) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150 (vector Array(Float32), bad Float32 ALIAS vector) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150 (vector Array(Float32), bad Float32 EPHEMERAL vector) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- ... and at `ALTER ADD COLUMN`.
CREATE TABLE t_44150 (vector Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150 ADD COLUMN bad Float32 MATERIALIZED vector; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A compatible expression still works.
ALTER TABLE t_44150 ADD COLUMN first Float32 MATERIALIZED vector[1];
INSERT INTO t_44150 VALUES ([1.5, 2.5]);
SELECT first FROM t_44150;

-- ... and at `ALTER MODIFY COLUMN` that writes a new default.
ALTER TABLE t_44150 MODIFY COLUMN first Float32 MATERIALIZED vector; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Content-dependent cast (`String` -> `UInt32`) stays allowed (fails only on bad data).
CREATE TABLE t_44150_str (str String, n UInt32 MATERIALIZED str) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_44150_str(str) VALUES ('123');
SELECT n FROM t_44150_str;

-- A type-only `ALTER MODIFY COLUMN` keeps the existing default, which must convert to the new type.
-- Converting the data (`String` -> `Float32`) is content-dependent and allowed, but `vector` cannot become `Float32`.
CREATE TABLE t_44150_modify (vector Array(Float32), s String DEFAULT vector) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_modify MODIFY COLUMN s Float32; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A type-only `MODIFY COLUMN` whose existing default is a content-dependent cast stays allowed.
ALTER TABLE t_44150_modify MODIFY COLUMN s String DEFAULT toString(length(vector));
ALTER TABLE t_44150_modify MODIFY COLUMN s UInt64;
INSERT INTO t_44150_modify (vector) VALUES ([1, 2, 3]);
SELECT s FROM t_44150_modify;

-- A later command of the same `ALTER` sees the default as the earlier ones leave it: a type change checks the default
-- the column has at that point, not the one stored before the `ALTER`.
-- A removed default leaves nothing to check.
CREATE TABLE t_44150_remove (v Array(Float32), b String DEFAULT v) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_remove MODIFY COLUMN b REMOVE DEFAULT, MODIFY COLUMN b Float32;
INSERT INTO t_44150_remove (v) VALUES ([1]);
SELECT b FROM t_44150_remove;

-- A replaced default is checked instead of the old one: here it is accepted ...
CREATE TABLE t_44150_replace (v Array(Float32), b String DEFAULT v) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_replace MODIFY COLUMN b DEFAULT v[1], MODIFY COLUMN b Float32;
INSERT INTO t_44150_replace (v) VALUES ([1]);
SELECT b FROM t_44150_replace;

-- ... and here rejected, although the old default converts.
CREATE TABLE t_44150_reverse (v Array(Float32), b String DEFAULT '1') ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_reverse MODIFY COLUMN b DEFAULT v, MODIFY COLUMN b Float32; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- `MATERIALIZED` and `ALIAS` are removed the same way.
CREATE TABLE t_44150_remove_materialized (v Array(Float32), b String MATERIALIZED v) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_remove_materialized MODIFY COLUMN b REMOVE MATERIALIZED, MODIFY COLUMN b Float32;
INSERT INTO t_44150_remove_materialized (v) VALUES ([1]);
SELECT b FROM t_44150_remove_materialized;

CREATE TABLE t_44150_remove_alias (v Array(Float32), b String ALIAS v) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_remove_alias MODIFY COLUMN b REMOVE ALIAS, MODIFY COLUMN b Float32;
INSERT INTO t_44150_remove_alias (v) VALUES ([1]);
SELECT b FROM t_44150_remove_alias;

-- The same for `DROP COLUMN`: a column is dropped if no default reads it once the earlier commands are applied.
CREATE TABLE t_44150_drop (v Array(Float32), w Array(Float32), b String DEFAULT v, e String DEFAULT '1') ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_drop MODIFY COLUMN b REMOVE DEFAULT, DROP COLUMN v;
ALTER TABLE t_44150_drop MODIFY COLUMN e DEFAULT toString(w), DROP COLUMN w; -- { serverError ILLEGAL_COLUMN }
SELECT groupArray(name) FROM (SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_44150_drop' ORDER BY name);

-- An impossible conversion nested in a composite type is found only when the conversion is executed.
CREATE TABLE t_44150_nested (src Tuple(Array(Float32)), dst Tuple(Float32) DEFAULT src) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A possible conversion nested in a composite type stays allowed.
CREATE TABLE t_44150_nested (src Tuple(Array(Float32)), dst Tuple(String) DEFAULT src) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_44150_nested (src) VALUES (([1.5],));
SELECT dst FROM t_44150_nested;

-- Not only the conversion to the column type: any part of the expression that always fails is found.
CREATE TABLE t_44150_expr (v Array(Float32), b Float32 DEFAULT CAST(v AS Float32)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150_expr (v Array(Float32), b Float64 DEFAULT toFloat32(v) + 1) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150_expr (c0 String, c1 Int8, a UInt8 ALIAS c0 = c1) ENGINE = MergeTree ORDER BY tuple(); -- { serverError NO_COMMON_TYPE }

-- The arguments of `if` and the like fail every time too, even if no row needs them: they are checked.
CREATE TABLE t_44150_expr (v Array(Float32), s Float32 DEFAULT if(length(v) > 100, toFloat32(v), 0)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150_expr (v Array(Float32), n Nullable(UInt64), s UInt64 DEFAULT ifNull(n, toUInt64(v))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150_expr (k UInt64, v Array(Float32), s Float32 DEFAULT CASE k WHEN 1 THEN toFloat32(v) ELSE 0 END) ENGINE = MergeTree ORDER BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The failing default is found wherever it is.
CREATE TABLE t_44150_expr (v Array(Float32), ok Float32 DEFAULT v[1], bad Float32 DEFAULT v) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150_alter (v Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_alter ADD COLUMN ok Float32 DEFAULT v[1], ADD COLUMN bad Float32 DEFAULT v; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
ALTER TABLE t_44150_alter ADD COLUMN ok Float32 DEFAULT v[1];
-- A `MODIFY COLUMN` of only the default keeps the type of the column.
ALTER TABLE t_44150_alter MODIFY COLUMN ok DEFAULT v; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A function that may not run at DDL time is not executed: one that is not evaluated during constant folding
-- (`aiGenerate`), and one that is not deterministic (`rand`, `dictGet`). What stands for it has no value: `intDiv` by it
-- does not divide by a made-up zero. The dictionary is never loaded.
CREATE DICTIONARY d_44150 (k UInt64, v String) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE t_44150_safe
(
    k UInt64,
    x String,
    a String DEFAULT aiGenerate(x),
    r UInt64 DEFAULT intDiv(k, rand()),
    d String DEFAULT dictGet('d_44150', 'v', k),
    o String DEFAULT dictGetOrDefault('d_44150', 'v', k, toString(k))
) ENGINE = MergeTree ORDER BY k;
-- Its arguments are executed, though: one that always fails fails every query that computes the column.
CREATE TABLE t_44150_expr (k UInt64, v Array(Float32), o String DEFAULT dictGetOrDefault('d_44150', 'v', k, toString(toFloat32(v)))) ENGINE = MergeTree ORDER BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A lambda is as safe as its body, and a function that applies an unsafe lambda is not executed either: with constant
-- arguments it would run the body on the constant data even without rows (here: `aiGenerate`, requiring credentials).
CREATE TABLE t_44150_lambda
(
    k UInt64,
    keys Array(UInt64),
    m Array(UInt64) DEFAULT arrayMap(x -> x + rand(x) + k, keys),
    g Array(String) DEFAULT arrayMap(y -> aiGenerate(y), ['p']),
    e Array(String) DEFAULT arrayMap(y -> dictGet('d_44150', 'v', y), keys)
) ENGINE = MergeTree ORDER BY k;
SELECT status FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd_44150';
-- A safe lambda is executed: here the conversion of its result to the column type fails every time.
CREATE TABLE t_44150_expr (v Array(Float32), b Float32 DEFAULT arrayMap(x -> x, v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- The other arguments of a function that applies an unsafe lambda are executed.
CREATE TABLE t_44150_expr (v Array(Float32), b Array(Float64) DEFAULT arrayMap(x -> x + rand(x), [toFloat32(v)])) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Conversions that fail only for some values stay allowed.
CREATE TABLE t_44150_values
(
    ns Nullable(String),
    sa Array(String),
    dy Dynamic,
    f Float64,
    c1 UInt32 DEFAULT ns,
    c2 Array(UInt32) DEFAULT sa,
    c3 Float32 DEFAULT dy,
    c4 Decimal(9, 2) DEFAULT f
) ENGINE = MergeTree ORDER BY tuple();
SELECT 'values accepted';

-- The setting turns the check off; the default then fails when it is computed, even in a branch that no row takes:
-- an `INSERT` computes the header of the defaults first.
SET allow_default_expressions_that_always_fail = 1;
CREATE TABLE t_44150_allowed (v Array(Float32), b Float32 DEFAULT v) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_44150_branch (v Array(Float32), s Float32 DEFAULT if(length(v) > 100, toFloat32(v), 0)) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_alter ADD COLUMN bad Float32 DEFAULT v;
SET allow_default_expressions_that_always_fail = 0;
INSERT INTO t_44150_allowed (v) VALUES ([1]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
INSERT INTO t_44150_branch (v) VALUES ([1]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The structure of a table function is not checked: the default is computed only for the fields missing from the data.
SELECT * FROM format(CSV, 'v Array(Float32), b Float32 DEFAULT v', '"[1]",2');

-- An ordinary view and a `TO` materialized view never compute their column defaults, so a default there that would
-- always fail is not rejected.
CREATE VIEW v_44150 (v Array(Float32), b Float32 DEFAULT v) AS SELECT [toFloat32(1)] AS v, toFloat32(2) AS b;
CREATE TABLE t_44150_mv_src (v Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_44150_mv_dst (v Array(Float32), b Float32) ENGINE = MergeTree ORDER BY tuple();
CREATE MATERIALIZED VIEW mv_44150 TO t_44150_mv_dst (v Array(Float32), b Float32 DEFAULT v) AS SELECT v, toFloat32(0) AS b FROM t_44150_mv_src;

-- The statements of the issue: the first is rejected now, the corrected one works.
CREATE TABLE t_44150_sphere (id UInt64, vector Array(Float32)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_44150_sphere ADD COLUMN vector16 Float32 MATERIALIZED arrayMap(x -> reinterpretAsFloat32(bitAnd(reinterpretAsUInt32(x), 0xFFFF0000)), vector); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
ALTER TABLE t_44150_sphere ADD COLUMN vector16 Array(Float32) MATERIALIZED arrayMap(x -> reinterpretAsFloat32(bitAnd(reinterpretAsUInt32(x), 0xFFFF0000)), vector);
INSERT INTO t_44150_sphere (id, vector) VALUES (1, [1.5]);
SELECT vector16 FROM t_44150_sphere;

DROP TABLE t_44150;
DROP TABLE t_44150_str;
DROP TABLE t_44150_modify;
DROP TABLE t_44150_remove;
DROP TABLE t_44150_replace;
DROP TABLE t_44150_reverse;
DROP TABLE t_44150_remove_materialized;
DROP TABLE t_44150_remove_alias;
DROP TABLE t_44150_drop;
DROP TABLE t_44150_nested;
DROP TABLE t_44150_alter;
DROP TABLE t_44150_safe;
DROP TABLE t_44150_lambda;
DROP TABLE t_44150_values;
DROP TABLE t_44150_allowed;
DROP TABLE t_44150_branch;
DROP TABLE t_44150_compat;
DROP TABLE t_44150_sphere;
DROP VIEW v_44150;
DROP VIEW mv_44150;
DROP TABLE t_44150_mv_src;
DROP TABLE t_44150_mv_dst;
DROP DICTIONARY d_44150;
