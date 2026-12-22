-- A column default that fails every time it is computed is rejected at `CREATE`/`ALTER` time.
-- https://github.com/ClickHouse/ClickHouse/issues/44150

DROP TABLE IF EXISTS t_44150;
DROP TABLE IF EXISTS t_44150_str;
DROP TABLE IF EXISTS t_44150_expr;
DROP TABLE IF EXISTS t_44150_modify;
DROP TABLE IF EXISTS t_44150_remove;
DROP TABLE IF EXISTS t_44150_replace;
DROP TABLE IF EXISTS t_44150_reverse;
DROP TABLE IF EXISTS t_44150_add;
DROP TABLE IF EXISTS t_44150_remove_materialized;
DROP TABLE IF EXISTS t_44150_remove_alias;
DROP TABLE IF EXISTS t_44150_drop;
DROP TABLE IF EXISTS t_44150_drop_later;
DROP TABLE IF EXISTS t_44150_nested;
DROP TABLE IF EXISTS t_44150_alter;
DROP TABLE IF EXISTS t_44150_safe;
DROP TABLE IF EXISTS t_44150_lambda;
DROP TABLE IF EXISTS t_44150_lambda_ok;
DROP TABLE IF EXISTS t_44150_values;
DROP TABLE IF EXISTS t_44150_allowed;
DROP TABLE IF EXISTS t_44150_branch;
DROP TABLE IF EXISTS t_44150_compat;
DROP TABLE IF EXISTS t_44150_sphere;
DROP VIEW IF EXISTS v_44150;
DROP VIEW IF EXISTS mv_44150;
DROP VIEW IF EXISTS mv_44150_inner;
DROP TABLE IF EXISTS t_44150_mv_src;
DROP TABLE IF EXISTS t_44150_mv_dst;
DROP TABLE IF EXISTS t_44150_paren;
DROP TABLE IF EXISTS t_44150_cast;
DROP DICTIONARY IF EXISTS d_44150;
DROP DICTIONARY IF EXISTS d_44150_paren;
DROP TABLE IF EXISTS t_44150_paren_src;

-- With `compatibility` set to a version before the check, the default is accepted.
-- It comes first: `compatibility` changes only the settings that the session has not set.
SET compatibility = '26.12';
CREATE TABLE t_44150_compat (v Array(Float32), b Float32 DEFAULT v) ENGINE = MergeTree ORDER BY tuple();
SET compatibility = '';

-- An impossible conversion (`Array(Float32)` -> `Float32`) is rejected at `CREATE`, for every kind of default.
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

-- A conversion that fails only for some values (`String` -> `UInt32`) stays allowed.
CREATE TABLE t_44150_str (str String, n UInt32 MATERIALIZED str) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_44150_str(str) VALUES ('123');
SELECT n FROM t_44150_str;

-- An invalid constant argument also fails every time it is computed: a regular expression, a format string.
CREATE TABLE t_44150_expr (s String, b String DEFAULT extract(s, '(')) ENGINE = MergeTree ORDER BY tuple(); -- { serverError CANNOT_COMPILE_REGEXP }
CREATE TABLE t_44150_expr (d DateTime, b String DEFAULT formatDateTime(d, '%')) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }

-- A type-only `MODIFY COLUMN` checks the existing default against the new type.
CREATE TABLE t_44150_modify (vector Array(Float32), s String DEFAULT vector) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_modify MODIFY COLUMN s Float32; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A type-only `MODIFY COLUMN` whose existing default fails only for some values stays allowed.
ALTER TABLE t_44150_modify MODIFY COLUMN s String DEFAULT toString(length(vector));
ALTER TABLE t_44150_modify MODIFY COLUMN s UInt64;
INSERT INTO t_44150_modify (vector) VALUES ([1, 2, 3]);
SELECT s FROM t_44150_modify;

-- Within one `ALTER`, a type change checks the default that the earlier commands leave.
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

-- The default of a column added by the same `ALTER` is checked against the new type too.
CREATE TABLE t_44150_add (v Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_add ADD COLUMN b String DEFAULT v, MODIFY COLUMN b Float32; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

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
CREATE TABLE t_44150_drop (v Array(Float32), w Array(Float32), u Array(Float32), y Array(Float32), b String DEFAULT v, e String DEFAULT '1', r String DEFAULT toString(u), z String DEFAULT toString(y)) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_drop MODIFY COLUMN b REMOVE DEFAULT, DROP COLUMN v;
ALTER TABLE t_44150_drop MODIFY COLUMN r DEFAULT '2', DROP COLUMN u;
ALTER TABLE t_44150_drop MODIFY COLUMN e DEFAULT toString(w), DROP COLUMN w; -- { serverError UNKNOWN_IDENTIFIER }
-- A type change keeps the stored default, which still reads the column.
ALTER TABLE t_44150_drop MODIFY COLUMN z String, DROP COLUMN y; -- { serverError ILLEGAL_COLUMN }
SELECT groupArray(name) FROM (SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_44150_drop' ORDER BY name);

-- A new default can read a column that a later command adds, also across a `DROP COLUMN`.
CREATE TABLE t_44150_drop_later (k UInt8, v1 UInt8, v2 UInt8, v3 UInt8, v4 UInt8, v5 UInt8, v6 UInt8, v7 UInt8, v8 UInt8, v9 UInt8, b UInt16, a UInt16 DEFAULT v7, o UInt16 DEFAULT v9) ENGINE = MergeTree ORDER BY k;
ALTER TABLE t_44150_drop_later MODIFY COLUMN b UInt16 DEFAULT c + 1, DROP COLUMN v1, ADD COLUMN c UInt8;
ALTER TABLE t_44150_drop_later ADD COLUMN d UInt16 DEFAULT e + 1, DROP COLUMN v2, ADD COLUMN e UInt8;
-- A new default can read a dropped column that a later command adds again ...
ALTER TABLE t_44150_drop_later ADD COLUMN f UInt16 DEFAULT v3 + 1, DROP COLUMN v3, ADD COLUMN v3 UInt8;
-- ... but not one that stays dropped.
ALTER TABLE t_44150_drop_later ADD COLUMN g UInt16 DEFAULT v4 + 1, DROP COLUMN v4; -- { serverError UNKNOWN_IDENTIFIER }
-- The same after a `RENAME COLUMN` of the column with the new default.
ALTER TABLE t_44150_drop_later ADD COLUMN h UInt16 DEFAULT i + 1, RENAME COLUMN h TO h2, DROP COLUMN v5, ADD COLUMN i UInt8;
-- The same for the columns that `flatten_nested` makes from a `Nested` column; they get its default.
ALTER TABLE t_44150_drop_later ADD COLUMN n Nested(x UInt16) DEFAULT if(j > 0, [], []), DROP COLUMN v6, ADD COLUMN j UInt8;
-- The same for `MATERIALIZED` and `ALIAS`.
ALTER TABLE t_44150_drop_later ADD COLUMN q UInt16 MATERIALIZED r + 1, ADD COLUMN s UInt16 ALIAS r + 2, DROP COLUMN v8, ADD COLUMN r UInt8;
-- A stored default that takes the name of a dropped new column still blocks the drop of the column it reads.
ALTER TABLE t_44150_drop_later ADD COLUMN p UInt16 DEFAULT 1, DROP COLUMN p, RENAME COLUMN a TO p, DROP COLUMN v7; -- { serverError ILLEGAL_COLUMN }
-- `ADD COLUMN IF NOT EXISTS` of an existing column keeps its stored default, which still blocks the drop.
ALTER TABLE t_44150_drop_later ADD COLUMN IF NOT EXISTS o UInt16 DEFAULT 1, DROP COLUMN v9; -- { serverError ILLEGAL_COLUMN }
INSERT INTO t_44150_drop_later (k, c, e, v3, i, j, r) VALUES (1, 1, 2, 3, 4, 5, 6);
SELECT b, d, f, h2, n.x, q, s FROM t_44150_drop_later;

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

-- The arguments of `if` and similar functions are computed even if no row needs them, so they are checked too.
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

-- A function that is not suitable for constant folding or not deterministic is not executed, and no made-up value stands for it.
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

-- A function that applies an unsafe lambda is not executed either.
CREATE TABLE t_44150_lambda
(
    k UInt64,
    keys Array(UInt64),
    m Array(UInt64) DEFAULT arrayMap(x -> x + rand(x) + k, keys),
    g Array(String) DEFAULT arrayMap(y -> aiGenerate(y), ['p']),
    e Array(String) DEFAULT arrayMap(y -> dictGet('d_44150', 'v', y), keys)
) ENGINE = MergeTree ORDER BY k;
-- Nothing called `dictGet`: the dictionary is still not loaded.
SELECT status FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd_44150';

-- A constant from a non-deterministic function can change before `INSERT`, so nothing that reads it is executed.
-- Here the dictionary holds `'('`, an invalid regular expression.
CREATE TABLE t_44150_paren_src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_44150_paren_src VALUES (1, '(');
CREATE DICTIONARY d_44150_paren (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't_44150_paren_src')) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE t_44150_paren
(
    s String,
    ss Array(String),
    direct String DEFAULT extract(s, dictGetString('d_44150_paren', 'v', toUInt64(1))),
    p String DEFAULT dictGetString('d_44150_paren', 'v', toUInt64(1)),
    via_default String DEFAULT extract(s, p),
    in_body Array(String) DEFAULT arrayMap(x -> extract(x, dictGetString('d_44150_paren', 'v', toUInt64(1))), ss),
    captured Array(String) DEFAULT arrayMap(x -> extract(x, p), ss)
) ENGINE = MergeTree ORDER BY tuple();
-- With a valid pattern in the dictionary, the defaults compute.
TRUNCATE TABLE t_44150_paren_src;
INSERT INTO t_44150_paren_src VALUES (1, 'a(.)');
SYSTEM RELOAD DICTIONARY d_44150_paren;
INSERT INTO t_44150_paren (s, ss) VALUES ('xay', ['xay']);
SELECT direct, via_default, in_body, captured FROM t_44150_paren;
-- An unsafe function over a column gets an empty placeholder, so a failure above it is still found.
CREATE TABLE t_44150_expr (k UInt64, c Float32 DEFAULT [dictGetString('d_44150_paren', 'v', k)]) ENGINE = MergeTree ORDER BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- A conversion depends only on the two types, so an impossible one is found even when the value is unknown.
CREATE TABLE t_44150_expr (s String, b Float32 DEFAULT [concat(s, dictGetString('d_44150_paren', 'v', toUInt64(1)))]) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- A conversion that depends on the value is not run on it.
CREATE TABLE t_44150_cast (s String, b UInt32 DEFAULT concat(s, dictGetString('d_44150_paren', 'v', toUInt64(1)))) ENGINE = MergeTree ORDER BY tuple();

-- A safe lambda is executed: here the conversion of its result to the column type always fails.
CREATE TABLE t_44150_expr (v Array(Float32), b Float32 DEFAULT arrayMap(x -> x, v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- The other arguments of a function that applies an unsafe lambda are executed.
CREATE TABLE t_44150_expr (v Array(Float32), b Array(Float64) DEFAULT arrayMap(x -> x + rand(x), [toFloat32(v)])) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A lambda body that fails whenever it runs is rejected.
-- `[v]` always has one element.
CREATE TABLE t_44150_expr (v Array(Float32), b Array(Float32) DEFAULT arrayMap(x -> toFloat32(x), [v])) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- Also over a column, although rows with an empty array would work.
CREATE TABLE t_44150_expr (v Array(Array(Float32)), b Array(Float32) DEFAULT arrayMap(x -> toFloat32(x), v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- Also in a branch that some rows skip.
CREATE TABLE t_44150_expr (c UInt8, v Array(Float32), b Array(Float32) DEFAULT if(c, arrayMap(x -> toFloat32(x), [v]), [])) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- In an inner lambda that the outer one captures, folded and not folded.
CREATE TABLE t_44150_expr (v Array(Array(Array(Float32))), b Array(Array(Float32)) DEFAULT arrayMap(y -> arrayMap(x -> toFloat32(x), y), v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150_expr (v Array(Array(Array(Float32))), k UInt8, b Array(Array(Float64)) DEFAULT arrayMap(y -> arrayMap(x -> toFloat32(x) + k, y), v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- Next to an unsafe function, which gets a placeholder.
CREATE TABLE t_44150_expr (v Array(Array(Float32)), b Array(Float64) DEFAULT arrayMap(x -> toFloat32(x) + rand(), v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- Through a column that the body captures, in an inner lambda next to an unsafe function, with two arguments.
CREATE TABLE t_44150_expr (v Array(UInt8), w Array(Float32), b Array(Float32) DEFAULT arrayMap(x -> toFloat32(w), v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150_expr (v Array(Array(Array(Float32))), b Array(Array(Float64)) DEFAULT arrayMap(y -> arrayMap(x -> toFloat32(x) + rand(), y), v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150_expr (v Array(Array(Float32)), w Array(Float32), b Array(Float64) DEFAULT arrayMap((a, c) -> toFloat32(a) + c, v, w)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- In other higher-order functions, also over a `Map`.
CREATE TABLE t_44150_expr (m Map(String, Array(Float32)), b Map(String, Float32) DEFAULT mapApply((k, x) -> (k, toFloat32(x)), m)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150_expr (m Map(String, Array(Float32)), b Map(String, Array(Float32)) DEFAULT mapFilter((k, x) -> toFloat32(x) > 0, m)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150_expr (v Array(Array(Float32)), b Array(Array(Float32)) DEFAULT arrayFilter(x -> toFloat32(x) > 0, v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150_expr (v Array(Array(Float32)), b Array(Array(Float32)) DEFAULT arraySort(x -> toFloat32(x), v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150_expr (v Array(Array(Float32)), b Float64 DEFAULT arrayFold((acc, x) -> acc + toFloat32(x), v, toFloat64(0))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- Behind an alias, which the analysis removes.
CREATE TABLE t_44150_expr (v Array(Array(Float32)), b Array(Float32) DEFAULT arrayMap((x -> toFloat32(x)) AS f, v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- Lambda bodies that can work are accepted: nested with and without a capture, failing only for some values, in a branch, with an unsafe function.
CREATE TABLE t_44150_lambda_ok
(
    k UInt8,
    c UInt8,
    v Array(Float32),
    vv Array(Array(Float32)),
    s Array(String),
    nested_lambda Array(Array(Float64)) DEFAULT arrayMap(y -> arrayMap(x -> x + 1, y), vv),
    nested_capture Array(Array(Float64)) DEFAULT arrayMap(y -> arrayMap(x -> x + k, y), vv),
    parsed Array(UInt32) DEFAULT arrayMap(x -> toUInt32(x), s),
    branch Array(Float64) DEFAULT if(c, arrayMap(x -> x + 1, v), []),
    random Array(Float64) DEFAULT arrayMap(x -> x + rand(), v)
) ENGINE = MergeTree ORDER BY tuple();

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

-- The setting turns the check off: the default fails when it is computed instead.
SET allow_default_expressions_that_always_fail = 1;
CREATE TABLE t_44150_allowed (v Array(Float32), b Float32 DEFAULT v) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_44150_branch (v Array(Float32), s Float32 DEFAULT if(length(v) > 100, toFloat32(v), 0)) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_alter ADD COLUMN bad Float32 DEFAULT v;
SET allow_default_expressions_that_always_fail = 0;
INSERT INTO t_44150_allowed (v) VALUES ([1]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
INSERT INTO t_44150_branch (v) VALUES ([1]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The structure of a table function is not checked: the default is computed only for the fields missing from the data.
SELECT * FROM format(CSV, 'v Array(Float32), b Float32 DEFAULT v', '"[1]",2');

-- An ordinary view and a `TO` materialized view never compute their defaults, so they are not checked.
CREATE VIEW v_44150 (v Array(Float32), b Float32 DEFAULT v) AS SELECT [toFloat32(1)] AS v, toFloat32(2) AS b;
CREATE TABLE t_44150_mv_src (v Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_44150_mv_dst (v Array(Float32), b Float32) ENGINE = MergeTree ORDER BY tuple();
CREATE MATERIALIZED VIEW mv_44150 TO t_44150_mv_dst (v Array(Float32), b Float32 DEFAULT v) AS SELECT v, toFloat32(0) AS b FROM t_44150_mv_src;
-- A materialized view with an inner table computes its defaults, so it is checked.
CREATE MATERIALIZED VIEW mv_44150_inner (v Array(Float32), b Float32 DEFAULT v) ENGINE = MergeTree ORDER BY tuple() AS SELECT [toFloat32(1)] AS v; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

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
DROP TABLE t_44150_add;
DROP TABLE t_44150_remove_materialized;
DROP TABLE t_44150_remove_alias;
DROP TABLE t_44150_drop;
DROP TABLE t_44150_drop_later;
DROP TABLE t_44150_nested;
DROP TABLE t_44150_alter;
DROP TABLE t_44150_safe;
DROP TABLE t_44150_lambda;
DROP TABLE t_44150_lambda_ok;
DROP TABLE t_44150_values;
DROP TABLE t_44150_allowed;
DROP TABLE t_44150_branch;
DROP TABLE t_44150_compat;
DROP TABLE t_44150_sphere;
DROP VIEW v_44150;
DROP VIEW mv_44150;
DROP TABLE t_44150_mv_src;
DROP TABLE t_44150_mv_dst;
DROP TABLE t_44150_paren;
DROP TABLE t_44150_cast;
DROP DICTIONARY d_44150;
DROP DICTIONARY d_44150_paren;
DROP TABLE t_44150_paren_src;
