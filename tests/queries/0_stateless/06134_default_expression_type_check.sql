-- https://github.com/ClickHouse/ClickHouse/issues/44150
-- A column default that fails every time it is computed is rejected at `CREATE`/`ALTER` time.

DROP TABLE IF EXISTS t_44150;
DROP TABLE IF EXISTS t_44150_str;
DROP TABLE IF EXISTS t_44150_expr;
DROP TABLE IF EXISTS t_44150_modify;
DROP TABLE IF EXISTS t_44150_remove;
DROP TABLE IF EXISTS t_44150_replace;
DROP TABLE IF EXISTS t_44150_reverse;
DROP TABLE IF EXISTS t_44150_add;
DROP TABLE IF EXISTS t_44150_later_add;
DROP TABLE IF EXISTS t_44150_later;
DROP TABLE IF EXISTS t_44150_twice;
DROP TABLE IF EXISTS t_44150_drop;
DROP TABLE IF EXISTS t_44150_drop_new;
DROP TABLE IF EXISTS t_44150_ttl;
DROP TABLE IF EXISTS t_44150_drop_later;
DROP TABLE IF EXISTS t_44150_alias_later;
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

-- With `compatibility` before the check, the default is accepted at `CREATE` and `ALTER`; this runs first, as `compatibility` skips the settings the session has set.
SET compatibility = '26.12';
CREATE TABLE t_44150_compat (v Array(Float32), b Float32 DEFAULT v) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_compat ADD COLUMN c Float32 DEFAULT v;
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

-- Within one `ALTER`, a type change checks the default that the earlier commands leave: a removed default leaves nothing to check.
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

-- Within one `ALTER`, a column is checked as the last command leaves it.
CREATE TABLE t_44150_later_add (k UInt8, v2 Array(Float32), o UInt8) ENGINE = MergeTree ORDER BY k;
-- A later `DROP COLUMN` of the added column leaves no default to check.
ALTER TABLE t_44150_later_add ADD COLUMN b2 Float32 DEFAULT v2, DROP COLUMN b2;
-- A later `RENAME COLUMN` keeps the default to check under the new name, also across a `DROP COLUMN` of another column.
ALTER TABLE t_44150_later_add ADD COLUMN h Float32 DEFAULT v2, RENAME COLUMN h TO h2, DROP COLUMN o; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- A `DROP COLUMN` of another column also keeps the default to check of a `Nested` column, which `flatten_nested` stores as its children.
ALTER TABLE t_44150_later_add ADD COLUMN n Nested(a Float32) DEFAULT [toFloat32(k)], DROP COLUMN o; -- { serverError TYPE_MISMATCH }
CREATE TABLE t_44150_later (k UInt8, v Array(UInt8), b String DEFAULT v) ENGINE = MergeTree ORDER BY k;
-- A `DROP COLUMN` after a `MODIFY COLUMN` of the same column is rejected.
ALTER TABLE t_44150_later MODIFY COLUMN b Float32, DROP COLUMN b; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
-- A later `REMOVE DEFAULT` leaves no default to check.
ALTER TABLE t_44150_later MODIFY COLUMN b Float32, MODIFY COLUMN b REMOVE DEFAULT;
DROP TABLE t_44150_later;
CREATE TABLE t_44150_later (k UInt8, v Array(UInt8), b String DEFAULT v) ENGINE = MergeTree ORDER BY k;
-- A later new default is checked instead of the stored one.
ALTER TABLE t_44150_later MODIFY COLUMN b Float32, MODIFY COLUMN b DEFAULT 1;
-- Two type changes of one column check its default once, with the last type.
CREATE TABLE t_44150_twice (v Array(UInt8), b String DEFAULT v) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_twice MODIFY COLUMN b Float32, MODIFY COLUMN b Array(Float64);

-- Within one `ALTER`, a column is dropped if no default reads it once the earlier commands are applied.
CREATE TABLE t_44150_drop (v Array(Float32), u Array(Float32), b String DEFAULT v, r String DEFAULT toString(u)) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_44150_drop MODIFY COLUMN b REMOVE DEFAULT, DROP COLUMN v;
ALTER TABLE t_44150_drop MODIFY COLUMN r DEFAULT '2', DROP COLUMN u;
SELECT groupArray(name) FROM (SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_44150_drop' ORDER BY name);
-- The same when a later command replaces or removes the new default.
CREATE TABLE t_44150_drop_new (k UInt8, v UInt8, w UInt8, b UInt16) ENGINE = MergeTree ORDER BY k;
ALTER TABLE t_44150_drop_new MODIFY COLUMN b DEFAULT v + 1, MODIFY COLUMN b DEFAULT 7, DROP COLUMN v;
ALTER TABLE t_44150_drop_new MODIFY COLUMN b DEFAULT w + 1, MODIFY COLUMN b REMOVE DEFAULT, DROP COLUMN w;
-- A column `TTL` computes the default that the column has after the last command in merges.
CREATE TABLE t_44150_ttl (k UInt8, ts DateTime, v UInt8, w UInt8, b UInt16 DEFAULT v + 1, c UInt16 DEFAULT w + 1, s String DEFAULT aiGenerate(toString(k)), n Nested(x UInt8, y UInt8)) ENGINE = MergeTree ORDER BY k;
ALTER TABLE t_44150_ttl MODIFY COLUMN b TTL ts + INTERVAL 1 DAY, MODIFY COLUMN b DEFAULT 7, DROP COLUMN v;
ALTER TABLE t_44150_ttl MODIFY COLUMN c TTL ts + INTERVAL 1 DAY, MODIFY COLUMN c REMOVE DEFAULT, DROP COLUMN w;
ALTER TABLE t_44150_ttl MODIFY COLUMN s TTL ts + INTERVAL 1 DAY, MODIFY COLUMN s String; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_44150_ttl MODIFY COLUMN s TTL ts + INTERVAL 1 DAY, MODIFY COLUMN s DEFAULT 'a';
INSERT INTO t_44150_ttl (k, ts) VALUES (1, now());
SELECT b, c, s FROM t_44150_ttl;
-- A column that a later command drops, also through its `Nested` parent, has no default left to compute.
ALTER TABLE t_44150_ttl ADD COLUMN e UInt8 DEFAULT 5 TTL ts + INTERVAL 1 DAY, DROP COLUMN e;
ALTER TABLE t_44150_ttl MODIFY COLUMN n.x TTL ts + INTERVAL 1 DAY, DROP COLUMN n;
ALTER TABLE t_44150_ttl MODIFY COLUMN b TTL ts + INTERVAL 2 DAY, DROP COLUMN b;

-- A new default can read a column that a later command adds, also across a `DROP COLUMN`.
CREATE TABLE t_44150_drop_later (k UInt8, v1 UInt8, v2 UInt8, v3 UInt8, v4 UInt8, v5 UInt8, v6 UInt8, b UInt16) ENGINE = MergeTree ORDER BY k;
ALTER TABLE t_44150_drop_later MODIFY COLUMN b UInt16 DEFAULT c + 1, DROP COLUMN v1, ADD COLUMN c UInt8;
ALTER TABLE t_44150_drop_later ADD COLUMN d UInt16 DEFAULT e + 1, DROP COLUMN v2, ADD COLUMN e UInt8;
-- A new default can read a dropped column that a later command adds again.
ALTER TABLE t_44150_drop_later ADD COLUMN f UInt16 DEFAULT v3 + 1, DROP COLUMN v3, ADD COLUMN v3 UInt8;
-- The same after a `RENAME COLUMN` of the column with the new default.
ALTER TABLE t_44150_drop_later ADD COLUMN h UInt16 DEFAULT i + 1, RENAME COLUMN h TO h2, DROP COLUMN v4, ADD COLUMN i UInt8;
-- The same for the columns that `flatten_nested` makes from a `Nested` column; they get its default.
ALTER TABLE t_44150_drop_later ADD COLUMN n Nested(x UInt16) DEFAULT if(j > 0, [], []), DROP COLUMN v5, ADD COLUMN j UInt8;
-- A new default cannot read a column that the same `ALTER` drops and does not add again.
ALTER TABLE t_44150_drop_later ADD COLUMN g UInt16 DEFAULT v6 + 1, DROP COLUMN v6; -- { serverError UNKNOWN_IDENTIFIER }
INSERT INTO t_44150_drop_later (k, c, e, v3, i, j) VALUES (1, 1, 2, 3, 4, 5);
SELECT b, d, f, h2, n.x FROM t_44150_drop_later;
-- The same for a new alias that a stored default reads, across a `DROP COLUMN` of another column.
CREATE TABLE t_44150_alias_later (k UInt8, a UInt8, b UInt8 ALIAS a, c UInt8 DEFAULT b, unused UInt8) ENGINE = MergeTree ORDER BY k;
ALTER TABLE t_44150_alias_later MODIFY COLUMN b UInt8 ALIAS future, DROP COLUMN unused, ADD COLUMN future UInt8;
INSERT INTO t_44150_alias_later (k, a, future) VALUES (1, 2, 3);
SELECT b, c FROM t_44150_alias_later;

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

-- A constant from a non-deterministic function can change before `INSERT`, so nothing that reads it runs; here the dictionary holds the invalid regular expression `'('`.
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

-- A lambda body that fails whenever it runs is rejected, although rows with an empty array would work.
CREATE TABLE t_44150_expr (v Array(Array(Float32)), b Array(Float32) DEFAULT arrayMap(x -> toFloat32(x), v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- In an inner lambda that the outer one captures, folded and not folded.
CREATE TABLE t_44150_expr (v Array(Array(Array(Float32))), b Array(Array(Float32)) DEFAULT arrayMap(y -> arrayMap(x -> toFloat32(x), y), v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_44150_expr (v Array(Array(Array(Float32))), k UInt8, b Array(Array(Float64)) DEFAULT arrayMap(y -> arrayMap(x -> toFloat32(x) + k, y), v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- Next to an unsafe function, which gets a placeholder.
CREATE TABLE t_44150_expr (v Array(Array(Float32)), b Array(Float64) DEFAULT arrayMap(x -> toFloat32(x) + rand(), v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- Through a column that the body captures.
CREATE TABLE t_44150_expr (v Array(UInt8), w Array(Float32), b Array(Float32) DEFAULT arrayMap(x -> toFloat32(w), v)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- In another higher-order function, over a `Map`.
CREATE TABLE t_44150_expr (m Map(String, Array(Float32)), b Map(String, Float32) DEFAULT mapApply((k, x) -> (k, toFloat32(x)), m)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- In a higher-order function with an accumulator.
CREATE TABLE t_44150_expr (v Array(Array(Float32)), b Float64 DEFAULT arrayFold((acc, x) -> acc + toFloat32(x), v, toFloat64(0))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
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
    s String,
    c1 UInt32 DEFAULT ns,
    c2 Array(UInt32) DEFAULT sa,
    c3 Float32 DEFAULT dy,
    c4 Decimal(9, 2) DEFAULT f,
    c5 Enum8('a' = 1) DEFAULT s,
    c6 JSON DEFAULT s,
    c7 IPv4 DEFAULT s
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
DROP TABLE t_44150_later_add;
DROP TABLE t_44150_later;
DROP TABLE t_44150_drop;
DROP TABLE t_44150_drop_new;
DROP TABLE t_44150_ttl;
DROP TABLE t_44150_drop_later;
DROP TABLE t_44150_alias_later;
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
DROP TABLE t_44150_twice;
DROP DICTIONARY d_44150;
DROP DICTIONARY d_44150_paren;
DROP TABLE t_44150_paren_src;
