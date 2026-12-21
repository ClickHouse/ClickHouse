-- A `DEFAULT`, `MATERIALIZED` or `TTL` default expression that reads a subcolumn takes it from the column that the table
-- gives the name, also when that column is supplied: next to a `Map` column `a` and a `Tuple` column `a.key_x`, the
-- subcolumn `a.key_x.y` is the element `y` of `a.key_x`, not the value of the key `x.y` of `a`.

SELECT '-- a stored column, the element has another type than the values of the Map';
DROP TABLE IF EXISTS t_shadow_stored;
CREATE TABLE t_shadow_stored
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt8),
    d UInt64 DEFAULT `a.key_x.y`,
    m UInt64 MATERIALIZED `a.key_x.y`
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_stored (id, a, `a.key_x`) VALUES (1, map('x.y', 11), tuple(44));
INSERT INTO t_shadow_stored (id, a, `a.key_x`) SELECT 2, map('x.y', 12), tuple(45);
SELECT id, a, `a.key_x`, d, m FROM t_shadow_stored ORDER BY id;
DROP TABLE t_shadow_stored;

SELECT '-- an EPHEMERAL column, the element has another type than the values of the Map';
DROP TABLE IF EXISTS t_shadow_ephemeral_narrow;
CREATE TABLE t_shadow_ephemeral_narrow
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt8) EPHEMERAL,
    d UInt64 DEFAULT `a.key_x.y`
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_ephemeral_narrow (id, a, `a.key_x`) VALUES (1, map('x.y', 11), tuple(44));
INSERT INTO t_shadow_ephemeral_narrow (id, a, `a.key_x`) SELECT 2, map('x.y', 12), tuple(45);
SELECT id, a, d FROM t_shadow_ephemeral_narrow ORDER BY id;
DROP TABLE t_shadow_ephemeral_narrow;

SELECT '-- an EPHEMERAL column, the inserted column is Nullable';
DROP TABLE IF EXISTS t_shadow_ephemeral_nullable;
CREATE TABLE t_shadow_ephemeral_nullable
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt64) EPHEMERAL,
    d UInt64 DEFAULT `a.key_x.y`,
    m UInt64 MATERIALIZED `a.key_x.y`
)
ENGINE = MergeTree ORDER BY id;
-- A scalar subquery of a `Tuple` is `Nullable`: `insert_null_as_default` makes the inserted `a.key_x` `Nullable` too.
INSERT INTO t_shadow_ephemeral_nullable (id, a, `a.key_x`) SELECT 1, map('x.y', 11), (SELECT tuple(44));
SELECT id, a, d, m FROM t_shadow_ephemeral_nullable ORDER BY id;
DROP TABLE t_shadow_ephemeral_nullable;

SELECT '-- a stored column next to a JSON column, the inserted column is Nullable';
DROP TABLE IF EXISTS t_shadow_json_nullable;
CREATE TABLE t_shadow_json_nullable
(
    id UInt64,
    a JSON,
    `a.x` Tuple(y UInt64),
    d UInt64 DEFAULT toUInt64(`a.x.y`),
    m UInt64 MATERIALIZED toUInt64(`a.x.y`)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_json_nullable (id, a, `a.x`) SELECT 1, '{"x" : {"y" : 11}}', (SELECT tuple(88));
INSERT INTO t_shadow_json_nullable (id, a, `a.x`) SELECT 2, '{"x" : {"y" : 12}}', (SELECT tuple(99) FROM numbers(0));
SELECT id, `a.x.y`, d, m FROM t_shadow_json_nullable ORDER BY id;
DROP TABLE t_shadow_json_nullable;

SELECT '-- the value of an expired column TTL';
DROP TABLE IF EXISTS t_shadow_ttl;
CREATE TABLE t_shadow_ttl
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt64),
    d UInt64 DEFAULT `a.key_x.y` TTL if(id = 1, toDateTime('2000-01-01'), toDateTime('2100-01-01'))
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_ttl VALUES (1, map('x.y', 11), tuple(44), 100), (2, map('x.y', 12), tuple(45), 200);
OPTIMIZE TABLE t_shadow_ttl FINAL;
SELECT id, a, d FROM t_shadow_ttl ORDER BY id;
DROP TABLE t_shadow_ttl;
