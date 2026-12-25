-- An ALTER that would change the sorting key of a projection is rejected: its parts stay sorted by the old key.
-- A column matcher in the key expands to the current columns, so adding, dropping or moving a column changes it.

DROP TABLE IF EXISTS t_projection_key_change;
CREATE TABLE t_projection_key_change (id UInt64, x UInt64, y UInt64, PROJECTION p INDEX * TYPE basic)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 128;
INSERT INTO t_projection_key_change SELECT number, number % 100, number FROM numbers(1000);
INSERT INTO t_projection_key_change SELECT number, number % 100, number FROM numbers(1000);

ALTER TABLE t_projection_key_change MODIFY COLUMN y UInt64 FIRST; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_key_change DROP COLUMN y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_key_change ADD COLUMN z UInt64; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- a no-op `ADD PROJECTION IF NOT EXISTS` of the existing projection keeps its parts
ALTER TABLE t_projection_key_change ADD PROJECTION IF NOT EXISTS p INDEX * TYPE basic, ADD COLUMN z UInt64; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- the last column stays the same, so the key does
ALTER TABLE t_projection_key_change ADD COLUMN w UInt64 FIRST;

SELECT name, sorting_key FROM system.projections WHERE database = currentDatabase() AND table = 't_projection_key_change';
OPTIMIZE TABLE t_projection_key_change FINAL;
SELECT count() FROM t_projection_key_change WHERE y = 5;

DROP TABLE IF EXISTS t_projection_key_tuple;
CREATE TABLE t_projection_key_tuple (id UInt64, x UInt64, y UInt64, PROJECTION q (SELECT id ORDER BY tuple(*)))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 128;
INSERT INTO t_projection_key_tuple SELECT number, number % 100, number FROM numbers(1000);
ALTER TABLE t_projection_key_tuple ADD COLUMN z UInt64 FIRST; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT name, sorting_key FROM system.projections WHERE database = currentDatabase() AND table = 't_projection_key_tuple';

-- Keys that do not depend on the columns are kept, so these ALTERs are allowed.
DROP TABLE IF EXISTS t_projection_key_kept;
CREATE TABLE t_projection_key_kept (id UInt64, x UInt64, PROJECTION p_all (SELECT * ORDER BY x), PROJECTION p_commit INDEX * TYPE commit_order)
ENGINE = MergeTree ORDER BY id SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, allow_commit_order_projection = 1;
INSERT INTO t_projection_key_kept SELECT number, number % 100 FROM numbers(1000);
ALTER TABLE t_projection_key_kept ADD COLUMN z UInt64;
ALTER TABLE t_projection_key_kept DROP COLUMN z;
SELECT name, sorting_key FROM system.projections WHERE database = currentDatabase() AND table = 't_projection_key_kept' ORDER BY name;

DROP TABLE t_projection_key_change;
DROP TABLE t_projection_key_tuple;
DROP TABLE t_projection_key_kept;

-- Since the analyzer describes projections, an ALIAS column in a projection WHERE or key is its expression,
-- so MODIFY COLUMN of the alias changes them.
-- W1: aggregate projection with WHERE (issue #139423)
DROP TABLE IF EXISTS t_projection_alias_where;
CREATE TABLE t_projection_alias_where (a UInt64, b UInt64, d UInt64, c UInt64 ALIAS b,
    PROJECTION p (SELECT a, count() WHERE c = 1 GROUP BY a)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_projection_alias_where (a, b, d) VALUES (1, 1, 2), (2, 2, 1);
ALTER TABLE t_projection_alias_where MODIFY COLUMN c UInt64 ALIAS d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- W1b: with MODIFY PROJECTION in the same ALTER
ALTER TABLE t_projection_alias_where MODIFY COLUMN c UInt64 ALIAS d,
    MODIFY PROJECTION p (SELECT a, count() WHERE c = 1 GROUP BY a) WITH SETTINGS (index_granularity = 128); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- allowed: the same expression, an unrelated column, a settings-only MODIFY PROJECTION
ALTER TABLE t_projection_alias_where MODIFY COLUMN c UInt64 ALIAS b COMMENT 'same expression';
ALTER TABLE t_projection_alias_where ADD COLUMN x UInt8;
ALTER TABLE t_projection_alias_where MODIFY PROJECTION p (SELECT a, count() WHERE c = 1 GROUP BY a) WITH SETTINGS (index_granularity = 128);
SELECT a, count() FROM t_projection_alias_where WHERE c = 1 GROUP BY a ORDER BY a SETTINGS optimize_use_projections = 0;
SELECT a, count() FROM t_projection_alias_where WHERE c = 1 GROUP BY a ORDER BY a SETTINGS optimize_use_projections = 1;

-- W2: normal projection with WHERE, the new target column added later (#139383 review)
DROP TABLE IF EXISTS t_projection_alias_where_late;
CREATE TABLE t_projection_alias_where_late (a UInt64, b UInt64, c UInt64 ALIAS b,
    PROJECTION p (SELECT a, c WHERE c = 1 ORDER BY a)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_projection_alias_where_late (a, b) VALUES (1, 1), (2, 2);
ALTER TABLE t_projection_alias_where_late ADD COLUMN d UInt64 DEFAULT 1;
ALTER TABLE t_projection_alias_where_late MODIFY COLUMN c UInt64 ALIAS d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT a, c FROM t_projection_alias_where_late WHERE c = 1 ORDER BY a SETTINGS optimize_use_projections = 0;
SELECT a, c FROM t_projection_alias_where_late WHERE c = 1 ORDER BY a SETTINGS optimize_use_projections = 1;

-- K1: the sorting key of a normal projection (issue #139423)
DROP TABLE IF EXISTS t_projection_alias_key;
CREATE TABLE t_projection_alias_key (a UInt64, b UInt64, c UInt64 ALIAS b,
    PROJECTION p (SELECT a, c ORDER BY c)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_projection_alias_key (a, b) VALUES (1, 1);
INSERT INTO t_projection_alias_key (a, b) VALUES (2, 2);
ALTER TABLE t_projection_alias_key ADD COLUMN d UInt64 DEFAULT 10 - b;
ALTER TABLE t_projection_alias_key MODIFY COLUMN c UInt64 ALIAS d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
OPTIMIZE TABLE t_projection_alias_key FINAL;
SELECT a, c FROM t_projection_alias_key ORDER BY c SETTINGS optimize_use_projections = 0;
SELECT a, c FROM t_projection_alias_key ORDER BY c SETTINGS optimize_use_projections = 1;

-- K3: a projection index over an ALIAS column
DROP TABLE IF EXISTS t_projection_alias_index;
CREATE TABLE t_projection_alias_index (a UInt64, b UInt64, d UInt64, c UInt64 ALIAS b, PROJECTION p INDEX c TYPE basic)
ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_projection_alias_index MODIFY COLUMN c UInt64 ALIAS d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- K4: a chain of aliases in the sorting key
DROP TABLE IF EXISTS t_projection_alias_chain;
CREATE TABLE t_projection_alias_chain (a UInt64, b UInt64, d UInt64, x UInt64 ALIAS b, c UInt64 ALIAS x,
    PROJECTION p (SELECT a ORDER BY c)) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_projection_alias_chain MODIFY COLUMN x UInt64 ALIAS d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- K5: a GROUP BY key, with MODIFY PROJECTION in the same ALTER
DROP TABLE IF EXISTS t_projection_alias_group;
CREATE TABLE t_projection_alias_group (a UInt64, b UInt64, d UInt64, c UInt64 ALIAS b,
    PROJECTION p (SELECT c, count() GROUP BY c)) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_projection_alias_group MODIFY COLUMN c UInt64 ALIAS d,
    MODIFY PROJECTION p (SELECT c, count() GROUP BY c) WITH SETTINGS (index_granularity = 128); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

DROP TABLE t_projection_alias_where;
DROP TABLE t_projection_alias_where_late;
DROP TABLE t_projection_alias_key;
DROP TABLE t_projection_alias_index;
DROP TABLE t_projection_alias_chain;
DROP TABLE t_projection_alias_group;

-- The description of a projection built again from the same definition and columns can differ by itself, which is not a
-- change made by the ALTER: a scalar subquery is replaced with its current value, and `now64` with the current time.
DROP TABLE IF EXISTS t_projection_scalar_source;
DROP TABLE IF EXISTS t_projection_scalar_where;
DROP TABLE IF EXISTS t_projection_scalar_key;
DROP TABLE IF EXISTS t_projection_scalar_alias;
DROP TABLE IF EXISTS t_projection_now_where;
CREATE TABLE t_projection_scalar_source (k UInt64) ENGINE = Memory;
INSERT INTO t_projection_scalar_source VALUES (1);
CREATE TABLE t_projection_scalar_where (k UInt64, v UInt64,
    PROJECTION p (SELECT k, v WHERE k = (SELECT max(k) FROM t_projection_scalar_source) ORDER BY v)) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_projection_scalar_key (k UInt64, v UInt64,
    PROJECTION p (SELECT k, v ORDER BY v + (SELECT max(k) FROM t_projection_scalar_source))) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_projection_now_where (k UInt64, v UInt64,
    PROJECTION p (SELECT k, v WHERE toDateTime64(v, 3) < now64() ORDER BY v)) ENGINE = MergeTree ORDER BY k;
TRUNCATE TABLE t_projection_scalar_source;
INSERT INTO t_projection_scalar_source VALUES (2);
ALTER TABLE t_projection_scalar_where ADD COLUMN z UInt64;
ALTER TABLE t_projection_scalar_where MODIFY COMMENT 'c';
ALTER TABLE t_projection_scalar_key ADD COLUMN z UInt64;
ALTER TABLE t_projection_now_where ADD COLUMN z UInt64;

-- A change made by the ALTER is still rejected when the WHERE also has a scalar subquery.
CREATE TABLE t_projection_scalar_alias (a UInt64, b UInt64, d UInt64, c UInt64 ALIAS b,
    PROJECTION p (SELECT a, count() WHERE c = 1 AND a < (SELECT max(k) + 10 FROM t_projection_scalar_source) GROUP BY a))
ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_projection_scalar_alias MODIFY COLUMN c UInt64 ALIAS d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- And after the scalar subquery has changed its value, in the WHERE and in another element of the sorting key.
DROP TABLE IF EXISTS t_projection_scalar_alias_key;
CREATE TABLE t_projection_scalar_alias_key (a UInt64, b UInt64, d UInt64, c UInt64 ALIAS b,
    PROJECTION p (SELECT a, b, d ORDER BY (c, a + (SELECT max(k) FROM t_projection_scalar_source))))
ENGINE = MergeTree ORDER BY a;
INSERT INTO t_projection_scalar_alias_key (a, b, d) SELECT number, number % 100, number FROM numbers(1000);
TRUNCATE TABLE t_projection_scalar_source;
INSERT INTO t_projection_scalar_source VALUES (3);
ALTER TABLE t_projection_scalar_alias MODIFY COLUMN c UInt64 ALIAS d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_scalar_alias_key MODIFY COLUMN c UInt64 ALIAS d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_scalar_alias_key ADD COLUMN z UInt64;
SELECT count() FROM t_projection_scalar_alias_key WHERE c = 5 SETTINGS optimize_use_projections = 1;

DROP TABLE t_projection_scalar_where;
DROP TABLE t_projection_scalar_key;
DROP TABLE t_projection_scalar_alias;
DROP TABLE t_projection_scalar_alias_key;
DROP TABLE t_projection_now_where;
DROP TABLE t_projection_scalar_source;

-- Not the values are compared but the expressions they come from: with `now64` in the WHERE or the sorting key, directly
-- or in a scalar subquery, a change of the alias is rejected and an ALTER that changes nothing is not.
DROP TABLE IF EXISTS t_projection_now_alias_where;
DROP TABLE IF EXISTS t_projection_now_alias_key;
DROP TABLE IF EXISTS t_projection_now_scalar_alias_key;
CREATE TABLE t_projection_now_alias_where (a UInt64, b UInt64, d UInt64, c UInt64 ALIAS b,
    PROJECTION p (SELECT a, count() WHERE c = 1 AND toDateTime64(a, 3) < now64() GROUP BY a)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_projection_now_alias_key (a UInt64, b UInt64, d UInt64, c UInt64 ALIAS b,
    PROJECTION p (SELECT a, b, d ORDER BY (c, a + toUnixTimestamp64Nano(now64(9))))) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_projection_now_scalar_alias_key (a UInt64, b UInt64, d UInt64, c UInt64 ALIAS b + 1,
    PROJECTION p (SELECT a, b, d ORDER BY (c, a + (SELECT toUnixTimestamp64Nano(now64(9)))))) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_projection_now_alias_key (a, b, d) SELECT number, number % 100, number FROM numbers(1000);
INSERT INTO t_projection_now_scalar_alias_key (a, b, d) SELECT number, number % 100, number FROM numbers(1000);
ALTER TABLE t_projection_now_alias_where MODIFY COLUMN c UInt64 ALIAS d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_now_alias_key MODIFY COLUMN c UInt64 ALIAS d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_now_scalar_alias_key MODIFY COLUMN c UInt64 ALIAS d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_now_scalar_alias_key MODIFY COLUMN c UInt64 ALIAS b + 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_now_alias_where ADD COLUMN z UInt64;
ALTER TABLE t_projection_now_alias_key ADD COLUMN z UInt64;
ALTER TABLE t_projection_now_scalar_alias_key ADD COLUMN z UInt64;
SELECT count() FROM t_projection_now_alias_key WHERE c = 5 SETTINGS optimize_use_projections = 1;
SELECT count() FROM t_projection_now_scalar_alias_key WHERE c = 6 SETTINGS optimize_use_projections = 1;

DROP TABLE t_projection_now_alias_where;
DROP TABLE t_projection_now_alias_key;
DROP TABLE t_projection_now_scalar_alias_key;

-- An ALIAS column that reads `now64` itself is folded into a different literal at every build: a change of its expression
-- to another literal is rejected, a comment change is allowed.
DROP TABLE IF EXISTS t_projection_now_alias_itself;
CREATE TABLE t_projection_now_alias_itself (a UInt64, b Int64, c Float64 ALIAS toFloat64(toUnixTimestamp64Nano(now64(9))),
    PROJECTION p (SELECT a, b ORDER BY b * c)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 16;
INSERT INTO t_projection_now_alias_itself (a, b) SELECT number, number FROM numbers(10000);
ALTER TABLE t_projection_now_alias_itself MODIFY COLUMN c Float64 ALIAS toFloat64(-1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_now_alias_itself COMMENT COLUMN c 'same expression';
SELECT b FROM t_projection_now_alias_itself ORDER BY b * c DESC LIMIT 3 SETTINGS optimize_use_projections = 0;
SELECT b FROM t_projection_now_alias_itself ORDER BY b * c DESC LIMIT 3 SETTINGS optimize_use_projections = 1;
DROP TABLE t_projection_now_alias_itself;

-- The same when the projection reads the ALIAS column through a subcolumn, a column matcher or another ALIAS column.
-- A change of an ALIAS column that the projection does not read stays allowed.
DROP TABLE IF EXISTS t_projection_now_alias_subcolumn;
DROP TABLE IF EXISTS t_projection_now_alias_matcher;
DROP TABLE IF EXISTS t_projection_now_alias_chain_where;
CREATE TABLE t_projection_now_alias_subcolumn (a UInt64, b Float64, u Float64 ALIAS b,
    c Tuple(v Float64) ALIAS tuple(toFloat64(toUnixTimestamp64Nano(now64(9)))),
    PROJECTION p (SELECT a, b ORDER BY b * c.v)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 16;
CREATE TABLE t_projection_now_alias_matcher (a UInt64, b Float64, c Float64 ALIAS toFloat64(toUnixTimestamp64Nano(now64(9))),
    PROJECTION p (SELECT a, b ORDER BY b * greatest(COLUMNS('^c$')))) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_projection_now_alias_chain_where (a UInt64, b Float64,
    c Tuple(v Float64) ALIAS tuple(toFloat64(toUnixTimestamp64Nano(now64(9)))), e Float64 ALIAS c.v,
    PROJECTION p (SELECT a, b WHERE b < e ORDER BY a)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_projection_now_alias_subcolumn (a, b) SELECT number, number FROM numbers(10000);
ALTER TABLE t_projection_now_alias_subcolumn MODIFY COLUMN c Tuple(v Float64) ALIAS tuple(toFloat64(-1)); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_now_alias_matcher MODIFY COLUMN c Float64 ALIAS toFloat64(-1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_now_alias_chain_where MODIFY COLUMN c Tuple(v Float64) ALIAS tuple(toFloat64(-1)); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_now_alias_subcolumn MODIFY COLUMN u Float64 ALIAS -b;
ALTER TABLE t_projection_now_alias_subcolumn COMMENT COLUMN c 'same expression';
SELECT b, u FROM t_projection_now_alias_subcolumn ORDER BY b * c.v DESC LIMIT 3 SETTINGS optimize_use_projections = 0;
SELECT b, u FROM t_projection_now_alias_subcolumn ORDER BY b * c.v DESC LIMIT 3 SETTINGS optimize_use_projections = 1;
DROP TABLE t_projection_now_alias_subcolumn;
DROP TABLE t_projection_now_alias_matcher;
DROP TABLE t_projection_now_alias_chain_where;

-- The result does not depend on the values: here they are 0 or 1 at random, so two builds often give the same one.
-- An ALTER that changes neither the key nor the WHERE is always allowed, and a change of the alias is always rejected.
DROP TABLE IF EXISTS t_projection_random_key;
DROP TABLE IF EXISTS t_projection_random_where;
CREATE TABLE t_projection_random_key (a UInt64, b UInt64, c UInt8 ALIAS toUInt8(randConstant() % 2),
    PROJECTION p (SELECT a, b ORDER BY b * c + (SELECT randConstant() % 2))) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_projection_random_where (a UInt64, b UInt64, c UInt8 ALIAS toUInt8(randConstant() % 2),
    PROJECTION p (SELECT a, b WHERE b > c + (SELECT randConstant() % 2) ORDER BY a)) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_projection_random_key COMMENT COLUMN a '1';
ALTER TABLE t_projection_random_key COMMENT COLUMN a '2';
ALTER TABLE t_projection_random_key COMMENT COLUMN a '3';
ALTER TABLE t_projection_random_key COMMENT COLUMN a '4';
ALTER TABLE t_projection_random_key COMMENT COLUMN a '5';
ALTER TABLE t_projection_random_key COMMENT COLUMN a '6';
ALTER TABLE t_projection_random_key COMMENT COLUMN a '7';
ALTER TABLE t_projection_random_key COMMENT COLUMN a '8';
ALTER TABLE t_projection_random_key ADD COLUMN z1 UInt64;
ALTER TABLE t_projection_random_key ADD COLUMN z2 UInt64;
ALTER TABLE t_projection_random_key ADD COLUMN z3 UInt64;
ALTER TABLE t_projection_random_key ADD COLUMN z4 UInt64;
ALTER TABLE t_projection_random_key MODIFY COLUMN c UInt8 ALIAS toUInt8(1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_random_key MODIFY COLUMN c UInt8 ALIAS toUInt8(1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_random_key MODIFY COLUMN c UInt8 ALIAS toUInt8(1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_random_key MODIFY COLUMN c UInt8 ALIAS toUInt8(1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_random_where COMMENT COLUMN a '1';
ALTER TABLE t_projection_random_where COMMENT COLUMN a '2';
ALTER TABLE t_projection_random_where COMMENT COLUMN a '3';
ALTER TABLE t_projection_random_where COMMENT COLUMN a '4';
ALTER TABLE t_projection_random_where COMMENT COLUMN a '5';
ALTER TABLE t_projection_random_where COMMENT COLUMN a '6';
ALTER TABLE t_projection_random_where COMMENT COLUMN a '7';
ALTER TABLE t_projection_random_where COMMENT COLUMN a '8';
ALTER TABLE t_projection_random_where ADD COLUMN z1 UInt64;
ALTER TABLE t_projection_random_where ADD COLUMN z2 UInt64;
ALTER TABLE t_projection_random_where ADD COLUMN z3 UInt64;
ALTER TABLE t_projection_random_where ADD COLUMN z4 UInt64;
ALTER TABLE t_projection_random_where MODIFY COLUMN c UInt8 ALIAS toUInt8(1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_random_where MODIFY COLUMN c UInt8 ALIAS toUInt8(1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_random_where MODIFY COLUMN c UInt8 ALIAS toUInt8(1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_random_where MODIFY COLUMN c UInt8 ALIAS toUInt8(1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_projection_random_key;
DROP TABLE t_projection_random_where;
