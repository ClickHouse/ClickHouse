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
SELECT a, c FROM t_projection_alias_key ORDER BY a SETTINGS optimize_use_projections = 0;
SELECT a, c FROM t_projection_alias_key ORDER BY a SETTINGS optimize_use_projections = 1;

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
