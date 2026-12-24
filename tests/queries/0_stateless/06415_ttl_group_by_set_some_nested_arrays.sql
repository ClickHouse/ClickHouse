-- With share_nested_offsets = 1 the arrays of a Nested structure share one sizes stream, so a TTL GROUP BY ... SET
-- that assigns some of them but not the others is refused: the others keep the value of a row of the group.

DROP TABLE IF EXISTS t_partial;
CREATE TABLE t_partial (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k GROUP BY k SET `n.a` = groupArray(d)
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0; -- { serverError BAD_TTL_EXPRESSION }

-- A member that is a GROUP BY key and not SET is not assigned.
DROP TABLE IF EXISTS t_key;
CREATE TABLE t_key (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY (k, `n.a`)
TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k GROUP BY k, `n.a` SET `n.b` = groupArray(d)
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0; -- { serverError BAD_TTL_EXPRESSION }

-- A MATERIALIZED array is a member.
DROP TABLE IF EXISTS t_materialized;
CREATE TABLE t_materialized (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), `n.m` Array(UInt64) MATERIALIZED `n.a`, d UInt64)
ENGINE = MergeTree ORDER BY k
TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k GROUP BY k SET `n.a` = groupArrayArray(`n.a`), `n.b` = groupArrayArray(`n.b`)
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0; -- { serverError BAD_TTL_EXPRESSION }

-- Every GROUP BY rule is checked, not only the first.
DROP TABLE IF EXISTS t_two_rules;
CREATE TABLE t_two_rules (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
TTL toDateTime('2100-01-01 00:00:00', 'UTC') + k GROUP BY k SET `n.a` = groupArrayArray(`n.a`), `n.b` = groupArrayArray(`n.b`),
    toDateTime('2100-01-01 00:00:00', 'UTC') + k + 1 GROUP BY k SET `n.a` = groupArray(d)
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0; -- { serverError BAD_TTL_EXPRESSION }

-- The TTL below is stated in CREATE, so a background merge may apply it before OPTIMIZE:
-- each accepted SET gives the same row when it is applied again.

-- Every member SET.
DROP TABLE IF EXISTS t_all_set;
CREATE TABLE t_all_set (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k GROUP BY k SET `n.a` = groupArrayArray(`n.a`), `n.b` = groupArrayArray(`n.b`)
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_all_set VALUES (1, [10], [12], 2), (1, [20], [23], 3);
OPTIMIZE TABLE t_all_set FINAL;
SELECT 'all set', * FROM t_all_set ORDER BY k;
DROP TABLE t_all_set;

-- No member SET.
DROP TABLE IF EXISTS t_none_set;
CREATE TABLE t_none_set (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k GROUP BY k SET d = max(d)
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_none_set VALUES (1, [10], [12], 2), (1, [20], [23], 3);
OPTIMIZE TABLE t_none_set FINAL;
SELECT 'none set', k, d, length(`n.a`), length(`n.b`) FROM t_none_set ORDER BY k;
DROP TABLE t_none_set;

-- A dotted column that is not an array and an ALIAS array are not members.
DROP TABLE IF EXISTS t_not_members;
CREATE TABLE t_not_members (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), `n.x` String, `n.al` Array(UInt64) ALIAS `n.a`, d UInt64)
ENGINE = MergeTree ORDER BY k
TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k GROUP BY k SET `n.a` = groupArrayArray(`n.a`), `n.b` = groupArrayArray(`n.b`)
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_not_members VALUES (1, [10], [12], 'x', 2), (1, [20], [23], 'x', 3);
OPTIMIZE TABLE t_not_members FINAL;
SELECT 'not members', *, `n.al` FROM t_not_members ORDER BY k;
DROP TABLE t_not_members;

-- Without shared offsets the members are independent arrays.
DROP TABLE IF EXISTS t_not_shared;
CREATE TABLE t_not_shared (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k GROUP BY k SET `n.a` = groupArrayArray(`n.a`)
SETTINGS share_nested_offsets = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_not_shared VALUES (1, [10], [12], 2), (1, [20], [23], 3);
OPTIMIZE TABLE t_not_shared FINAL;
SELECT 'not shared', * FROM t_not_shared ORDER BY k;
DROP TABLE t_not_shared;

-- ALTER: MODIFY TTL, and ADD COLUMN of an array of a structure that the TTL assigns.
DROP TABLE IF EXISTS t_alter;
CREATE TABLE t_alter (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_alter VALUES (1, [10], [12], 2), (1, [20], [23], 3);
ALTER TABLE t_alter MODIFY TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k
    GROUP BY k SET `n.a` = groupArray(d) SETTINGS materialize_ttl_after_modify = 0; -- { serverError BAD_TTL_EXPRESSION }
ALTER TABLE t_alter MODIFY TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k
    GROUP BY k SET `n.a` = groupArrayArray(`n.a`), `n.b` = groupArrayArray(`n.b`) SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_alter ADD COLUMN `n.c` Array(UInt64); -- { serverError BAD_TTL_EXPRESSION }
ALTER TABLE t_alter ADD COLUMN x UInt8;
ALTER TABLE t_alter ADD COLUMN `n.c` Array(UInt64), MODIFY TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k
    GROUP BY k SET `n.a` = groupArrayArray(`n.a`), `n.b` = groupArrayArray(`n.b`), `n.c` = groupArrayArray(`n.c`)
    SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_alter FINAL;
SELECT 'alter', * FROM t_alter ORDER BY k;
DROP TABLE t_alter;

-- A full-definition ATTACH states a new definition and is refused like CREATE.
SET allow_deprecated_database_ordinary = 1;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k GROUP BY k SET `n.a` = groupArray(d)
SETTINGS share_nested_offsets = 1; -- { serverError BAD_TTL_EXPRESSION }
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
