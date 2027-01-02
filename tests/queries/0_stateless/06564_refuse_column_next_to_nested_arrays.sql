-- With `share_nested_offsets = 1` the stored arrays `n.*` are one structure `n` in a data part, so a table cannot have
-- a stored column `n` too: an `INSERT` with values in both failed. `CREATE` and `ALTER` refuse it.

DROP TABLE IF EXISTS t_unshared;
DROP TABLE IF EXISTS t_no_member;
DROP TABLE IF EXISTS t_alias;
DROP TABLE IF EXISTS t_alter;

CREATE TABLE t_refused (k UInt8, n UInt8, `n.a` Array(UInt8)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_refused (k UInt8, n String DEFAULT 'x', `n.b.c` Array(UInt8) MATERIALIZED [1]) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_refused ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1 AS SELECT 1 AS k, 2 AS n, [3] AS `n.a`; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_unshared (k UInt8, n UInt8, `n.a` Array(UInt8)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;
INSERT INTO t_unshared VALUES (1, 2, [3]);
SELECT * FROM t_unshared;

CREATE TABLE t_no_member (k UInt8, n UInt8, `n.x` UInt64, `n.al` Array(UInt8) ALIAS [n]) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1;
INSERT INTO t_no_member VALUES (1, 2, 3);
SELECT *, `n.al` FROM t_no_member;

CREATE TABLE t_alias (k UInt8, n UInt8 ALIAS k + 1, `n.a` Array(UInt8)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1;
INSERT INTO t_alias VALUES (1, [3]);
SELECT *, n FROM t_alias;

CREATE TABLE t_alter (k UInt8, y UInt8, `n.a` Array(UInt8), m UInt8, `m.s` String) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1;
INSERT INTO t_alter VALUES (1, 2, [3], 4, '[5]');

ALTER TABLE t_alter RENAME COLUMN y TO n; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter ADD COLUMN n UInt8; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter ADD COLUMN `m.a` Array(UInt8); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter MODIFY COLUMN `m.s` Array(String); -- { serverError BAD_ARGUMENTS }

ALTER TABLE t_alter ADD COLUMN IF NOT EXISTS n UInt8;
ALTER TABLE t_alter ADD COLUMN `y.a` Array(UInt8), DROP COLUMN y;
INSERT INTO t_alter (k, `n.a`, m, `m.s`, `y.a`) VALUES (2, [4], 5, 's', [6]);
SELECT k, `n.a`, m, `m.s`, `y.a` FROM t_alter ORDER BY k;

DROP TABLE t_unshared;
DROP TABLE t_no_member;
DROP TABLE t_alias;
DROP TABLE t_alter;
