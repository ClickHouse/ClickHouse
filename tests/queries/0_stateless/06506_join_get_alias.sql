-- `joinGet` and `joinGetOrNull` look keys up in the `Join` table behind an `Alias`.
-- https://github.com/ClickHouse/ClickHouse/issues/147610

DROP TABLE IF EXISTS t_default;
DROP TABLE IF EXISTS t_join_alias_outer;
DROP TABLE IF EXISTS t_join_alias;
DROP TABLE IF EXISTS t_join;
DROP TABLE IF EXISTS t_mt_alias;
DROP TABLE IF EXISTS t_mt;

CREATE TABLE t_join (k UInt64, v String) ENGINE = Join(ANY, LEFT, k);
INSERT INTO t_join VALUES (1, 'one'), (2, 'two');
CREATE TABLE t_join_alias ENGINE = Alias('t_join');

SELECT 'string', joinGet('t_join_alias', 'v', toUInt64(1)), joinGet('t_join_alias', 'v', toUInt64(3));
SELECT 'string or null', joinGetOrNull('t_join_alias', 'v', toUInt64(1)), joinGetOrNull('t_join_alias', 'v', toUInt64(3));
SELECT 'qualified string', joinGet(currentDatabase() || '.t_join_alias', 'v', toUInt64(1));
SELECT 'identifier', joinGet(t_join_alias, 'v', toUInt64(1)), joinGet(t_join_alias, 'v', toUInt64(3));
SELECT 'identifier or null', joinGetOrNull(t_join_alias, 'v', toUInt64(1)), joinGetOrNull(t_join_alias, 'v', toUInt64(3));
SELECT 'qualified identifier', joinGet({CLICKHOUSE_DATABASE:Identifier}.t_join_alias, 'v', toUInt64(1));
SELECT 'keys from a table', number, joinGet(t_join_alias, 'v', number), joinGetOrNull('t_join_alias', 'v', number) FROM numbers(3) ORDER BY number;

-- The tables of an `Overlay` database are aliases as well.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay({CLICKHOUSE_DATABASE:String});
SELECT 'overlay', joinGet({CLICKHOUSE_DATABASE_1:String} || '.t_join', 'v', toUInt64(1)), joinGetOrNull({CLICKHOUSE_DATABASE_1:Identifier}.t_join, 'v', toUInt64(3));
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

-- A chain of aliases. The outer one is created first, because an `Alias` of an existing `Alias` is refused.
DROP TABLE t_join_alias;
CREATE TABLE t_join_alias_outer ENGINE = Alias('t_join_alias');
CREATE TABLE t_join_alias ENGINE = Alias('t_join');
SELECT 'chain', joinGet('t_join_alias_outer', 'v', toUInt64(2)), joinGetOrNull(t_join_alias_outer, 'v', toUInt64(2));

-- The name is qualified, because the flush of an async insert does not use the current database of the session.
CREATE TABLE t_default (k UInt64, v String DEFAULT joinGet(currentDatabase() || '.t_join_alias', 'v', k)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_default (k) VALUES (1), (2), (3);
SELECT 'default expression', k, v FROM t_default ORDER BY k;
DROP TABLE t_default;

CREATE TABLE t_mt (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_mt_alias ENGINE = Alias('t_mt');
SELECT joinGet('t_mt_alias', 'v', toUInt64(1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT joinGet(t_mt_alias, 'v', toUInt64(1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

DROP TABLE t_join;
SELECT joinGet('t_join_alias', 'v', toUInt64(1)); -- { serverError UNKNOWN_TABLE }
SELECT joinGet(t_join_alias, 'v', toUInt64(1)); -- { serverError UNKNOWN_TABLE }

DROP TABLE t_join_alias_outer;
DROP TABLE t_join_alias;
DROP TABLE t_mt_alias;
DROP TABLE t_mt;
