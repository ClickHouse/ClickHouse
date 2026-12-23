-- Tags: zookeeper
-- The stored arrays of a `Nested` structure share one stream of sizes, so a `SimpleAggregateFunction` array, which merges
-- of Aggregating, Summing and Coalescing tables aggregate on its own, cannot be in a structure with other arrays.

DROP TABLE IF EXISTS t_aggregating;
DROP TABLE IF EXISTS t_summing;
DROP TABLE IF EXISTS t_summing_map;
DROP TABLE IF EXISTS t_coalescing;
DROP TABLE IF EXISTS t_materialized;
DROP TABLE IF EXISTS t_key_member;

CREATE TABLE t_aggregating (k UInt32, `n.a` SimpleAggregateFunction(groupArrayArray, Array(UInt64)), `n.b` SimpleAggregateFunction(any, Array(UInt64)))
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS share_nested_offsets = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_summing (k UInt32, v UInt64, `n.a` SimpleAggregateFunction(groupArrayArray, Array(UInt64)), `n.b` Array(UInt64))
ENGINE = SummingMergeTree ORDER BY k SETTINGS share_nested_offsets = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_summing_map (k UInt32, `sMap.id` Array(UInt32), `sMap.v` Array(UInt64), `sMap.x` SimpleAggregateFunction(groupArrayArray, Array(UInt64)))
ENGINE = SummingMergeTree ORDER BY k SETTINGS share_nested_offsets = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_coalescing (k UInt32, `n.a` SimpleAggregateFunction(groupArrayArray, Array(UInt64)), `n.b` Array(UInt64))
ENGINE = CoalescingMergeTree ORDER BY k SETTINGS share_nested_offsets = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_materialized (k UInt32, `n.a` SimpleAggregateFunction(groupArrayArray, Array(UInt64)), `n.c` Array(UInt64) MATERIALIZED `n.a`)
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS share_nested_offsets = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_key_member (k UInt32, `n.k` Array(UInt64), `n.a` SimpleAggregateFunction(groupArrayArray, Array(UInt64)))
ENGINE = AggregatingMergeTree ORDER BY (k, `n.k`) SETTINGS share_nested_offsets = 1; -- { serverError BAD_ARGUMENTS }

-- Allowed: each array has its own sizes, no other stored array in the structure, or no `SimpleAggregateFunction` array.
DROP TABLE IF EXISTS t_own_sizes;
CREATE TABLE t_own_sizes (k UInt32, `n.a` SimpleAggregateFunction(groupArrayArray, Array(UInt64)), `n.b` SimpleAggregateFunction(max, Array(UInt64)))
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS share_nested_offsets = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_own_sizes VALUES (1, [1], [10]);
INSERT INTO t_own_sizes VALUES (1, [2], [20]);
OPTIMIZE TABLE t_own_sizes FINAL;
SELECT 'own sizes', k, arraySort(`n.a`), `n.b` FROM t_own_sizes;
DROP TABLE t_own_sizes;

DROP TABLE IF EXISTS t_map;
CREATE TABLE t_map (k UInt32, `sMap.id` Array(UInt32), `sMap.v` Array(UInt64))
ENGINE = SummingMergeTree ORDER BY k SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_map VALUES (1, [1], [10]);
INSERT INTO t_map VALUES (1, [2], [20]);
OPTIMIZE TABLE t_map FINAL;
SELECT 'map', * FROM t_map;
DROP TABLE t_map;

DROP TABLE IF EXISTS t_whole;
SET flatten_nested = 0;
CREATE TABLE t_whole (k UInt32, n SimpleAggregateFunction(anyLast, Nested(a UInt64, b UInt64)))
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SET flatten_nested = 1;
INSERT INTO t_whole VALUES (1, [(1, 10), (2, 20)]);
INSERT INTO t_whole VALUES (1, [(3, 30)]);
OPTIMIZE TABLE t_whole FINAL;
SELECT 'whole', * FROM t_whole;
DROP TABLE t_whole;

DROP TABLE IF EXISTS t_alias;
CREATE TABLE t_alias (k UInt32, `n.a` SimpleAggregateFunction(groupArrayArray, Array(UInt64)), `n.c` Array(UInt64) ALIAS `n.a`)
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_alias VALUES (1, [1]);
INSERT INTO t_alias VALUES (1, [2]);
OPTIMIZE TABLE t_alias FINAL;
SELECT 'alias', k, arraySort(`n.a`), arraySort(`n.c`) FROM t_alias;
DROP TABLE t_alias;

DROP TABLE IF EXISTS t_not_array;
CREATE TABLE t_not_array (k UInt32, `n.a` SimpleAggregateFunction(groupArrayArray, Array(UInt64)), `n.s` SimpleAggregateFunction(sum, UInt64))
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_not_array VALUES (1, [1], 1);
INSERT INTO t_not_array VALUES (1, [2], 2);
OPTIMIZE TABLE t_not_array FINAL;
SELECT 'not array', k, arraySort(`n.a`), `n.s` FROM t_not_array;
DROP TABLE t_not_array;

DROP TABLE IF EXISTS t_replacing;
CREATE TABLE t_replacing (k UInt32, `n.a` SimpleAggregateFunction(groupArrayArray, Array(UInt64)), `n.b` Array(UInt64))
ENGINE = ReplacingMergeTree ORDER BY k SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_replacing VALUES (1, [1], [10]);
INSERT INTO t_replacing VALUES (1, [2, 3], [20, 30]);
OPTIMIZE TABLE t_replacing FINAL;
SELECT 'replacing', * FROM t_replacing;
DROP TABLE t_replacing;

DROP TABLE IF EXISTS t_alone;
CREATE TABLE t_alone (k UInt32, `n.a` SimpleAggregateFunction(groupArrayArray, Array(UInt64)), `m.b` Array(UInt64))
ENGINE = SummingMergeTree ORDER BY k SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_alone VALUES (1, [1], [10]);
INSERT INTO t_alone VALUES (1, [2], [10]);
OPTIMIZE TABLE t_alone FINAL;
SELECT 'alone', k, arraySort(`n.a`), `m.b` FROM t_alone;

-- ALTER is refused when it would put such an array into a structure with other arrays.
ALTER TABLE t_alone ADD COLUMN `n.b` Array(UInt64); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_alone ADD COLUMN `m.c` SimpleAggregateFunction(groupArrayArray, Array(UInt64)); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_alone ADD COLUMN x UInt8;
SELECT 'alone after alter', k, arraySort(`n.a`), `m.b`, x FROM t_alone;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_alone' ORDER BY position;
DROP TABLE t_alone;

DROP TABLE IF EXISTS t_plain;
CREATE TABLE t_plain (k UInt32, v UInt64, `n.a` Array(UInt64), `n.b` Array(UInt64))
ENGINE = SummingMergeTree ORDER BY k SETTINGS share_nested_offsets = 1;
ALTER TABLE t_plain MODIFY COLUMN `n.a` SimpleAggregateFunction(groupArrayArray, Array(UInt64)); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_plain;

DROP TABLE IF EXISTS t_alter_own_sizes;
CREATE TABLE t_alter_own_sizes (k UInt32, v UInt64, `n.a` SimpleAggregateFunction(groupArrayArray, Array(UInt64)))
ENGINE = SummingMergeTree ORDER BY k SETTINGS share_nested_offsets = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
ALTER TABLE t_alter_own_sizes ADD COLUMN `n.b` Array(UInt64);
INSERT INTO t_alter_own_sizes VALUES (1, 1, [1], [10]);
INSERT INTO t_alter_own_sizes VALUES (1, 1, [2], [10]);
OPTIMIZE TABLE t_alter_own_sizes FINAL;
SELECT 'alter own sizes', k, v, arraySort(`n.a`), `n.b` FROM t_alter_own_sizes;
DROP TABLE t_alter_own_sizes;

DROP TABLE IF EXISTS t_replicated;
CREATE TABLE t_replicated (k UInt32, `n.a` SimpleAggregateFunction(groupArrayArray, Array(UInt64)))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{database}/06414_t_replicated', 'r1') ORDER BY k SETTINGS share_nested_offsets = 1;
ALTER TABLE t_replicated ADD COLUMN `n.b` Array(UInt64); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_replicated ADD COLUMN `n.b` SimpleAggregateFunction(max, Array(UInt64)); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_replicated;
