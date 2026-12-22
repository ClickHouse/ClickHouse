-- Tags: zookeeper, no-shared-catalog, no-shared-merge-tree
-- Tag zookeeper: the test uses a `ReplicatedMergeTree` table.
-- Tag no-shared-catalog: `SYSTEM STOP MERGES` stops merges only on the current replica, so another replica would apply the mutation that has to stay pending.
-- Tag no-shared-merge-tree: only `ReplicatedMergeTree` rejects nondeterministic mutations without `allow_nondeterministic_mutations`.

-- `exists` and executable UDFs are not registered in `FunctionFactory`. A mutation with one of them must be rejected as
-- nondeterministic (`BAD_ARGUMENTS`), and not with an unknown function.
-- `test_function(a, b)` returns `a + b`. It is defined in `tests/config/test_function.xml` without the `deterministic` flag,
-- and `test_function_deterministic` is the same function with the flag.
-- `WASM` functions are found by the same lookup as executable ones and are not covered here.
--
-- replicated rejected: a replicated table rejects the mutation without `allow_nondeterministic_mutations`. The rows do not change.
-- replicated allowed: with the setting the same functions work, so the rejection above comes from the check.
-- on fly rejected: a `SELECT` with `apply_mutations_on_fly` rejects a pending mutation. Merges are stopped to keep it pending.
-- deterministic udf accepted: an executable UDF with the `deterministic` flag passes both checks without the setting.
-- untuple by argument: `untuple` is not registered either. Its argument decides, so `tuple(1)` is accepted and `tuple(rand())` is not.

SELECT '-- replicated rejected';
DROP TABLE IF EXISTS t_replicated;
CREATE TABLE t_replicated (id UInt64, v UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_replicated', 'r1') ORDER BY id;
INSERT INTO t_replicated VALUES (1, 10), (2, 20);
ALTER TABLE t_replicated UPDATE v = 0 WHERE exists((SELECT * FROM system.one)) SETTINGS allow_nondeterministic_mutations = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_replicated UPDATE v = test_function(v, 1) WHERE 1 SETTINGS allow_nondeterministic_mutations = 0; -- { serverError BAD_ARGUMENTS }
SELECT id, v FROM t_replicated ORDER BY id;

SELECT '-- replicated allowed';
ALTER TABLE t_replicated UPDATE v = test_function(v, 1) WHERE exists((SELECT * FROM system.one)) SETTINGS allow_nondeterministic_mutations = 1, mutations_sync = 2;
SELECT id, v FROM t_replicated ORDER BY id;
DROP TABLE t_replicated;

SELECT '-- on fly rejected';
DROP TABLE IF EXISTS t_on_fly_exists;
DROP TABLE IF EXISTS t_on_fly_udf;
CREATE TABLE t_on_fly_exists (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_on_fly_udf (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_on_fly_exists VALUES (1, 10), (2, 20);
INSERT INTO t_on_fly_udf VALUES (1, 10), (2, 20);
SYSTEM STOP MERGES t_on_fly_exists;
SYSTEM STOP MERGES t_on_fly_udf;
ALTER TABLE t_on_fly_exists UPDATE v = 0 WHERE exists((SELECT * FROM system.one)) SETTINGS mutations_sync = 0;
ALTER TABLE t_on_fly_udf UPDATE v = test_function(v, 1) WHERE 1 SETTINGS mutations_sync = 0;
SELECT id, v FROM t_on_fly_exists ORDER BY id SETTINGS apply_mutations_on_fly = 1; -- { serverError BAD_ARGUMENTS }
SELECT id, v FROM t_on_fly_udf ORDER BY id SETTINGS apply_mutations_on_fly = 1; -- { serverError BAD_ARGUMENTS }
DROP TABLE t_on_fly_exists;
DROP TABLE t_on_fly_udf;

SELECT '-- deterministic udf accepted';
DROP TABLE IF EXISTS t_deterministic_replicated;
DROP TABLE IF EXISTS t_deterministic_on_fly;
CREATE TABLE t_deterministic_replicated (id UInt64, v UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_deterministic_replicated', 'r1') ORDER BY id;
CREATE TABLE t_deterministic_on_fly (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_deterministic_replicated VALUES (1, 10), (2, 20);
INSERT INTO t_deterministic_on_fly VALUES (1, 10), (2, 20);
ALTER TABLE t_deterministic_replicated UPDATE v = test_function_deterministic(v, 1) WHERE 1 SETTINGS allow_nondeterministic_mutations = 0, mutations_sync = 2;
SELECT id, v FROM t_deterministic_replicated ORDER BY id;
SYSTEM STOP MERGES t_deterministic_on_fly;
ALTER TABLE t_deterministic_on_fly UPDATE v = test_function_deterministic(v, 1) WHERE 1 SETTINGS mutations_sync = 0;
SELECT id, v FROM t_deterministic_on_fly ORDER BY id SETTINGS apply_mutations_on_fly = 1;
DROP TABLE t_deterministic_replicated;
DROP TABLE t_deterministic_on_fly;

SELECT '-- untuple by argument';
DROP TABLE IF EXISTS t_untuple;
CREATE TABLE t_untuple (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_untuple VALUES (1, 10), (2, 20);
SYSTEM STOP MERGES t_untuple;
ALTER TABLE t_untuple UPDATE v = 0 WHERE untuple(tuple(1)) = 1 SETTINGS mutations_sync = 0;
SELECT id, v FROM t_untuple ORDER BY id SETTINGS apply_mutations_on_fly = 1;
ALTER TABLE t_untuple UPDATE v = 1 WHERE untuple(tuple(rand())) >= 0 SETTINGS mutations_sync = 0;
SELECT id, v FROM t_untuple ORDER BY id SETTINGS apply_mutations_on_fly = 1; -- { serverError BAD_ARGUMENTS }
DROP TABLE t_untuple;
