-- Tags: zookeeper, no-shared-merge-tree
-- Tag zookeeper: the test uses a `ReplicatedMergeTree` table.
-- Tag no-shared-merge-tree: only `ReplicatedMergeTree` checks a mutation for nondeterministic functions.

-- `grouping` is not registered in `FunctionFactory`. The check for nondeterministic mutations must not fail on it
-- with an unknown function.
--
-- grouping rejected: `grouping` passes the check and is refused later, because it cannot be executed without `GROUP BY`.
-- The rows do not change.

DROP TABLE IF EXISTS t_grouping;
CREATE TABLE t_grouping (id UInt64, v UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_grouping', 'r1') ORDER BY id;
INSERT INTO t_grouping VALUES (1, 10), (2, 20);

SELECT '-- grouping rejected';
ALTER TABLE t_grouping UPDATE v = grouping(id) WHERE 1 SETTINGS allow_nondeterministic_mutations = 0, mutations_sync = 2; -- { serverError UNSUPPORTED_METHOD }
SELECT id, v FROM t_grouping ORDER BY id;

DROP TABLE t_grouping;
