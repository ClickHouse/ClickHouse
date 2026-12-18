-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest

CREATE TABLE t_repro (k UInt64, s AggregateFunction(sum, UInt64)) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{database}/t_repro', 'r1') ORDER BY k;
INSERT INTO t_repro SELECT 1, initializeAggregation('sumState', toUInt64(10));

SYSTEM ENABLE FAILPOINT database_atomic_drop_table_before_metadata_move;
DROP TABLE t_repro; -- { serverError FAULT_INJECTED }

SELECT is_readonly, is_session_expired, readonly_duration IS NULL FROM system.replicas WHERE database = currentDatabase() AND table = 't_repro';

INSERT INTO t_repro SELECT 2, initializeAggregation('sumState', toUInt64(25));
SYSTEM SYNC REPLICA t_repro;
SELECT k, sumMerge(s) FROM t_repro GROUP BY k ORDER BY k;

DROP TABLE t_repro SYNC;
SELECT count() FROM system.replicas WHERE database = currentDatabase() AND table = 't_repro';

CREATE TABLE t_multi_1 (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_multi_1', 'r1') ORDER BY k;
CREATE TABLE t_multi_2 (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_multi_2', 'r1') ORDER BY k;
CREATE VIEW v_dep AS SELECT * FROM t_multi_1;

SYSTEM ENABLE FAILPOINT database_atomic_drop_table_before_metadata_move;
DROP VIEW v_dep; -- { serverError FAULT_INJECTED }
DROP TABLE t_multi_1 SETTINGS check_referential_table_dependencies = 1; -- { serverError HAVE_DEPENDENT_OBJECTS }

SYSTEM ENABLE FAILPOINT database_atomic_drop_table_before_metadata_move;
DROP TABLE t_multi_1, t_multi_2 SETTINGS check_table_dependencies = 0, check_referential_table_dependencies = 0; -- { serverError FAULT_INJECTED }

SELECT table, is_readonly, is_session_expired FROM system.replicas WHERE database = currentDatabase() AND table IN ('t_multi_1', 't_multi_2') ORDER BY table;

INSERT INTO t_multi_1 VALUES (100);
INSERT INTO t_multi_2 VALUES (200);
SYSTEM SYNC REPLICA t_multi_1;
SYSTEM SYNC REPLICA t_multi_2;
SELECT k FROM t_multi_1 ORDER BY k;
SELECT k FROM t_multi_2 ORDER BY k;

DROP VIEW v_dep SYNC;
DROP TABLE t_multi_1, t_multi_2 SYNC;
SYSTEM DISABLE FAILPOINT database_atomic_drop_table_before_metadata_move;
