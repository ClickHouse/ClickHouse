#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: FETCH PART is not supported by SharedMergeTree
# no-replicated-database: the test creates replicas with explicit Keeper paths and replica names
# SYSTEM RESTORE REPLICA moves an active part to `detached/<name>_try1` when `detached/<name>` is
# already taken, and must attach it back from there, not the other part under `detached/<name>`.

# The move to `detached/all_0_0_0_try1` logs a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

zk_prefix="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

${CLICKHOUSE_CLIENT} -q "
DROP TABLE IF EXISTS t_restore_try_src SYNC;
DROP TABLE IF EXISTS t_restore_try_dst SYNC;

CREATE TABLE t_restore_try_src (k UInt64, v String)
ENGINE = ReplicatedMergeTree('$zk_prefix/t_restore_try_src', 'r1') ORDER BY k;

CREATE TABLE t_restore_try_dst (k UInt64, v String)
ENGINE = ReplicatedMergeTree('$zk_prefix/t_restore_try_dst', 'r1') ORDER BY k;

INSERT INTO t_restore_try_src SETTINGS insert_keeper_fault_injection_probability = 0 VALUES (1, 'foreign'), (2, 'foreign');
INSERT INTO t_restore_try_dst SETTINGS insert_keeper_fault_injection_probability = 0 VALUES (1, 'live');

ALTER TABLE t_restore_try_dst FETCH PART 'all_0_0_0' FROM '$zk_prefix/t_restore_try_src';
"

# Lose the replica metadata, so that SYSTEM RESTORE REPLICA moves the parts to `detached` and attaches them back.
${CLICKHOUSE_CLIENT} -q "DETACH TABLE t_restore_try_dst"
${CLICKHOUSE_CLIENT} -q "SYSTEM DROP REPLICA 'r1' FROM ZKPATH '$zk_prefix/t_restore_try_dst'"
${CLICKHOUSE_CLIENT} -q "ATTACH TABLE t_restore_try_dst"

for _ in $(seq 1 100); do
    is_readonly=$(${CLICKHOUSE_CLIENT} -q "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't_restore_try_dst'")
    [ "$is_readonly" = "1" ] && break
    sleep 0.1
done

${CLICKHOUSE_CLIENT} -q "SYSTEM RESTORE REPLICA t_restore_try_dst"

${CLICKHOUSE_CLIENT} -q "SELECT * FROM t_restore_try_dst ORDER BY k"
${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_restore_try_dst' ORDER BY name"

${CLICKHOUSE_CLIENT} -q "
DROP TABLE t_restore_try_src SYNC;
DROP TABLE t_restore_try_dst SYNC;
"
