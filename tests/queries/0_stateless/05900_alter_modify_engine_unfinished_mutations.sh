#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# `MODIFY ENGINE` is refused while a mutation admitted under the old engine is unfinished, including one
# that has its version but is not registered yet: the guards of the new engine apply only after reload.
# no-parallel: global fail point; no-fasttest: fail points; MODIFY ENGINE supports plain MergeTree only.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT mt_pause_before_register_mutation"' EXIT

CLIENT="$CLICKHOUSE_CLIENT --allow_experimental_alter_modify_engine 1"

$CLIENT -q "DROP TABLE IF EXISTS t"
$CLIENT -q "CREATE TABLE t (k UInt32, v UInt32, sign Int8) ENGINE = MergeTree ORDER BY k"
$CLIENT -q "INSERT INTO t VALUES (1, 100, 1)"

echo "-- a mutation queued while merges are stopped"
$CLIENT -q "SYSTEM STOP MERGES t"
$CLIENT -q "ALTER TABLE t UPDATE sign = 0 WHERE 1 SETTINGS mutations_sync = 0"
$CLIENT -q "ALTER TABLE t MODIFY ENGINE = CollapsingMergeTree(sign)" 2>&1 | grep -o -m1 "UNFINISHED"
$CLIENT -q "KILL MUTATION WHERE database = currentDatabase() AND table = 't' SYNC FORMAT Null"
$CLIENT -q "SYSTEM START MERGES t"

echo "-- a mutation paused after taking its version, before it is registered"
$CLIENT -q "SYSTEM ENABLE FAILPOINT mt_pause_before_register_mutation"
$CLIENT -q "ALTER TABLE t UPDATE v = 200 WHERE 1 SETTINGS mutations_sync = 2" &
$CLIENT -q "SYSTEM WAIT FAILPOINT mt_pause_before_register_mutation PAUSE"
$CLIENT -q "ALTER TABLE t MODIFY ENGINE = CollapsingMergeTree(sign)" 2>&1 | grep -o -m1 "UNFINISHED"
$CLIENT -q "SYSTEM DISABLE FAILPOINT mt_pause_before_register_mutation"
wait

echo "-- after the mutations finish"
$CLIENT -q "ALTER TABLE t MODIFY ENGINE = CollapsingMergeTree(sign)"
$CLIENT -q "ALTER TABLE t UPDATE sign = 0 WHERE 1" 2>&1 | grep -o -m1 "SUPPORT_IS_DISABLED"
$CLIENT -q "DETACH TABLE t"
$CLIENT -q "ATTACH TABLE t"
$CLIENT -q "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 't'"
$CLIENT -q "SELECT * FROM t FINAL"

$CLIENT -q "DROP TABLE t"
