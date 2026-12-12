#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table.

# If the inserted part is removed (by `DROP PARTITION`) while an INSERT is waiting for the quorum,
# the quorum is not reached, so the status of the INSERT is unknown: it is not reported as successful.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

    -- The second replica does not get the part, so the INSERT waits for the quorum.
    SYSTEM STOP FETCHES r2;
"

$CLICKHOUSE_CLIENT --async_insert 0 --insert_keeper_fault_injection_probability 0 \
    -q "INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 600000 VALUES (1)" > "$CLICKHOUSE_TMP/insert_result_$CLICKHOUSE_DATABASE" 2>&1 &
insert_pid=$!

while [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM r1") != 1 ]]
do
    # The INSERT waits for the quorum: if it has finished before its row is visible, it has failed.
    if ! kill -0 $insert_pid 2>/dev/null
    then
        echo "The INSERT has finished before its row is visible"
        cat "$CLICKHOUSE_TMP/insert_result_$CLICKHOUSE_DATABASE"
        exit 1
    fi
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "ALTER TABLE r1 DROP PARTITION tuple() SETTINGS alter_sync = 0"

wait $insert_pid
grep -o -m1 'UNKNOWN_STATUS_OF_INSERT' "$CLICKHOUSE_TMP/insert_result_$CLICKHOUSE_DATABASE"
rm -f "$CLICKHOUSE_TMP/insert_result_$CLICKHOUSE_DATABASE"

$CLICKHOUSE_CLIENT -q "
    SYSTEM START FETCHES r2;
    SYSTEM SYNC REPLICA r2;
    SELECT 'r1', count() FROM r1;
    SELECT 'r2', count() FROM r2;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
