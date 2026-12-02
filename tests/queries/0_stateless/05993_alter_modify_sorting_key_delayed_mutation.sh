#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about the mutations of MergeTree and ReplicatedMergeTree
# no-replicated-database: the queries of a Replicated database are executed one by one, so ALTER cannot run while a mutation waits

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A mutation is checked against the keys of the table, and after that it can wait for a while if the table has too many
# unfinished mutations. If ALTER TABLE ... MODIFY ORDER BY changes the sorting key in the meantime, a mutation of a column
# of the new sorting key must not be assigned: it would never finish, and it would not let the earlier mutations finish.
# The same if the sorting key is changed back after that, but a data part was written with the key in between.

function wait_for()
{
    for _ in {1..600}; do
        [ "$($CLICKHOUSE_CLIENT -q "$1")" == "$2" ] && return
        sleep 0.1
    done
    echo "timed out waiting for: $1"
}

# $1: the table; $2: `once` if the sorting key is changed once, `twice` if it is also changed back.
function run_case()
{
    local table=$1
    local changes=$2
    local unfinished="SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = '$table' AND NOT is_done"

    $CLICKHOUSE_CLIENT -q "SYSTEM STOP MERGES $table"
    $CLICKHOUSE_CLIENT -q "INSERT INTO $table SELECT number, 100 - number, 0 FROM numbers(10)"

    # This mutation is not finished while the merges are stopped, so the next one is delayed.
    $CLICKHOUSE_CLIENT -q "ALTER TABLE $table UPDATE d = d + 1 WHERE 1 SETTINGS mutations_sync = 0"
    wait_for "$unfinished" 1

    # It is checked against the sorting key `a`, and then it waits.
    local query_id="${CLICKHOUSE_DATABASE}_${table}_delayed_mutation"
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "ALTER TABLE $table UPDATE x = x + 1 WHERE 1 SETTINGS mutations_sync = 0" > "${CLICKHOUSE_TMP}/${query_id}.out" 2>&1 &
    local update_pid=$!
    wait_for "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND ProfileEvents['DelayedMutations'] > 0" 1

    local alter_result
    alter_result=$($CLICKHOUSE_CLIENT --allow_experimental_modify_sorting_key 1 -q "ALTER TABLE $table MODIFY ORDER BY x" 2>&1)
    local alter_failed=$?

    if [ "$changes" == "twice" ]; then
        # A data part with the sorting key `x`, and then the sorting key of the table is `a` again:
        # the column `x` is not in the sorting key of the table, but it is in the sorting key of this part.
        $CLICKHOUSE_CLIENT -q "INSERT INTO $table SELECT number + 10, 100 - number, 0 FROM numbers(10)"
        $CLICKHOUSE_CLIENT --allow_experimental_modify_sorting_key 1 -q "ALTER TABLE $table MODIFY ORDER BY a"
    fi

    wait $update_pid
    local update_failed=$?
    local update_result
    update_result=$(cat "${CLICKHOUSE_TMP}/${query_id}.out")
    rm -f "${CLICKHOUSE_TMP}/${query_id}.out"

    # Usually the sorting key is changed while the mutation waits, and the mutation is refused when it wakes up.
    # A replica of a replicated table writes the new keys to Keeper and applies them after that. If the mutation wakes up
    # in between, it is refused as well, with another error: it can be repeated when the replica has the new keys.
    # If ALTER was too slow, the mutation is assigned first, and then it is ALTER that is refused. But never both succeed.
    if [ $alter_failed -eq 0 ] && [ $update_failed -ne 0 ] && [[ "$update_result" == *ALTER_OF_COLUMN_IS_FORBIDDEN* || "$update_result" == *CANNOT_ASSIGN_ALTER* ]]; then
        echo "$table: either the mutation or the change of the sorting key is refused"
    elif [ $alter_failed -ne 0 ] && [ $update_failed -eq 0 ] && [[ "$alter_result" == *BAD_ARGUMENTS* ]]; then
        echo "$table: either the mutation or the change of the sorting key is refused"
    else
        echo "$table: unexpected: ALTER failed: $alter_failed ($alter_result), UPDATE failed: $update_failed ($update_result)"
    fi

    # The mutations that were assigned can be finished.
    $CLICKHOUSE_CLIENT -q "SYSTEM START MERGES $table"
    wait_for "$unfinished" 0
    $CLICKHOUSE_CLIENT -q "SELECT '$table', count(), sum(d) FROM $table"
}

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_modify_key_delayed"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_modify_key_delayed_twice"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_modify_key_delayed_r"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_modify_key_delayed_twice_r"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_modify_key_delayed (a UInt64, x UInt64, d UInt64)
    ENGINE = MergeTree ORDER BY a
    SETTINGS merge_parts_with_previous_sorting_key = 0,
        number_of_mutations_to_delay = 1, min_delay_to_mutate_ms = 3000, max_delay_to_mutate_ms = 3000"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_modify_key_delayed_twice (a UInt64, x UInt64, d UInt64)
    ENGINE = MergeTree ORDER BY a
    SETTINGS merge_parts_with_previous_sorting_key = 0,
        number_of_mutations_to_delay = 1, min_delay_to_mutate_ms = 3000, max_delay_to_mutate_ms = 3000"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_modify_key_delayed_r (a UInt64, x UInt64, d UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_delayed_r', 'r1') ORDER BY a
    SETTINGS merge_parts_with_previous_sorting_key = 0,
        number_of_mutations_to_delay = 1, min_delay_to_mutate_ms = 3000, max_delay_to_mutate_ms = 3000"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_modify_key_delayed_twice_r (a UInt64, x UInt64, d UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_delayed_twice_r', 'r1') ORDER BY a
    SETTINGS merge_parts_with_previous_sorting_key = 0,
        number_of_mutations_to_delay = 1, min_delay_to_mutate_ms = 3000, max_delay_to_mutate_ms = 3000"

# The four cases do not depend on each other, and each of them waits for its mutation.
run_case t_modify_key_delayed once > "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_case1.out" 2>&1 &
run_case t_modify_key_delayed_twice twice > "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_case2.out" 2>&1 &
run_case t_modify_key_delayed_r once > "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_case3.out" 2>&1 &
run_case t_modify_key_delayed_twice_r twice > "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_case4.out" 2>&1 &
wait

for i in 1 2 3 4; do
    cat "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_case$i.out"
    rm -f "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_case$i.out"
done

$CLICKHOUSE_CLIENT -q "DROP TABLE t_modify_key_delayed"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_modify_key_delayed_twice"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_modify_key_delayed_r"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_modify_key_delayed_twice_r"
