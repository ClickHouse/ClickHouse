#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database, no-shared-merge-tree
# - no-fasttest: failpoints are not available in the fast test build.
# - no-parallel: the test holds a merge and a mutation with the server-global failpoint `merge_task_projection_stage_pause`.
# - no-replicated-database: the DDL is replayed on other servers, where the failpoint is not enabled.
# - no-shared-merge-tree: SharedMergeTree selects parts to mutate in a separate code path.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./mergetree_mutations.lib
. "$CURDIR"/mergetree_mutations.lib

# A part held by a merge or by an earlier mutation has a reason in `system.mutations.parts_postpone_reasons`.

cleanup() {
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause" 2>/dev/null
    wait
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_postpone_held SYNC" 2>/dev/null
}
trap cleanup EXIT

# Polls until the query prints the expected value, for at most 60 seconds.
function wait_for_value()
{
    local query=$1
    local expected=$2
    local deadline poll_s
    deadline=$(mutation_wait_deadline 60)
    while clickhouse_test_time_left
    do
        poll_s=$(( deadline - SECONDS ))
        if (( poll_s <= 0 )); then break; fi
        if [[ $(timeout --foreground -k 1 "$poll_s" $CLICKHOUSE_CLIENT --query "$query") == "$expected" ]]; then
            return
        fi
        sleep 0.3
    done
    echo "Timed out waiting for '$expected' from: $query"
}

$CLICKHOUSE_CLIENT --query "
    SET async_insert = 0;
    DROP TABLE IF EXISTS t_postpone_held SYNC;
    CREATE TABLE t_postpone_held (p UInt8, k UInt64, v UInt64, PROJECTION p_merge (SELECT count()))
        ENGINE = MergeTree PARTITION BY p ORDER BY k;
    SYSTEM STOP MERGES t_postpone_held;
    INSERT INTO t_postpone_held VALUES (0, 0, 0);
    INSERT INTO t_postpone_held VALUES (1, 1, 0);
    INSERT INTO t_postpone_held VALUES (1, 2, 0);
    ALTER TABLE t_postpone_held ADD PROJECTION p_mutate (SELECT max(k));
    SYSTEM ENABLE FAILPOINT merge_task_projection_stage_pause;
    SYSTEM START MERGES t_postpone_held;
"

# A merge of partition 1 holds both of its parts (a background merge may take them first, with the same effect).
$CLICKHOUSE_CLIENT --query "OPTIMIZE TABLE t_postpone_held PARTITION 1 FINAL SETTINGS optimize_throw_if_noop = 0" >/dev/null 2>&1 &
wait_for_value "SELECT count() FROM system.merges WHERE database = currentDatabase() AND table = 't_postpone_held' AND NOT is_mutation" 1

# The first mutation takes the only free part, 0_1_1_0, and pauses while building `p_mutate`.
$CLICKHOUSE_CLIENT --query "ALTER TABLE t_postpone_held MATERIALIZE PROJECTION p_mutate SETTINGS mutations_sync = 0"
first_mutation=$($CLICKHOUSE_CLIENT --query "SELECT mutation_id FROM system.mutations WHERE database = currentDatabase() AND table = 't_postpone_held' AND command LIKE '%MATERIALIZE PROJECTION%'")
wait_for_mutation_in_progress t_postpone_held "$first_mutation"

# Registering the second mutation selects parts again, and all of them are held now.
$CLICKHOUSE_CLIENT --query "ALTER TABLE t_postpone_held UPDATE v = 1 WHERE 1 SETTINGS mutations_sync = 0"
wait_for_value "SELECT length(parts_postpone_reasons) FROM system.mutations WHERE database = currentDatabase() AND table = 't_postpone_held' AND command LIKE '%UPDATE%'" 3

$CLICKHOUSE_CLIENT --query "
    SELECT command, parts_in_progress_names, parts_postpone_reasons, latest_fail_reason
    FROM system.mutations WHERE database = currentDatabase() AND table = 't_postpone_held' ORDER BY mutation_id"

# The holds end while merges are stopped, so no selection runs: the reasons of the held parts must go with the holds.
$CLICKHOUSE_CLIENT --query "SYSTEM STOP MERGES t_postpone_held"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
wait
wait_for_value "SELECT count() FROM system.merges WHERE database = currentDatabase() AND table = 't_postpone_held'" 0
$CLICKHOUSE_CLIENT --query "
    SELECT command, parts_postpone_reasons
    FROM system.mutations WHERE database = currentDatabase() AND table = 't_postpone_held' ORDER BY mutation_id"
$CLICKHOUSE_CLIENT --query "SYSTEM START MERGES t_postpone_held"

wait_for_all_mutations t_postpone_held

$CLICKHOUSE_CLIENT --query "
    SELECT command, is_done, parts_postpone_reasons
    FROM system.mutations WHERE database = currentDatabase() AND table = 't_postpone_held' ORDER BY mutation_id;
    SELECT p, k, v FROM t_postpone_held ORDER BY k;
"
