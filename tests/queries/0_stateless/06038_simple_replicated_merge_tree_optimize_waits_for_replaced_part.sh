#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree
# no-shared-merge-tree: the test is about another table engine.

# A synchronous `OPTIMIZE` waits until the replica has the result of the merge. Another replica can produce the result
# and merge it once more before this replica obtains it. Then the query waits for the part that has replaced the result:
# while the replica has neither of them, it reads the old parts (here: the rows that the merge has deduplicated).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

QUERY_ID="${CLICKHOUSE_DATABASE}_optimize"

# The caller prints the parts after that, so a timeout shows up as a difference with the reference.
function wait_for_part()
{
    local table=$1
    local part=$2
    local deadline=$((SECONDS + 60))
    while (( SECONDS < deadline )); do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '$table' AND name = '$part' AND active")" == "1" ] && return
        sleep 0.1
    done
}

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    -- The replicas do not assign merges in background, and the first replica does not merge the parts by itself.
    CREATE TABLE r1 (k UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k
        SETTINGS max_replicated_merges_in_queue = 0, always_fetch_merged_part = 1;
    CREATE TABLE r2 (k UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY k
        SETTINGS max_replicated_merges_in_queue = 0;

    INSERT INTO r1 SETTINGS deduplicate_insert = 'disable' VALUES (1);
    INSERT INTO r1 SETTINGS deduplicate_insert = 'disable' VALUES (1);
    SYSTEM SYNC REPLICA r2;

    SYSTEM STOP FETCHES r1;
"

# The first replica assigns the merge and waits for the result: it can only fetch it, and the fetches are stopped.
(
    $CLICKHOUSE_CLIENT --query_id "$QUERY_ID" -q "OPTIMIZE TABLE r1 FINAL DEDUPLICATE SETTINGS alter_sync = 1"
    $CLICKHOUSE_CLIENT -q "SELECT 'rows on the first replica when the query has returned', count() FROM r1"
) &

# The second replica merges the parts.
wait_for_part r2 all_0_1_1

$CLICKHOUSE_CLIENT -q "
    -- And it merges the result once more: the part that the first replica waits for is replaced.
    OPTIMIZE TABLE r2 FINAL SETTINGS optimize_skip_merged_partitions = 0, alter_sync = 1;
    SELECT 'r2', name FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active;

    SYSTEM SYNC REPLICA r1 PULL;
"

# Nothing happens in background, so there is nothing to wait for: the query is given some time to return
# if it does not wait for the part that has replaced the result of its merge.
for _ in {1..10}
do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$QUERY_ID'") == 0 ]] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    SELECT 'the query waits', count() FROM system.processes WHERE query_id = '$QUERY_ID';
    SELECT 'rows on the first replica', count() FROM r1;
"

$CLICKHOUSE_CLIENT -q "SYSTEM START FETCHES r1"

wait

$CLICKHOUSE_CLIENT -q "
    SELECT 'r1', name FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
