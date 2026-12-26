#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-fasttest, no-simple-replicated-merge-tree
# Tag no-simple-replicated-merge-tree: `FORGET PARTITION` is not supported
# no-replicated-database: the table has explicit `ReplicatedMergeTree` arguments.
# no-shared-merge-tree: the test relies on `FORGET PARTITION` removing the block numbers of a `ReplicatedMergeTree` partition.
# no-fasttest: waits for the cleanup thread.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `FORGET PARTITION` restarts the block numbers of a partition, so the next `INSERT` writes a part with the name of a
# dropped one. The query condition cache entries of the dropped part must not be used.

# The uncompressed and mmapped file caches are keyed by file path, so they can serve the dropped part's data here too.
SETTINGS="SET use_query_condition_cache = 1, use_uncompressed_cache = 0, min_bytes_to_use_mmap_io = 0, insert_keeper_fault_injection_probability = 0;"

# Ends a case that cannot go on: its table may still have the parts that the rest of the case expects to be gone.
function give_up()
{
    local table=$1 reason=$2
    echo "$table: $reason" >&2
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS $table SYNC"
}

function check()
{
    local table=$1 rows_before=$2 rows_after=$3 lost_reply=${4:-}

    # If a query fails before `DROP PARTITION`, the part of the first `INSERT` stays, and nothing below removes it.
    $CLICKHOUSE_CLIENT -m -q "
        $SETTINGS
        CREATE TABLE $table (p UInt8, k UInt64, s String)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/$table', 'r1') PARTITION BY p ORDER BY k
        SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', old_parts_lifetime = 0,
            cleanup_delay_period = 1, max_cleanup_delay_period = 1, cleanup_delay_period_random_add = 0;
        INSERT INTO $table SELECT 1, number, 'pear' FROM numbers($rows_before);
        SELECT name, marks FROM system.parts WHERE database = currentDatabase() AND table = '$table' AND active;
        SELECT sum(k) FROM $table WHERE length(s) = 5;
        ALTER TABLE $table DROP PARTITION 1;
    " || { give_up "$table" "the setup failed"; return 1; }

    # `DROP PARTITION` does not wait until the dropped parts are removed, and `FORGET PARTITION` needs it.
    # Without `_state`, `system.parts` omits the parts that are being deleted.
    # An empty answer means that the query failed: it is neither "no parts" nor a reason to ask again.
    local parts
    while parts=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '$table' AND notEmpty(_state)") \
        && [[ $parts != 0 ]] && clickhouse_test_time_left; do
        sleep 0.5
    done
    [[ $parts == 0 ]] || { give_up "$table" "the parts of the dropped partition were not removed"; return 1; }

    local forget="ALTER TABLE $table FORGET PARTITION 1;"
    if [[ -n $lost_reply ]]; then
        # The Keeper removal of `FORGET PARTITION` took effect, but its reply was lost, so the query failed.
        $CLICKHOUSE_KEEPER_CLIENT -q "rm '/clickhouse/tables/$CLICKHOUSE_DATABASE/$table/block_numbers/1'"
        # Any other error, e.g. `Partition 1 is not empty`, means the partition still has parts, whose names the next
        # `INSERT` would reuse.
        if ! $CLICKHOUSE_CLIENT -q "ALTER TABLE $table FORGET PARTITION 1" 2>&1 | grep -q 'Partition 1 is unknown'; then
            echo "FORGET PARTITION did not report partition 1 as unknown" >&2
            $CLICKHOUSE_CLIENT -q "DROP TABLE $table SYNC"
            return 1
        fi
        # `SYSTEM RESTART REPLICA` drops the cached existence of the removed node, which the next `INSERT` would rely on.
        $CLICKHOUSE_CLIENT -q "SYSTEM RESTART REPLICA $table"
        forget=""
    fi

    $CLICKHOUSE_CLIENT -m -q "
        $SETTINGS
        $forget
        INSERT INTO $table SELECT 1, number, 'apple' FROM numbers($rows_after);
        SELECT name, marks FROM system.parts WHERE database = currentDatabase() AND table = '$table' AND active;
        SELECT sum(k) FROM $table WHERE length(s) = 5;
        SELECT sum(k) FROM $table WHERE length(s) = 5;
        DROP TABLE $table SYNC;
    "
}

# The new part has fewer marks than the dropped one.
check t_fewer 1000 16
# The new part has more marks than the dropped one.
check t_more 16 1000
# The new part has as many marks as the dropped one.
check t_same 16 16
# The same, but `FORGET PARTITION` failed after its Keeper removal took effect.
check t_lost_reply 16 16 lost_reply
