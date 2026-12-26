#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-ordinary-database, no-replicated-database, no-shared-merge-tree, no-parallel-replicas, no-random-detach
# Tag zookeeper: ReplicatedMergeTree
# Tag no-fasttest: the zero-copy phase needs the `s3_cache` storage policy
# Tag no-ordinary-database: transactions need an Atomic database
# Tag no-replicated-database: the table is created with an explicit replica path
# Tag no-shared-merge-tree: `need_remove_parts_in_order` requires a replicated, non-shared table
# Tag no-parallel-replicas: a reading query must hold the parts of the local replica
# Tag no-random-detach: reattaching the table reloads its outdated parts and drops the holders of the reading query,
#   so the expected removal-state reasons are not observed

# `system.parts.removal_state`, "The current state of part removal process."
# (src/Storages/System/StorageSystemParts.cpp), decodes why a cleanup round kept an outdated part.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./transactions.lib
. "$CUR_DIR"/transactions.lib

T="${CLICKHOUSE_DATABASE}"
CLEANUP="cleanup_delay_period = 1, max_cleanup_delay_period = 1, cleanup_delay_period_random_add = 0,
    merge_tree_clear_old_parts_interval_seconds = 1, simultaneous_parts_removal_limit = 0"

# Counts the outdated parts of $1 that match the predicate $3 and whose removal_state decodes to $2.
# The stamping round can be a background one, and a round whose `try_lock` of `grab_old_parts_mutex`
# loses returns without visiting the part, so the count is polled against an elapsed-time deadline,
# paced by a server-side pause; the cleanup thread retries every second (see `$CLEANUP`).
function count_in_state()
{
    local table=$1 state=$2 extra=$3 want=$4 res pause='' deadline=$((SECONDS + 30))
    while clickhouse_test_time_left
    do
        res=$($CLICKHOUSE_CLIENT -m -q "$pause
            SELECT count() FROM system.parts
            WHERE database = currentDatabase() AND table = '$table'
              AND _state = 'Outdated' AND removal_state = '$state' AND $extra")
        { [ "$res" = "$want" ] || [ "$SECONDS" -ge "$deadline" ]; } && break
        pause="SELECT sleepEachRow(0.1) FROM numbers(2) FORMAT Null;"   # paces the next turn
    done
    echo "$res"
}

#### "Part maybe visible for transactions": the merge committed after another transaction began.
# `max_bytes_to_merge_at_max_space_in_pool = 0` disables background merges, so only the explicit,
# transactional OPTIMIZE below may outdate the two inserted parts: a background merge would remove
# them non-transactionally (`VersionMetadata::canBeRemoved` accepts that at once), dropping the
# count to 1. OPTIMIZE FINAL ignores that setting (MergeTreeSettings.cpp:604).
$CLICKHOUSE_CLIENT -q "CREATE TABLE tx_vis (n Int64) ENGINE = MergeTree PARTITION BY n % 2 ORDER BY n
    SETTINGS $CLEANUP, max_bytes_to_merge_at_max_space_in_pool = 0"
# This transaction only holds a snapshot: the merged-away parts stay visible to it.
tx 1 "BEGIN TRANSACTION" >/dev/null
$CLICKHOUSE_CLIENT -m -q "INSERT INTO tx_vis VALUES (1); INSERT INTO tx_vis VALUES (3);"
$CLICKHOUSE_CLIENT -m -q "BEGIN TRANSACTION; OPTIMIZE TABLE tx_vis FINAL; COMMIT;"
# An empty partition drops nothing but runs one cleanup round synchronously; the count is polled
# all the same, and the transaction is rolled back only after the poll has returned.
$CLICKHOUSE_CLIENT -q "ALTER TABLE tx_vis DROP PARTITION 0"
echo -e "visible_to_transactions\t$(count_in_state tx_vis 'Part maybe visible for transactions' 1 2)"
tx 1 "ROLLBACK" >/dev/null

#### "Holds the delete bitmap of another part ...": the marker carries the only copy of the kills
#### of a part that a transaction still reads.
# The `Manual` selector leaves merging to the SYSTEM SCHEDULE MERGE below.
$CLICKHOUSE_CLIENT --enable_unique_key 1 -m -q "
    CREATE TABLE pin_marker (id UInt64, v String) ENGINE = MergeTree UNIQUE KEY (id) ORDER BY id
    SETTINGS $CLEANUP, old_parts_lifetime = 3600, merge_selector_algorithm = 'Manual';
    INSERT INTO pin_marker SELECT number, 'x' FROM numbers(6);
    INSERT INTO pin_marker SELECT number, 'y' FROM numbers(10, 6);
    DELETE FROM pin_marker WHERE id < 3;"
# Precondition: the marker is the only part with no rows, so `rows > 0` names the two data parts.
data_parts=$($CLICKHOUSE_CLIENT -q "
    SELECT arrayStringConcat(groupArray(concat('''', name, '''')), ', ') FROM system.parts
    WHERE database = currentDatabase() AND table = 'pin_marker' AND active AND rows > 0 FORMAT TSVRaw")
# This transaction only holds a snapshot: the part merged away below stays visible to it.
tx 2 "BEGIN TRANSACTION" >/dev/null
$CLICKHOUSE_CLIENT -m -q "
    -- A merge of a UNIQUE KEY table is transactional, so the part the marker's kills are for
    -- is outdated, and still read by the transaction above.
    SYSTEM SCHEDULE MERGE pin_marker PARTS $data_parts;
    SYSTEM SYNC MERGES pin_marker;
    -- Outdates the marker without a transaction and runs one cleanup round synchronously.
    TRUNCATE TABLE pin_marker;"
echo -e "pinned_by_delete_bitmap\t$(count_in_state pin_marker 'Holds the delete bitmap of another part that is still visible to readers' 1 1)"
tx 2 "ROLLBACK" >/dev/null

#### "Part ownership is not unique" on a mutation parent, "Waiting mutation parent" on its child.
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE zc_order (id UInt64, v UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/zc_order', '1')
    ORDER BY id SETTINGS $CLEANUP, old_parts_lifetime = 0, storage_policy = 's3_cache',
    allow_remote_fs_zero_copy_replication = 1;
    INSERT INTO zc_order SELECT number, number FROM numbers(20);"

# A reader of the pre-mutation part keeps a second owner of it alive until the client is killed.
# The `ARRAY JOIN range(20)` makes the query sleep 20 * 20 * 0.5 = 200 seconds, so the reader cannot
# end by itself while the mutations and the two polls below run: it ends only at the explicit `kill`
# after them. `query_plan_lift_up_array_join = 0` is required: lifting the sleep above the
# `ARRAY JOIN` would evaluate it per part row, cutting the 200 seconds down to 10.
$CLICKHOUSE_CLIENT --query_id "${T}_holder" --function_sleep_max_microseconds_per_block 10000000 -q "
    SELECT sleepEachRow(0.5) FROM zc_order ARRAY JOIN range(20) AS r
    SETTINGS max_block_size = 1, max_threads = 1, query_plan_lift_up_array_join = 0" >/dev/null 2>&1 &
holder_pid=$!
reading=0 pause='' deadline=$((SECONDS + 30))
while clickhouse_test_time_left
do
    reading=$($CLICKHOUSE_CLIENT -m -q "$pause
        SELECT count() FROM system.processes WHERE query_id = '${T}_holder' AND read_rows > 0")
    { [ "$reading" = "1" ] || [ "$SECONDS" -ge "$deadline" ]; } && break
    pause="SELECT sleepEachRow(0.1) FROM numbers(2) FORMAT Null;"
done
# Asserted, not assumed: without a running reader the two states below cannot appear at all.
echo -e "holder_reading\t$reading"

# Two mutations: the first outdates the held part, the second outdates the child of the held part.
$CLICKHOUSE_CLIENT -m -q "
    SET mutations_sync = 2;
    ALTER TABLE zc_order UPDATE v = v + 1 WHERE 1;
    ALTER TABLE zc_order UPDATE v = v + 1 WHERE 1;"

# Each reason is asserted on the one part it belongs to. `data_version` is the mutation version of
# a part, or its `min_block_number` when it was never mutated (`MergeTreePartInfo::getDataVersion`),
# and a mutation version is allocated after the block of the part it mutates: so the held parent is
# the part with `data_version = min_block_number`, its child the one above. Both are relative, so a
# retried block allocation cannot shift them; exchanging the two descriptions turns both counts to 0.
echo -e "non_unique_ownership_parent\t$(count_in_state zc_order 'Part ownership is not unique' 'data_version = min_block_number' 1)"
echo -e "skipped_mutation_parent_child\t$(count_in_state zc_order 'Waiting mutation parent to be removed' 'data_version > min_block_number' 1)"

kill "$holder_pid" 2>/dev/null
wait "$holder_pid" 2>/dev/null

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE tx_vis SYNC;
    DROP TABLE pin_marker SYNC;
    DROP TABLE zc_order SYNC;"
