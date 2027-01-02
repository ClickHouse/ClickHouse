#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest, no-shared-merge-tree, no-replicated-database
# no-parallel: `replicated_queue_fail_next_entry` is a server-global ONCE failpoint, so a concurrent copy
#              of the test would consume it instead of the ALTER_METADATA entry of this test
# no-fasttest: the tests with failpoints run alone, and such tests are kept out of the fast test
# no-shared-merge-tree: the test is about the replication queue of ReplicatedMergeTree
# no-replicated-database: the test holds the ALTER_METADATA entry of one of the replicas

# A replica that has not applied `ALTER TABLE ... MODIFY ORDER BY` yet can fetch a data part with the new
# sorting key. It does not know the keys of this part, so it has no primary index to load for it. The cache
# of primary indexes is prewarmed when a part is fetched and by `SYSTEM PREWARM PRIMARY INDEX CACHE`:
# nothing is put into the cache for such a part, otherwise an empty index would be found there
# also after the replica has applied the ALTER, and the primary index of the part would not be used.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

function restore_failpoints()
{
    # Unconditionally: nothing guarantees that the ONCE failpoint was consumed, and a failpoint
    # that is left enabled fires in whatever test runs next.
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT replicated_queue_fail_next_entry" ||:

    if [ -z "${held_replica:-}" ]; then
        return
    fi

    # Let the failed ALTER_METADATA entry be executed.
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT replicated_queue_unfail_entries" ||:
    $CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA $held_replica" ||:
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT replicated_queue_unfail_entries" ||:
}
trap restore_failpoints EXIT

TABLE_SETTINGS="use_primary_key_cache = 1, prewarm_primary_key_cache = 1, primary_key_lazy_load = 1, index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, max_bytes_to_merge_at_max_space_in_pool = 0"

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS t_modify_key_cache_r1;
    DROP TABLE IF EXISTS t_modify_key_cache_r2;

    CREATE TABLE t_modify_key_cache_r1 (a UInt64, b UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_cache', 'r1') ORDER BY a
    SETTINGS $TABLE_SETTINGS;

    CREATE TABLE t_modify_key_cache_r2 (a UInt64, b UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_cache', 'r2') ORDER BY a
    SETTINGS $TABLE_SETTINGS;

    -- No entry is left in the queues that could consume the failpoint instead of ALTER_METADATA.
    SYSTEM SYNC REPLICA t_modify_key_cache_r1;
    SYSTEM SYNC REPLICA t_modify_key_cache_r2;
"

# The ALTER_METADATA entry fails on one of the replicas: this replica keeps the entry in its queue and keeps the sorting key,
# and the other one applies the ALTER.
$CLICKHOUSE_CLIENT -m --allow_experimental_modify_sorting_key 1 --force_primary_key_reverse_order 0 -q "
    SYSTEM ENABLE FAILPOINT replicated_queue_fail_next_entry;
    ALTER TABLE t_modify_key_cache_r1 MODIFY ORDER BY b SETTINGS alter_sync = 0;

    SYSTEM SYNC REPLICA t_modify_key_cache_r1 PULL;
    SYSTEM SYNC REPLICA t_modify_key_cache_r2 PULL;
"

# Which of the replicas has consumed the failpoint is not fixed.
held_replica=
advanced_replica=
for ((i = 0; i < 300; ++i)); do
    key1=$($CLICKHOUSE_CLIENT -q "SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_cache_r1'")
    key2=$($CLICKHOUSE_CLIENT -q "SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_cache_r2'")
    if [[ $key1 == "b" && $key2 == "a" ]]; then
        held_replica=t_modify_key_cache_r2 && advanced_replica=t_modify_key_cache_r1 && break
    fi
    if [[ $key2 == "b" && $key1 == "a" ]]; then
        held_replica=t_modify_key_cache_r1 && advanced_replica=t_modify_key_cache_r2 && break
    fi
    sleep 0.1
done
if [[ -z $held_replica ]]; then
    echo "The sorting keys of the replicas did not diverge" >&2 && exit 1
fi

# A part with the new sorting key, which the replica that lags behind fetches (the fetch prewarms the cache).
$CLICKHOUSE_CLIENT -m --insert_keeper_fault_injection_probability=0 -q "
    INSERT INTO $advanced_replica SELECT number, 1000 - number FROM numbers(1000);
    SYSTEM SYNC REPLICA $advanced_replica PULL;
"

for ((i = 0; i < 300; ++i)); do
    fetched=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '$held_replica' AND active AND sorting_key_version = 1")
    if [[ $fetched -eq 1 ]]; then
        break
    fi
    sleep 0.1
done

echo -n 'the replica that lags behind has the previous sorting key: '
$CLICKHOUSE_CLIENT -q "SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = '$held_replica'"
echo -n 'its parts (marks, the version of the sorting key): '
$CLICKHOUSE_CLIENT -q "SELECT marks, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = '$held_replica' AND active"

# The other way to prewarm the cache, and a read of the part whose keys the replica does not know.
$CLICKHOUSE_CLIENT -q "SYSTEM PREWARM PRIMARY INDEX CACHE $held_replica"
echo -n 'a read while the replica lags behind: '
$CLICKHOUSE_CLIENT -q "SELECT a, b FROM $held_replica WHERE b = 1"

# The replica applies the ALTER.
restore_failpoints
trap '' EXIT

$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA $held_replica"

echo -n 'the sorting key of the replica that lagged behind: '
$CLICKHOUSE_CLIENT -q "SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = '$held_replica'"

# The primary index of the part is used. The query condition cache would hide it: the read above has filled it.
echo -n 'the granules to read: '
$CLICKHOUSE_CLIENT --enable_parallel_replicas 0 --use_query_condition_cache 0 -q "
    SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT a, b FROM $held_replica WHERE b = 1) WHERE explain LIKE '%Granules: %/%'"
echo -n 'a read with the primary index: '
$CLICKHOUSE_CLIENT --enable_parallel_replicas 0 --use_query_condition_cache 0 -q "SELECT a, b FROM $held_replica WHERE b = 1 SETTINGS force_primary_key = 1, max_rows_to_read = 10"

held_replica=

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE t_modify_key_cache_r1;
    DROP TABLE t_modify_key_cache_r2;
"
