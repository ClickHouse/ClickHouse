#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-shared-merge-tree, no-replicated-database, no-fasttest
# Tag no-parallel: replicated_queue_fail_next_entry is a server-global ONCE failpoint, so a
#                  concurrent test would consume it instead of our ALTER_METADATA
# Tag no-shared-merge-tree: tests ReplicatedMergeTree queue behaviour with failpoints
# Tag no-replicated-database: the test drives ALTER_METADATA on individual replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

function restore_failpoints()
{
    # Unconditionally: nothing above guarantees the ONCE failpoint was consumed, and a fail point
    # left armed is server-global state that fires in whatever test runs next.
    $CLICKHOUSE_CLIENT -q "system disable failpoint replicated_queue_fail_next_entry" ||:

    if [ -z "${held_replica:-}" ]; then
        return
    fi

    # Let the failed ALTER_METADATA succeed again, to avoid endless errors in logs
    $CLICKHOUSE_CLIENT -q "system enable failpoint replicated_queue_unfail_entries" ||:
    $CLICKHOUSE_CLIENT -q "system sync replica $held_replica" ||:
    $CLICKHOUSE_CLIENT -q "system disable failpoint replicated_queue_unfail_entries" ||:
    $CLICKHOUSE_CLIENT -q "system start replication queues $advanced_replica" ||:
}
trap restore_failpoints EXIT

echo 'one replica:'

# A MATERIALIZE TTL that is still queued when the table loses its TTL must finish as a no-op
# and must not block the mutations queued after it.
$CLICKHOUSE_CLIENT -m --insert_keeper_fault_injection_probability=0 -q "
    drop table if exists t_rmt;
    create table t_rmt (k UInt32, d DateTime('UTC'), v UInt8)
        engine = ReplicatedMergeTree('/clickhouse/tables/{database}/t_rmt', 'r1') order by k ttl d + interval 1 day;
    insert into t_rmt select number, toDateTime('2100-01-01 00:00:00', 'UTC'), 0 from numbers(100);

    system stop merges t_rmt;
    alter table t_rmt materialize ttl settings mutations_sync = 0;
    alter table t_rmt remove ttl settings alter_sync = 2;
"
$CLICKHOUSE_CLIENT -q "alter table t_rmt materialize ttl" 2>&1 | grep -o -m1 'INCORRECT_QUERY'
$CLICKHOUSE_CLIENT -m -q "
    system start merges t_rmt;
    alter table t_rmt update v = 1 where 1 settings mutations_sync = 2, max_execution_time = 120;

    select count(), sum(v) from t_rmt;
    select command, is_done, latest_fail_reason from system.mutations
    where database = currentDatabase() and table = 't_rmt' order by command;
    drop table t_rmt;
"

echo 'lagging replica:'

# A replica that has not applied the ALTER that added a TTL yet must not skip MATERIALIZE TTL:
# its clone of the part would win against the TTL-aware replica, and the expired row would stay.
$CLICKHOUSE_CLIENT -m --insert_keeper_fault_injection_probability=0 -q "
    drop table if exists data_r1;
    drop table if exists data_r2;

    -- Merges disabled: a merge would apply the TTL on its own.
    create table data_r1 (d DateTime('UTC'), v UInt8) engine = ReplicatedMergeTree('/clickhouse/tables/{database}/data', 'r1') order by tuple()
        settings max_bytes_to_merge_at_max_space_in_pool = 0, ttl_only_drop_parts = 0, materialize_ttl_recalculate_only = 0;
    create table data_r2 (d DateTime('UTC'), v UInt8) engine = ReplicatedMergeTree('/clickhouse/tables/{database}/data', 'r2') order by tuple()
        settings max_bytes_to_merge_at_max_space_in_pool = 0, ttl_only_drop_parts = 0, materialize_ttl_recalculate_only = 0;

    insert into data_r1 values ('2000-01-01 00:00:00', 1), ('2100-01-01 00:00:00', 2);

    -- Sync both replicas before enabling the failpoint, so no pending queue entry
    -- (e.g. GET_PART for data_r2) can consume the ONCE failpoint instead of ALTER_METADATA.
    system sync replica data_r1;
    system sync replica data_r2;
"

# Fail ALTER_METADATA on one of the replicas, so it stays without the TTL.
$CLICKHOUSE_CLIENT -m -q "
    system enable failpoint replicated_queue_fail_next_entry;
    alter table data_r1 modify ttl d + interval 1 day settings materialize_ttl_after_modify = 0, alter_sync = 0;

    system sync replica data_r1 pull;
    system sync replica data_r2 pull;
"

# Which replica consumes the ONCE failpoint is not fixed, so measure it.
held_replica=
advanced_replica=
for ((i = 0; i < 300; ++i)); do
    mv1=$($CLICKHOUSE_CLIENT -q "select metadata_version from system.tables where database = currentDatabase() and name = 'data_r1'")
    mv2=$($CLICKHOUSE_CLIENT -q "select metadata_version from system.tables where database = currentDatabase() and name = 'data_r2'")
    if [[ $mv1 -gt $mv2 ]]; then
        held_replica=data_r2 && advanced_replica=data_r1 && break
    fi
    if [[ $mv2 -gt $mv1 ]]; then
        held_replica=data_r1 && advanced_replica=data_r2 && break
    fi
    sleep 0.1
done
if [[ -z $held_replica ]]; then
    echo "Table metadata version did not diverge between the replicas" >&2 && exit 1
fi

# The held replica gets to the MUTATE_PART first.
$CLICKHOUSE_CLIENT -m -q "
    system stop replication queues $advanced_replica;
    alter table $advanced_replica materialize ttl settings mutations_sync = 0;
"

tried=0
for ((i = 0; i < 300; ++i)); do
    tried=$($CLICKHOUSE_CLIENT -q "
        select (select count() from system.replication_queue where database = currentDatabase() and table = '$held_replica' and type = 'MUTATE_PART' and num_tries > 0) > 0
            or (select countIf(data_version = 0) from system.parts where database = currentDatabase() and table = '$held_replica' and active) = 0")
    if [[ $tried -eq 1 ]]; then
        break
    fi
    sleep 0.1
done
echo -n 'held replica tried to mutate the part: '
echo "$tried"

restore_failpoints
trap '' EXIT
held_replica=

$CLICKHOUSE_CLIENT -m -q "
    system sync replica data_r1;
    system sync replica data_r2;
"

done_mutations=0
for ((i = 0; i < 300; ++i)); do
    done_mutations=$($CLICKHOUSE_CLIENT -q "select countIf(is_done) from system.mutations where database = currentDatabase() and table in ('data_r1', 'data_r2')")
    if [[ $done_mutations -eq 2 ]]; then
        break
    fi
    sleep 0.1
done
echo -n 'mutation done on both replicas: '
$CLICKHOUSE_CLIENT -q "select countIf(is_done and latest_fail_reason = '') = 2 from system.mutations where database = currentDatabase() and table in ('data_r1', 'data_r2')"
echo 'data on data_r1:'
$CLICKHOUSE_CLIENT -q "select d, v from data_r1 order by d"
echo 'data on data_r2:'
$CLICKHOUSE_CLIENT -q "select d, v from data_r2 order by d"

$CLICKHOUSE_CLIENT -m -q "
    drop table data_r1;
    drop table data_r2;
"
