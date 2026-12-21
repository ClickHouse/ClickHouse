#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# The file of a mutation of a `leader_election` table is on the shared storage, and its name is the version of the
# mutation, which is a block number. A node counts the block numbers from what it finds on the storage, so after
# a mutation was killed the next leader would give its version, and the name of its file, to another mutation.
# A request of a former leader that removes the file and reaches the storage late would then remove that other
# mutation. So the lease records the highest version of a mutation, and a node that acquires the lease counts
# from it: the version of a killed mutation is not given again after the table is loaded once more.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk="disk(name = '${disk_name}', type = s3_plain_rewritable, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"

# The table is loaded again below, and its node takes the lease that it has left only after the session timeout.
$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS elected;

CREATE TABLE elected (key Int32, value UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS disk = ${disk}, leader_election = 1, leader_election_heartbeat_interval = 3, leader_election_session_timeout = 10;
"

# Wait until the only node of the table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO elected SELECT number, number FROM numbers(100)" 2>/dev/null && break
    sleep 1
done

# The highest version of a mutation of the table.
function max_mutation_version()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT max(toUInt64(extract(mutation_id, '[0-9]+'))) FROM system.mutations
        WHERE database = currentDatabase() AND table = 'elected'"
}

echo '-- a mutation that does not run while the merges are stopped'
$CLICKHOUSE_CLIENT -m -q "
SYSTEM STOP MERGES elected;
ALTER TABLE elected UPDATE value = value + 1000 WHERE 1 SETTINGS mutations_sync = 0;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'elected' AND NOT is_done;
"
killed_version=$(max_mutation_version)

echo '-- the mutation is killed, and the table is loaded again'
$CLICKHOUSE_CLIENT -m -q "
KILL MUTATION WHERE database = currentDatabase() AND table = 'elected' FORMAT Null;
DETACH TABLE elected;
ATTACH TABLE elected;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'elected';
"

echo '-- the next mutation does not get the version of the killed one'
# The table accepts the mutation once its only node is the leader again.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "ALTER TABLE elected UPDATE value = value + 1 WHERE 1 SETTINGS mutations_sync = 0" 2>/dev/null && break
    sleep 1
done
next_version=$(max_mutation_version)
if [[ -n "$killed_version" && -n "$next_version" && "$next_version" -gt "$killed_version" ]]; then
    echo 'the version is greater'
else
    echo "the version of the killed mutation is ${killed_version}, and the version of the next one is ${next_version}"
fi

echo '-- and it is applied, while the killed one is not'
while clickhouse_test_time_left; do
    [[ $($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.mutations
        WHERE database = currentDatabase() AND table = 'elected' AND NOT is_done") == 0 ]] && break
    sleep 0.5
done
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(value) FROM elected"

$CLICKHOUSE_CLIENT -q "DROP TABLE elected"
