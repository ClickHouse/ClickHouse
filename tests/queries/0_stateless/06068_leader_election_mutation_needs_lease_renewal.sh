#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-parallel: uses failpoints
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# The file of a mutation of a `leader_election` table is published on the shared storage by a request, and the request
# can reach the storage after the lease of the node has expired and the next leader has listed the mutations of the
# table: that leader does not have the mutation and does not execute it. So a mutation is reported as accepted only
# after the node has renewed its lease once more after the file was published. Here a failpoint says that there was
# no such renewal: the command fails, the mutation is not left in the table, and the next one is accepted and applied.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

no_renewal="merge_tree_leader_election_no_lease_renewal_after_mutation_published"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${no_renewal}"
}
trap cleanup EXIT

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk="disk(name = '${disk_name}', type = s3_plain_rewritable, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS elected;

CREATE TABLE elected (key Int32, value UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS disk = ${disk}, leader_election = 1;
"

# Wait until the only node of the table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO elected SELECT number, number FROM numbers(100)" 2>/dev/null && break
    sleep 1
done

# The mutations that the table has, the files of mutations on the shared storage, and the data.
function table_state()
{
    $CLICKHOUSE_CLIENT -m -q "
        SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'elected';
        SELECT count() FROM system.remote_data_paths WHERE disk_name = '${disk_name}' AND match(local_path, '/mutation_[0-9]+[.]txt\$');
        SELECT count(), sum(value) FROM elected;"
}

echo '-- the lease is not renewed after the file of the mutation was published: the mutation is not accepted'
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${no_renewal}"
$CLICKHOUSE_CLIENT -q "ALTER TABLE elected UPDATE value = value + 1000 WHERE 1 SETTINGS mutations_sync = 2" 2>&1 | grep -o -m 1 -F 'TABLE_IS_READ_ONLY'
table_state

echo '-- the next mutation is accepted and applied'
$CLICKHOUSE_CLIENT -q "ALTER TABLE elected UPDATE value = value + 1 WHERE 1 SETTINGS mutations_sync = 2"
table_state

$CLICKHOUSE_CLIENT -q "DROP TABLE elected"
