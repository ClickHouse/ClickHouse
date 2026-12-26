#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# `KILL MUTATION` on the leader of a `leader_election` table: the mutation is removed from the memory of the leader
# and from the shared storage, it is not applied afterwards, and the next mutation is.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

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

# The number of the files of mutations of the table on the shared storage.
function mutation_files()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT uniqExact(local_path) FROM system.remote_data_paths
        WHERE disk_name = '${disk_name}' AND match(local_path, '/mutation_[0-9]+[.]txt\$')"
}

echo '-- a mutation that does not run while the merges are stopped'
$CLICKHOUSE_CLIENT -m -q "
SYSTEM STOP MERGES elected;
ALTER TABLE elected UPDATE value = value + 1000 WHERE 1 SETTINGS mutations_sync = 0;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'elected' AND NOT is_done;
"
mutation_files

echo '-- the mutation is killed'
$CLICKHOUSE_CLIENT -m -q "
KILL MUTATION WHERE database = currentDatabase() AND table = 'elected' FORMAT Null;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'elected';
"
mutation_files

echo '-- it is not applied, and the next mutation is'
$CLICKHOUSE_CLIENT -m -q "
SYSTEM START MERGES elected;
ALTER TABLE elected UPDATE value = value + 1 WHERE 1 SETTINGS mutations_sync = 1;
SELECT count(), sum(value) FROM elected;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'elected' AND NOT is_done;
"

$CLICKHOUSE_CLIENT -q "DROP TABLE elected"
