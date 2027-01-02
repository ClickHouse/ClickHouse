#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# `RESTORE ... AS` creates a `leader_election` table and restores into it at once. The startup of the table only
# schedules its first election, so the restore waits for it: the only node of the new table restores into it as its
# leader instead of being refused as a follower with `TABLE_IS_READ_ONLY`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk="disk(name = '${disk_name}', type = s3_plain_rewritable, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS source;
DROP TABLE IF EXISTS destination;

CREATE TABLE source (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = ${disk}, leader_election = 1;
"

# Wait until the only node of the source table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO source SELECT number FROM numbers(100)" 2>/dev/null && break
    sleep 1
done

$CLICKHOUSE_CLIENT -q "BACKUP TABLE source TO ${backup} FORMAT Null"

# The destination does not exist: the restore creates it.
$CLICKHOUSE_CLIENT -q "RESTORE TABLE source AS destination FROM ${backup} FORMAT Null"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(x) FROM destination"

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE destination;
DROP TABLE source;
"
