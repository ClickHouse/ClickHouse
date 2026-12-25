#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# `RESTORE` of a `leader_election` table under a new name creates the table and writes into it right away, while the
# election of the new table has only started in the background. The `RESTORE` waits for the election instead of
# rejecting the table it has created as read-only.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk="disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', type = s3_plain_rewritable, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS elected;
DROP TABLE IF EXISTS restored;

CREATE TABLE elected (key Int32, value UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS disk = ${disk}, leader_election = 1;
"

# Wait until the only node of the table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO elected SELECT number, number FROM numbers(100)" 2>/dev/null && break
    sleep 1
done

$CLICKHOUSE_CLIENT -m -q "
BACKUP TABLE elected TO ${backup} FORMAT Null;
RESTORE TABLE elected AS restored FROM ${backup} FORMAT Null;
SELECT count(), sum(value) FROM restored;
DROP TABLE restored;
DROP TABLE elected;
"
