#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# No partition command of a table with `leader_election` runs inside a transaction. `DROP DETACHED` and a move to
# another disk are not a part of a transaction at all: they would change the shared storage at once, and `ROLLBACK`
# would not take that back.
# A query that names the table itself is refused earlier, because the disks of the table do not support transactions.
# A query that names an `Alias` table in front of it gets to the table when
# `throw_on_unsupported_query_inside_transaction` is disabled.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk="disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', type = s3_plain_rewritable, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS elected_alias;
DROP TABLE IF EXISTS elected;

CREATE TABLE elected (key Int32, value UInt64) ENGINE = MergeTree PARTITION BY key % 2 ORDER BY key SETTINGS disk = ${disk}, leader_election = 1;
CREATE TABLE elected_alias ENGINE = Alias(currentDatabase(), elected);
"

# Wait until the only node of the table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO elected SELECT number, number FROM numbers(10)" 2>/dev/null && break
    sleep 1
done

$CLICKHOUSE_CLIENT -q "ALTER TABLE elected DETACH PARTITION 1"

echo '-- the table itself'
$CLICKHOUSE_CLIENT -m -q "
SET allow_drop_detached = 1;
BEGIN TRANSACTION;
ALTER TABLE elected DROP DETACHED PARTITION ALL; -- { serverError NOT_IMPLEMENTED }
ROLLBACK;
"

echo '-- an Alias table in front of it, when unsupported queries inside a transaction do not throw'
# The client stops at the exception, and the transaction is rolled back when its session ends.
for command in "DROP DETACHED PARTITION ALL" "MOVE PARTITION 0 TO DISK '${CLICKHOUSE_TEST_UNIQUE_NAME}'"; do
    $CLICKHOUSE_CLIENT -m -q "
    SET throw_on_unsupported_query_inside_transaction = 0, allow_drop_detached = 1;
    BEGIN TRANSACTION;
    ALTER TABLE elected_alias ${command};
    " 2>&1 | grep -o -F -m 1 'inside a transaction is not supported for tables with the leader_election setting'
done

echo '-- the detached part is in place, and the same command runs outside of a transaction'
$CLICKHOUSE_CLIENT -m -q "
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'elected';
ALTER TABLE elected_alias DROP DETACHED PARTITION ALL SETTINGS allow_drop_detached = 1;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'elected';

DROP TABLE elected_alias;
DROP TABLE elected;
"
