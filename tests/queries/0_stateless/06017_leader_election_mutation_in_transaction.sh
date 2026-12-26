#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# A mutation started inside a transaction writes its file twice: when it starts, and when the transaction commits and
# stores its commit number into the file. The second write is not fenced by the leadership lease, so a table with
# `leader_election` does not start such a mutation at all.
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

CREATE TABLE elected (key Int32, value UInt64) ENGINE = MergeTree ORDER BY key SETTINGS disk = ${disk}, leader_election = 1;
CREATE TABLE elected_alias ENGINE = Alias(currentDatabase(), elected);
"

# Wait until the only node of the table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO elected SELECT number, number FROM numbers(10)" 2>/dev/null && break
    sleep 1
done

echo '-- the table itself'
$CLICKHOUSE_CLIENT -m -q "
BEGIN TRANSACTION;
ALTER TABLE elected UPDATE value = value + 100 WHERE 1; -- { serverError NOT_IMPLEMENTED }
ROLLBACK;
"

echo '-- an Alias table in front of it'
$CLICKHOUSE_CLIENT -m -q "
BEGIN TRANSACTION;
ALTER TABLE elected_alias UPDATE value = value + 100 WHERE 1; -- { serverError NOT_IMPLEMENTED }
ROLLBACK;
"

echo '-- an Alias table in front of it, when unsupported queries inside a transaction do not throw'
# The client stops at the exception, and the transaction is rolled back when its session ends.
$CLICKHOUSE_CLIENT -m -q "
SET throw_on_unsupported_query_inside_transaction = 0;
BEGIN TRANSACTION;
ALTER TABLE elected_alias UPDATE value = value + 100 WHERE 1;
" 2>&1 | grep -o -F -m 1 'A mutation inside a transaction is not supported for tables with the leader_election setting'

echo '-- no mutation was started, and the same mutation runs outside of a transaction'
$CLICKHOUSE_CLIENT -m -q "
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'elected';
SELECT sum(value) FROM elected;
ALTER TABLE elected_alias UPDATE value = value + 100 WHERE 1 SETTINGS mutations_sync = 1;
SELECT sum(value) FROM elected;

DROP TABLE elected_alias;
DROP TABLE elected;
"
