#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# Tag no-shared-merge-tree: the test checks the metadata version handling of `ReplicatedMergeTree`, which `SharedMergeTree` does not share
# RESTORE raises the metadata version of a ReplicatedMergeTree table by re-setting its `metadata` znode once per version,
# several versions per ZooKeeper transaction. Each of them repeats the whole value, so with a large value the number of
# versions per transaction must be lower, to keep the transaction below the request size limit of ZooKeeper.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BACKUP_NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_CLIENT -q "CREATE TABLE t (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY id"
$CLICKHOUSE_CLIENT -q "INSERT INTO t SELECT number FROM numbers(10)"

alters=""
for i in {1..11}; do
    alters+="ALTER TABLE t ADD COLUMN c$i UInt8; "
done
$CLICKHOUSE_CLIENT -q "$alters"

# A constraint of about 950 KB, which is stored in the `metadata` znode. Only the last ALTER adds it, because ALTERs of
# a table with a large `metadata` are slow, while RESTORE repeats the current value for every version anyway. Twelve
# versions of it in one transaction exceed `max_request_size` of Keeper in tests (10 MB). Few versions with a large
# value keep the test fast: each ALTER and each transaction of RESTORE waits for the replication queue. The query is
# too long to be passed as an argument, and longer than the default `max_query_size`.
$CLICKHOUSE_CLIENT -q "SELECT concat('ALTER TABLE t ADD CONSTRAINT c CHECK length(''', repeat('a', 950000), ''') > 0') FORMAT TSVRaw" | $CLICKHOUSE_CLIENT --max_query_size 2000000
$CLICKHOUSE_CLIENT -q "SELECT metadata_version FROM system.tables WHERE database = currentDatabase() AND name = 't'"

$CLICKHOUSE_CLIENT -q "BACKUP TABLE t TO Disk('backups', '$BACKUP_NAME') FORMAT Null"
$CLICKHOUSE_CLIENT -q "DROP TABLE t SYNC"
$CLICKHOUSE_CLIENT -q "RESTORE TABLE t FROM Disk('backups', '$BACKUP_NAME') FORMAT Null"

$CLICKHOUSE_CLIENT -q "SELECT metadata_version FROM system.tables WHERE database = currentDatabase() AND name = 't'"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM t"

$CLICKHOUSE_CLIENT -q "DROP TABLE t SYNC"
