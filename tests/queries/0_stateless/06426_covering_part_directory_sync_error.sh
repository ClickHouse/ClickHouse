#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-object-storage
# Tag no-parallel: enables a server-wide ONCE failpoint that any concurrent directory sync could consume.
# Tag no-fasttest: tests that arm a server-wide failpoint must run alone, which keeps them out of the fast test.
# Tag no-object-storage: object storage has no directory sync guard, so the failpoint is never reached.

# `TRUNCATE`, `DROP PARTITION` and `DROP PART` force a sync of the empty covering parts. A failed
# directory sync must fail the statement and leave the data in place, rather than being only logged
# while the removal is acknowledged.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT local_directory_sync_fail" ||:' EXIT

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS t_sync_fail;
    CREATE TABLE t_sync_fail (p UInt8, a UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY a SETTINGS storage_policy = 'default';
    SYSTEM STOP MERGES t_sync_fail;
    INSERT INTO t_sync_fail SELECT 1, number FROM numbers(1000);
    INSERT INTO t_sync_fail SELECT 2, number FROM numbers(1000);
"

# $1 = label, remaining args = the statement, which must fail on the injected sync failure.
run_failing() {
    local label=$1
    shift
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT local_directory_sync_fail"
    if $CLICKHOUSE_CLIENT -q "$*" 2>&1 | grep -q "CANNOT_FSYNC"; then
        echo "$label: failed"
    else
        echo "$label: did not fail with CANNOT_FSYNC"
    fi
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT local_directory_sync_fail"
    echo "$label rows: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM t_sync_fail")"
}

part=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_sync_fail' AND active AND partition = '1'")

run_failing "truncate" "TRUNCATE TABLE t_sync_fail"
run_failing "drop_partition" "ALTER TABLE t_sync_fail DROP PARTITION 1"
run_failing "drop_part" "ALTER TABLE t_sync_fail DROP PART '$part'"

# No empty covering part was left behind to resurrect the failed removal after a restart.
$CLICKHOUSE_CLIENT -m -q "
    DETACH TABLE t_sync_fail;
    ATTACH TABLE t_sync_fail;
    SELECT 'after reattach', count(), countDistinct(_part) FROM t_sync_fail;
"

# Without the failure the same statements go through.
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_sync_fail DROP PART '$part'"
echo "drop_part rows: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM t_sync_fail")"
$CLICKHOUSE_CLIENT -q "TRUNCATE TABLE t_sync_fail"
echo "truncate rows: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM t_sync_fail")"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_sync_fail"
