#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: tar archives need libarchive, which is not in the fast test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

base="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_base.tar')"
inc1="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_inc1.tar')"
inc2="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_inc2.tar')"

# A `Log` table appends to its files, so an incremental backup stores only the tail of a file that is already in the base backup.
$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS t;
    CREATE TABLE t (s String) ENGINE = Log;
    INSERT INTO t SELECT toString(number) FROM numbers(100);
"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE t TO $base" | cut -f2
$CLICKHOUSE_CLIENT -q "INSERT INTO t SELECT toString(number) FROM numbers(100, 100)"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE t TO $inc1 SETTINGS base_backup = $base" | cut -f2
$CLICKHOUSE_CLIENT -q "RESTORE TABLE t AS t1 FROM $inc1" | cut -f2
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(toUInt64(s)) FROM t1"

# The second increment is based on the first one, so a restored file is the base, then the tail of the first increment, then the tail of the second one.
$CLICKHOUSE_CLIENT -q "INSERT INTO t SELECT toString(number) FROM numbers(200, 100)"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE t TO $inc2 SETTINGS base_backup = $inc1" | cut -f2
$CLICKHOUSE_CLIENT -q "RESTORE TABLE t AS t2 FROM $inc2" | cut -f2
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(toUInt64(s)) FROM t2"

$CLICKHOUSE_CLIENT -q "DROP TABLE t; DROP TABLE t1; DROP TABLE t2"
