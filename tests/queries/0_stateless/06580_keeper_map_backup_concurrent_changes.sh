#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# Tag no-ordinary-database: KeeperMap needs a table UUID.
# Tag no-fasttest: KeeperMap needs Keeper.

# A backup must contain a KeeperMap table as it was when the backup collected it, even if the table is truncated or
# changed while the backup copies the other tables.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BACKUP="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$$')"
QUERY_ID="${CLICKHOUSE_TEST_UNIQUE_NAME}_$$"

# The throttled files of this table keep all threads of the backup busy for several seconds.
# The files are identical because the backup then reads each of them, but writes only one.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE slow ($(seq -f 'c%g String' -s ', ' 1 32)) ENGINE = Log;
    INSERT INTO slow SELECT $(seq -f 's AS c%g' -s ', ' 1 32) FROM (SELECT randomString(250000) AS s);

    CREATE TABLE km_truncate (k UInt64, v String) ENGINE = KeeperMap('/' || currentDatabase() || '/km_truncate') PRIMARY KEY k;
    CREATE TABLE km_alter (k UInt64, v String) ENGINE = KeeperMap('/' || currentDatabase() || '/km_alter') PRIMARY KEY k;
    INSERT INTO km_truncate SELECT number, 'old' FROM numbers(100);
    INSERT INTO km_alter SELECT number, 'old' FROM numbers(100);
"

# The throttler does not apply to reading with mmap.
$CLICKHOUSE_CLIENT --query_id "$QUERY_ID" -q "
    BACKUP TABLE slow, TABLE km_truncate, TABLE km_alter TO $BACKUP
    SETTINGS max_backup_bandwidth = 1000000, local_filesystem_read_method = 'pread'
" | cut -f2 &

# The event is added when the backup has collected all tables.
while kill -0 $! 2>/dev/null && [[ $($CLICKHOUSE_CURL "$CLICKHOUSE_URL" -d "
    SELECT count() FROM system.processes
    WHERE query_id = '$QUERY_ID' AND ProfileEvents['BackupEntriesCollectorMicroseconds'] > 0") != 1 ]]
do
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    TRUNCATE TABLE km_truncate;
    ALTER TABLE km_alter DELETE WHERE k < 50;
    ALTER TABLE km_alter UPDATE v = 'new' WHERE 1;
"
wait

$CLICKHOUSE_CLIENT -q "
    SELECT 'km_truncate changed', count(), sum(k), countIf(v = 'old') FROM km_truncate;
    SELECT 'km_alter changed', count(), sum(k), countIf(v = 'old') FROM km_alter;
    TRUNCATE TABLE km_alter;
"

$CLICKHOUSE_CLIENT -q "RESTORE TABLE km_truncate, TABLE km_alter FROM $BACKUP" | cut -f2

$CLICKHOUSE_CLIENT -q "
    SELECT 'km_truncate restored', count(), sum(k), countIf(v = 'old') FROM km_truncate;
    SELECT 'km_alter restored', count(), sum(k), countIf(v = 'old') FROM km_alter;
    DROP TABLE km_truncate SYNC;
    DROP TABLE km_alter SYNC;
    DROP TABLE slow;
"
