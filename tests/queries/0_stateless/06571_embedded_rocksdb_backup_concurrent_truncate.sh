#!/usr/bin/env bash
# Tags: no-fasttest, use-rocksdb, no-random-detach
# Tag no-fasttest: the EmbeddedRocksDB engine is not enabled in the fasttest build.
# Tag no-random-detach: the queries polling `system.processes` detach the tables while the concurrent `BACKUP` collects them

# A backup must contain an EmbeddedRocksDB table as it was when the backup collected it, even if the table is
# truncated or changed before its data is read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BACKUP="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$$')"
QUERY_ID="${CLICKHOUSE_TEST_UNIQUE_NAME}_$$"

# The throttled files of this table keep all threads of the backup busy, so the tables below wait for their turn.
# The files are identical because the backup then reads each of them, but writes only one.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE slow ($(seq -f 'c%g String' -s ', ' 1 32)) ENGINE = Log;
    INSERT INTO slow SELECT $(seq -f 's AS c%g' -s ', ' 1 32) FROM (SELECT randomString(250000) AS s);

    CREATE TABLE kv_truncate (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
    CREATE TABLE kv_delete (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k SETTINGS optimize_for_bulk_insert = 0;
    CREATE TABLE kv_ttl (k UInt64, v String) ENGINE = EmbeddedRocksDB(1000000) PRIMARY KEY k;
    INSERT INTO kv_truncate SELECT number, 'v' FROM numbers(100);
    INSERT INTO kv_delete SELECT number, 'v' FROM numbers(100);
    INSERT INTO kv_ttl SELECT number, 'v' FROM numbers(100);
"

# The throttler does not apply to reading with mmap.
$CLICKHOUSE_CLIENT --query_id "$QUERY_ID" -q "
    BACKUP TABLE slow, TABLE kv_truncate, TABLE kv_delete, TABLE kv_ttl TO $BACKUP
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
    TRUNCATE TABLE kv_truncate;
    TRUNCATE TABLE kv_ttl;
    ALTER TABLE kv_delete DELETE WHERE 1;
"
wait

for table in kv_truncate kv_delete kv_ttl
do
    $CLICKHOUSE_CLIENT -q "RESTORE TABLE $table AS ${table}_restored FROM $BACKUP" | cut -f2
    $CLICKHOUSE_CLIENT -q "
        SELECT '$table', count(), sum(k) FROM $table;
        SELECT '${table}_restored', count(), sum(k) FROM ${table}_restored;
        DROP TABLE $table;
        DROP TABLE ${table}_restored;
    "
done

$CLICKHOUSE_CLIENT -q "DROP TABLE slow"
