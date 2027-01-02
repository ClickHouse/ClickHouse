#!/usr/bin/env bash
# Tags: no-fasttest, atomic-database, use-rocksdb
# Tag no-fasttest: needs S3 and the engines of external libraries
# Tag atomic-database: ATTACH with a UUID, and a refreshable view without APPEND over a table that is not replicated

# A new table cannot have a clause that its engine ignores. Tables that already have one keep working.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function errors()
{
    $CLICKHOUSE_CLIENT --ignore-error --send_logs_level=fatal -m -q "$1" 2>&1 | grep -oE "Engine \w+ ignores the [A-Z ]+ clause|Code: [0-9]+" | grep -v "Code: 36"
}

s3="S3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}_{_partition_id}.parquet', format = Parquet)"
azure="AzureBlobStorage('DefaultEndpointsProtocol=http;AccountName=a;AccountKey=a2V5;BlobEndpoint=http://localhost:1/a;', 'cont', 'f.parquet', 'Parquet')"
sftp="SFTP('sftp://user@localhost:1/f.parquet', 'Parquet', password = 'p', host_key = 'SHA256:mVPwvezndPv/ARoIadVY98vAC0g+P/5633yTC4d/wXE')"

echo "-- Refused"
queries=""
for engine in "$s3" "${s3/S3/GCS}" "${s3/S3/COSN}" "${s3/S3/OSS}" "$azure" "HDFS('hdfs://localhost:1/f.parquet', 'Parquet')" "$sftp"; do
    for clause in "ORDER BY id" "PRIMARY KEY id" "SAMPLE BY id"; do
        queries+="CREATE TABLE t (id UInt64, v String) ENGINE = $engine $clause;"
    done
done
for engine in "Redis('localhost:1')" "EmbeddedRocksDB" "KeeperMap('/${CLICKHOUSE_DATABASE}/t')"; do
    for clause in "ORDER BY id" "PARTITION BY id" "SAMPLE BY id"; do
        queries+="CREATE TABLE t (id UInt64, v String) ENGINE = $engine PRIMARY KEY id $clause;"
    done
done
errors "$queries"

echo "-- Refused: an empty key, a key from the list of columns, the inner table of a new view"
errors "
    CREATE TABLE t (id UInt64, v String) ENGINE = $s3 PARTITION BY id ORDER BY tuple();
    CREATE TABLE t (id UInt64 PRIMARY KEY, v String) ENGINE = $s3;
    CREATE TABLE src (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
    CREATE MATERIALIZED VIEW mv ENGINE = EmbeddedRocksDB PRIMARY KEY id ORDER BY id AS SELECT * FROM src;
    CREATE MATERIALIZED VIEW mv REFRESH EVERY 100 YEAR ENGINE = EmbeddedRocksDB PRIMARY KEY id ORDER BY id EMPTY AS SELECT * FROM src;
"

s3_old="S3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}_old.parquet', format = Parquet)"
uuid_s3=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
uuid_redis=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

# A full ATTACH logs a warning.
$CLICKHOUSE_CLIENT --send_logs_level=error -m -q "
    SELECT '-- Accepted';
    CREATE TABLE t_partition_by (id UInt64, v String) ENGINE = $s3 PARTITION BY id;
    INSERT INTO t_partition_by SETTINGS s3_truncate_on_insert = 1 VALUES (1, 'a');
    CREATE TABLE t_primary_key (id UInt64 PRIMARY KEY, v String) ENGINE = EmbeddedRocksDB;
    SELECT name, extract(engine_full, 'PARTITION BY.*|PRIMARY KEY.*') FROM system.tables WHERE database = currentDatabase() AND name LIKE 't\_%' ORDER BY name;
    DROP TABLE t_partition_by, t_primary_key;

    SELECT '-- Old tables';
    ATTACH TABLE old_s3 UUID '$uuid_s3' (id UInt64, v String) ENGINE = $s3_old PRIMARY KEY id ORDER BY (id, v) SAMPLE BY id;
    ATTACH TABLE old_redis UUID '$uuid_redis' (id UInt64, v String) ENGINE = Redis('localhost:1') PRIMARY KEY id PARTITION BY v ORDER BY id SAMPLE BY id;
    DETACH TABLE old_s3;
    DETACH TABLE old_redis;
    ATTACH TABLE old_s3;
    ATTACH TABLE old_redis;
    BACKUP TABLE old_s3 TO Memory('old') FORMAT Null;
    RESTORE TABLE old_s3 AS old_s3_restored FROM Memory('old') FORMAT Null;

    -- A refresh creates the target again.
    CREATE MATERIALIZED VIEW rmv REFRESH EVERY 100 YEAR TO old_s3 EMPTY AS SELECT 1::UInt64 AS id, 'a' AS v SETTINGS s3_truncate_on_insert = 1;
    SYSTEM REFRESH VIEW rmv;
    SYSTEM WAIT VIEW rmv;
    SELECT * FROM old_s3;
    SELECT name, extract(engine_full, 'PARTITION BY.*|PRIMARY KEY.*') FROM system.tables WHERE database = currentDatabase() AND name LIKE 'old%' ORDER BY name;

    SELECT '-- A copy of an old table does not get the ignored clauses';
    CREATE TABLE copy_s3 AS old_s3;
    CREATE TABLE copy_s3_partition_by AS old_s3 PARTITION BY id;
    CREATE TABLE copy_redis AS old_redis;
    SELECT name, extract(engine_full, 'PARTITION BY.*|PRIMARY KEY.*') FROM system.tables WHERE database = currentDatabase() AND name LIKE 'copy%' ORDER BY name;
"
errors "CREATE TABLE copy_s3_order_by AS old_s3 ORDER BY id;"
$CLICKHOUSE_CLIENT -q "DROP TABLE rmv, src, old_s3, old_s3_restored, old_redis, copy_s3, copy_s3_partition_by, copy_redis"

echo "-- System log"
data_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$data_dir"
mkdir -p "$data_dir"
# The table is created at startup, so a refused one stops the program at once.
cat > "$data_dir/config.xml" <<XML
<clickhouse>
    <prepare_system_log_tables_on_startup>true</prepare_system_log_tables_on_startup>
    <text_log>
        <database>system</database>
        <table>text_log</table>
        <engine>ENGINE = S3('http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}_log.parquet', 'test', 'testtest', 'Parquet') ORDER BY event_time</engine>
        <flush_interval_milliseconds>600000</flush_interval_milliseconds>
    </text_log>
</clickhouse>
XML
for _ in 1 2; do
    $CLICKHOUSE_LOCAL --path "$data_dir/data" --config-file "$data_dir/config.xml" -q "
        SELECT name, engine, extract(engine_full, 'ORDER BY.*') FROM system.tables WHERE database = 'system' AND name LIKE 'text\_log%'"
done
rm -rf "$data_dir"
