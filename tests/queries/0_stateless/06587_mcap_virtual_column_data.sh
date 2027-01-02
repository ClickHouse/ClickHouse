#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="$CUR_DIR/data_mcap/zstd.mcap"

echo "=== a file ==="
$CLICKHOUSE_LOCAL -q "
    SELECT _data FROM file('$FILE', MCAP) ORDER BY log_time LIMIT 1;
    SELECT topic, _data, _file FROM file('$FILE', MCAP) WHERE _data LIKE '%step 23%' AND _file = 'zstd.mcap';
    SELECT count(), sum(length(_data)) FROM file('$FILE', MCAP, 'sequence UInt32') WHERE notEmpty(_data);

    CREATE TABLE messages ENGINE = Memory AS SELECT * FROM file('$FILE', MCAP);
    SELECT groupArray(name) FROM system.columns WHERE table = 'messages';
    SELECT * FROM file('$FILE', MCAP, 'topic String, _data Nullable(String)') WHERE topic = '/log' LIMIT 1;

    -- The structure for the file comes from the table, without the virtual column.
    CREATE TABLE bytes (topic String, bytes Nullable(String)) ENGINE = Memory;
    INSERT INTO bytes SELECT *, _data FROM file('$FILE', MCAP) SETTINGS use_structure_from_insertion_table_in_table_functions = 1;
    SELECT count(), sum(length(bytes)) FROM bytes;

    CREATE TABLE recording ENGINE = File(MCAP, '$FILE');
    SELECT count(), sum(length(_data)) FROM recording WHERE topic = '/imu'"

echo "=== the other sources ==="
S3_FILE="s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}.mcap'"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3($S3_FILE, format = 'RawBLOB') SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB" < "$FILE"
mkdir -p "$CLICKHOUSE_USER_FILES_UNIQUE"
trap 'rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE:?}"' EXIT
cp "$FILE" "$CLICKHOUSE_USER_FILES_UNIQUE/recording.mcap"

URL="'${CLICKHOUSE_URL}&query=SELECT+*+FROM+file(%27${CLICKHOUSE_TEST_UNIQUE_NAME}/recording.mcap%27,+RawBLOB)+FORMAT+RawBLOB', MCAP"
CLUSTER="test_cluster_two_shards_localhost"
$CLICKHOUSE_CLIENT -q "CREATE TABLE recording ENGINE = S3($S3_FILE, format = 'MCAP')"
for source in \
    "recording" \
    "s3($S3_FILE, format = 'MCAP')" \
    "s3Cluster($CLUSTER, $S3_FILE, format = 'MCAP')" \
    "url($URL)" \
    "urlCluster($CLUSTER, $URL)" \
    "fileCluster($CLUSTER, '${CLICKHOUSE_TEST_UNIQUE_NAME}/recording.mcap', MCAP)"
do
    echo "${source%%(*}"
    $CLICKHOUSE_CLIENT -q "
        SELECT count(), sum(length(_data)) FROM $source;
        SELECT topic, _data FROM $source WHERE _data LIKE '%step 23%'"
done
$CLICKHOUSE_CLIENT -q "DROP TABLE recording"
