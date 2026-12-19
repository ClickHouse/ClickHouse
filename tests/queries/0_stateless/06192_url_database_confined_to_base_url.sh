#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table of a `URL` database with a base URL must stay under that base URL.

SERVER_URL="http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}"
web_db="${CLICKHOUSE_DATABASE}_web"
sub_db="${CLICKHOUSE_DATABASE}_web_sub"
file_db="${CLICKHOUSE_DATABASE}_file"
s3_db="${CLICKHOUSE_DATABASE}_s3"
hdfs_db="${CLICKHOUSE_DATABASE}_hdfs"

base="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$base/db/sub" "$base/other"
echo 'inner' > "$base/db/inner.csv"
echo 'nested' > "$base/db/sub/nested.csv"
echo 'secret' > "$base/other/secret.csv"

${CLICKHOUSE_CLIENT} -q "
    CREATE DATABASE $web_db ENGINE = URL('${SERVER_URL}/');
    CREATE DATABASE $sub_db ENGINE = URL('${SERVER_URL}/sub/');
    CREATE DATABASE $file_db ENGINE = URL('file://${CLICKHOUSE_TEST_UNIQUE_NAME}/db/');
    CREATE DATABASE $s3_db ENGINE = URL('s3://bucket/base/');
    CREATE DATABASE $hdfs_db ENGINE = URL('hdfs://namenode:9000/base/');
"

function query()
{
    local out
    out=$(${CLICKHOUSE_CLIENT} -q "$1" 2>&1)
    if [[ "$out" == *"Code: "* ]]; then grep -o -m1 '([A-Z_][A-Z_]*)' <<< "$out" | tail -1; else echo "$out"; fi
}

echo '-- inside'
query "SELECT * FROM $web_db.\`ping\`"
query "SELECT * FROM $web_db.\`${SERVER_URL}/ping\`"
query "SELECT * FROM $web_db.\`?query=SELECT+1+FORMAT+TSV\` SETTINGS use_hive_partitioning = 0"
query "SELECT * FROM $file_db.\`inner.csv\`"
query "SELECT * FROM $file_db.\`sub/nested.csv\`"
query "EXISTS TABLE $file_db.\`inner.csv\`"
query "EXISTS TABLE $sub_db.\`100%.tsv\`"

echo '-- object keys under an s3:// base, checked without a request'
query "EXISTS TABLE $s3_db.\`part|0001.csv\`"
query "EXISTS TABLE $s3_db.\`part-{2..1}.csv\`"
query "EXISTS TABLE $s3_db.\`part-{a,b}.csv\`"
query "EXISTS TABLE $s3_db.\`../other/x.csv\`"
query "EXISTS TABLE $s3_db.\`s3://bucket/other/x.csv\`"

echo '-- HDFS paths under an hdfs:// base, where HDFS resolves .., checked without a request'
query "EXISTS TABLE $hdfs_db.\`data.csv\`"
query "EXISTS TABLE $hdfs_db.\`hdfs://namenode:9000/base/data.csv\`"
query "EXISTS TABLE $hdfs_db.\`hdfs://namenode:9000/base/../private/data.csv\`"

echo '-- another authority or scheme'
query "SELECT * FROM $web_db.\`http://localhost:${CLICKHOUSE_PORT_HTTP}/ping\`"
query "SELECT * FROM $web_db.\`//localhost:${CLICKHOUSE_PORT_HTTP}/ping\`"
query "SELECT * FROM $web_db.\`file://${CLICKHOUSE_TEST_UNIQUE_NAME}/other/secret.csv\`"
query "SELECT * FROM $sub_db.\`x|${SERVER_URL}/ping\`"

echo '-- outside of the base path'
query "SELECT * FROM $sub_db.\`../ping\`"
query "SELECT * FROM $sub_db.\`/ping\`"
query "SELECT * FROM $sub_db.\`%2e%2e/ping\`"
query "SELECT * FROM $sub_db.\`${SERVER_URL}/ping\`"
query "SELECT * FROM $file_db.\`../other/secret.csv\`"
query "SELECT * FROM $file_db.\`{..,sub}/other/secret.csv\`"
query "SELECT * FROM $file_db.\`//${base}/other/secret.csv\`"
query "EXISTS TABLE $file_db.\`../other/secret.csv\`"
query "EXISTS TABLE $file_db.\`../other/missing.csv\`"

${CLICKHOUSE_CLIENT} -q "DROP DATABASE $web_db; DROP DATABASE $sub_db; DROP DATABASE $file_db; DROP DATABASE $s3_db; DROP DATABASE $hdfs_db"
rm -rf "$base"
