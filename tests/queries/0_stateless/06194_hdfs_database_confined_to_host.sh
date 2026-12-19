#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the HDFS library

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A full URL in an `HDFS` database with a host must be on that host. `EXISTS TABLE` only checks the URL, so no HDFS
# service is needed.

hdfs_db="${CLICKHOUSE_DATABASE}_hdfs"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE $hdfs_db ENGINE = HDFS('hdfs://localhost:12222')"

${CLICKHOUSE_CLIENT} -q "EXISTS TABLE $hdfs_db.\`data.csv\`"
${CLICKHOUSE_CLIENT} -q "EXISTS TABLE $hdfs_db.\`hdfs://localhost:12222/data.csv\`"
${CLICKHOUSE_CLIENT} -q "EXISTS TABLE $hdfs_db.\`hdfs://127.0.0.1:12222/data.csv\`"
${CLICKHOUSE_CLIENT} -q "EXISTS TABLE $hdfs_db.\`hdfs://localhost:12223/data.csv\`"
${CLICKHOUSE_CLIENT} -q "EXISTS TABLE $hdfs_db.\`hdfs://localhost:12222@127.0.0.1/data.csv\`"

${CLICKHOUSE_CLIENT} -q "DROP DATABASE $hdfs_db"
