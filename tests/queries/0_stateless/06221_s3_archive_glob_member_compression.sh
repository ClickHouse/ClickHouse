#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on S3

# https://github.com/ClickHouse/ClickHouse/issues/142507
# A glob after `::` must decompress each archive member by its own name, not by the glob.

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

S3_PATH="test/${CLICKHOUSE_DATABASE}_06221"

TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT

printf '1,a\n2,b\n' > "${TMP_DIR}/a.csv"
printf '3,c\n4,d\n' | gzip > "${TMP_DIR}/b.csv.gz"
tar cf "${TMP_DIR}/arch.tar" -C "${TMP_DIR}" a.csv b.csv.gz
curl -s -X PUT "http://localhost:11111/${S3_PATH}/arch.tar" --upload-file "${TMP_DIR}/arch.tar"

URL="http://localhost:11111/${S3_PATH}/arch.tar"

$CLICKHOUSE_CLIENT -q "SELECT _file, * FROM s3(s3_conn, url='${URL} :: *.csv*', format=CSV, structure='x UInt32, y String') ORDER BY x"
$CLICKHOUSE_CLIENT -q "SELECT _file, * FROM s3(s3_conn, url='${URL} :: *.csv*') ORDER BY ALL SETTINGS schema_inference_use_cache_for_s3 = 0"
$CLICKHOUSE_CLIENT -q "SELECT line FROM s3(s3_conn, url='${URL} :: b*', format=LineAsString) ORDER BY line"
