#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

data="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.data"
rm -rf "${data:?}"

$CLICKHOUSE_LOCAL --path "$data" -m -q "
CREATE TABLE t (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS non_replicated_deduplication_window = 10;
INSERT INTO t VALUES (1);"

logs_dirs=("$data"/store/*/*/deduplication_logs)
touch "${logs_dirs[0]}/README"
$CLICKHOUSE_LOCAL --path "$data" -q "SELECT count() FROM t" 2>&1 | grep -o -m1 'INCORRECT_FILE_NAME'

rm "${logs_dirs[0]}/README"
$CLICKHOUSE_LOCAL --path "$data" -q "SELECT count() FROM t"

rm -rf "${data:?}"
