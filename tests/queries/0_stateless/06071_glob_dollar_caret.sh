#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$DIR"
echo 1 > "$DIR/a\$b_1.csv"
echo 1 > "$DIR/a^b_1.csv"

${CLICKHOUSE_LOCAL} --query "SELECT count() FROM file('$DIR/a\$b_*.csv', 'CSV', 'x UInt8')"
${CLICKHOUSE_LOCAL} --query "SELECT count() FROM file('$DIR/a^b_*.csv', 'CSV', 'x UInt8')"

rm -rf "$DIR"
