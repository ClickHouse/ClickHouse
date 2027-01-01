#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the AI agent of the client is not compiled in the fast test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "CREATE TABLE t (step String) ENGINE = MergeTree ORDER BY step"

python3 "$CUR_DIR"/06523_client_ai_yolo.python

echo "rows:"
$CLICKHOUSE_CLIENT -q "SELECT step FROM t ORDER BY step"
$CLICKHOUSE_CLIENT -q "DROP TABLE t"
