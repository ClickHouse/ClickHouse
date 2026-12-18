#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: polyglot requires Rust build

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A foreign-dialect INSERT with inline data carries its complete payload in the query text, so an
# inherited stdin that is open but has neither data nor EOF (a pipe kept open by a parent process)
# must not make the client wait on it. The client probes stdin without blocking, as it does for the
# native inline-data paths (see 04064_queries_file_no_stdin_hang).

POLY="--enable_polyglot_dialect 1 --dialect polyglot --polyglot_dialect postgresql"

FIFO="${CLICKHOUSE_TMP}/05877_fifo_$$"
rm -f "$FIFO"
mkfifo "$FIFO"
# Keep the FIFO open for both reading and writing, so that reading from it never gets EOF.
exec 4<>"$FIFO"

$CLICKHOUSE_CLIENT -q "CREATE TABLE t (x Int32) ENGINE = MergeTree ORDER BY x"

timeout 60 $CLICKHOUSE_CLIENT $POLY -q "INSERT INTO t VALUES (1), (2), (3)" <&4 || echo "clickhouse-client failed or hung"
echo "--- clickhouse-client (expect: 6 3) ---"
$CLICKHOUSE_CLIENT -q "SELECT sum(x), count() FROM t"

$CLICKHOUSE_CLIENT -q "DROP TABLE t"

DB_PATH="${CLICKHOUSE_TMP}/05877_polyglot_local"
rm -rf "${DB_PATH:?}"
mkdir -p "$DB_PATH"

$CLICKHOUSE_LOCAL --path "$DB_PATH" -q "CREATE TABLE t (x Int32) ENGINE = MergeTree ORDER BY x" < /dev/null
timeout 60 $CLICKHOUSE_LOCAL --path "$DB_PATH" $POLY -q "INSERT INTO t VALUES (10), (20)" <&4 || echo "clickhouse-local failed or hung"
echo "--- clickhouse-local (expect: 30 2) ---"
$CLICKHOUSE_LOCAL --path "$DB_PATH" -q "SELECT sum(x), count() FROM t" < /dev/null

exec 4>&-
rm -f "$FIFO"
rm -rf "${DB_PATH:?}"
