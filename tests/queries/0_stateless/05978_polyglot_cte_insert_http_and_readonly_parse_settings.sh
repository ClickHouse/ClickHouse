#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: polyglot requires Rust build

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# In the native dialect, a `WITH ... INSERT ... SELECT` sent over HTTP keeps continuing the URL query
# with the request body, even when `input_format_max_block_wait_ms` enables streaming inserts.
$CLICKHOUSE_CLIENT -q "CREATE TABLE t (x Int32) ENGINE = Memory"
${CLICKHOUSE_CURL} -sS --data-binary '+ 1' \
    "${CLICKHOUSE_URL}&input_format_max_block_wait_ms=1000&query=WITH%20c%20AS%20(SELECT%201)%20INSERT%20INTO%20t%20SELECT%2010"
echo "--- native CTE-wrapped INSERT SELECT split between URL and body (expect: 11) ---"
$CLICKHOUSE_CLIENT -q "SELECT x FROM t"
$CLICKHOUSE_CLIENT -q "DROP TABLE t"

# A parser setting that neither the command line nor the query changes is not sent along with a
# verbatim polyglot query, so a read-only value in the user's profile does not reject it.
USER="user_05978_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${USER}"
$CLICKHOUSE_CLIENT -q "CREATE USER ${USER} IDENTIFIED WITH no_password SETTINGS apply_settings_from_server = 0, max_query_size = 256 CONST"
echo "--- polyglot query of a user with a read-only max_query_size (expect: 256) ---"
$CLICKHOUSE_CLIENT --user "${USER}" --enable_polyglot_dialect 1 --dialect polyglot --polyglot_dialect postgresql \
    -q "SELECT getSetting('max_query_size')"
$CLICKHOUSE_CLIENT -q "DROP USER ${USER}"
