#!/usr/bin/env bash

# A stored `AS url(...)` table loads although its format cannot be detected. When it is built on first use, a failed
# detection is retried by the next query. The endpoint is this server: the request fails while the table `src` does not exist.

# A stored table that loads with the format unresolved logs a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

url="${CLICKHOUSE_URL}&query=SELECT+x+FROM+src+FORMAT+CSV"

# Prints whether the message of a query that must fail contains the given text.
function expect_error()
{
    local query=$1 text=$2
    if output=$(${CLICKHOUSE_CLIENT} --query "$query" 2>&1); then
        echo "Expected an error: $query"
    fi
    echo "$output" | grep -o -m1 "$text" | head -1
}

create_src="CREATE TABLE src (x UInt64) ENGINE = Memory AS SELECT number + 1 FROM numbers(2)"

# A column list keeps the table function in the definition. The columns of `t_lazy` differ from its structure, so it is built on first use.
${CLICKHOUSE_CLIENT} --query "
    ${create_src};
    CREATE TABLE t_static (x UInt64) AS url('${url}', 'auto', 'x UInt64');
    CREATE TABLE t_lazy (x Nullable(UInt64)) AS url('${url}', 'auto', 'x UInt64');
    SELECT 't_static', * FROM t_static ORDER BY ALL;
    SELECT 't_lazy', * FROM t_lazy ORDER BY ALL;
"

echo "-- The endpoint is down when the tables are loaded"
${CLICKHOUSE_CLIENT} --query "DROP TABLE src"
for table in t_static t_lazy; do
    ${CLICKHOUSE_CLIENT} --query "DETACH TABLE ${table}"
    ${CLICKHOUSE_CLIENT} --query "ATTACH TABLE ${table}"
    ${CLICKHOUSE_CLIENT} --query "SELECT '${table}', count() FROM system.tables WHERE database = currentDatabase() AND name = '${table}'"
    expect_error "SELECT * FROM ${table}" "UNKNOWN_TABLE"
done

echo "-- The endpoint is up again"
${CLICKHOUSE_CLIENT} --query "${create_src}"
${CLICKHOUSE_CLIENT} --query "SELECT 't_lazy', * FROM t_lazy ORDER BY ALL"
expect_error "SELECT * FROM t_static" "run DETACH TABLE"
${CLICKHOUSE_CLIENT} --query "DETACH TABLE t_static"
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE t_static"
${CLICKHOUSE_CLIENT} --query "SELECT 't_static', * FROM t_static ORDER BY ALL"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_static, t_lazy, src"
