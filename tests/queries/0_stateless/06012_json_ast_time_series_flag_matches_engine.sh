#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# A JSON AST of `CREATE` must mark a `TimeSeries` table as one, as the SQL parser does: the checks of such a table rely on it.

json=$(${CLICKHOUSE_CLIENT} -q "SELECT parseQueryToJSON('CREATE TABLE ts ENGINE = TimeSeries')")
echo "$json" | grep -o '"is_time_series_table":true'
${CLICKHOUSE_CLIENT} --enable_json_ast_dialect=1 --dialect=clickhouse_json -q "${json/\"is_time_series_table\":true/\"is_time_series_table\":false}" 2>&1 \
    | grep -o -m1 "'is_time_series_table' that does not match its engine"
