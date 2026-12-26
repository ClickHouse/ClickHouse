#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# A JSON AST of `CREATE` must mark a `TimeSeries` table as one, as the SQL parser does: the checks of such a table rely on it.

json=$(${CLICKHOUSE_CLIENT} -q "SELECT parseQueryToJSON('CREATE TABLE ts ENGINE = TimeSeries')")
echo "$json" | grep -o '"is_time_series_table":true'
${CLICKHOUSE_CLIENT} --enable_json_ast_dialect=1 --dialect=clickhouse_json -q "${json/\"is_time_series_table\":true/\"is_time_series_table\":false}" 2>&1 \
    | grep -o -m1 "'is_time_series_table' that does not match its engine"

# A full-definition `ATTACH` refuses a `TimeSeries` table with inner tables also when the engine comes from `AS`.
${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table=1 -q "CREATE TABLE ${CLICKHOUSE_DATABASE}.src ENGINE = TimeSeries"
json=$(${CLICKHOUSE_CLIENT} -q "SELECT parseQueryToJSON('CREATE TABLE ${CLICKHOUSE_DATABASE}.dst AS ${CLICKHOUSE_DATABASE}.src')")
json=${json/\"attach\":false/\"attach\":true}
json=${json/\"has_uuid\":false,\"has_uuid_clause\":false/\"has_uuid\":true,\"has_uuid_clause\":true,\"uuid\":\"$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")\"}
columns='"columns_list":{"type":"Columns definition","columns":{"type":"ExpressionList","children":[{"type":"ColumnDeclaration","name":"metric_name","ephemeral_default":false,"primary_key_specifier":false,"data_type":{"type":"DataType","name":"String"}}]}}'
json=${json/\"has_attach_from_path\":false,/\"has_attach_from_path\":false,$columns,}
${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table=1 --enable_json_ast_dialect=1 --dialect=clickhouse_json -q "$json" 2>&1 \
    | grep -o -m1 "ATTACH with a full definition is not supported for a TimeSeries table with inner tables"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'dst'"
