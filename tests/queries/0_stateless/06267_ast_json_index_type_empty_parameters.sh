#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An index type with an empty list of parameters is rejected, because its metadata `TYPE minmax()()` would not parse.

create_query()
{
    echo "{\"type\":\"CreateQuery\",\"database\":\"${CLICKHOUSE_DATABASE}\",\"table\":\"$1\",\"columns_list\":{\"type\":\"Columns definition\",\"columns\":{\"type\":\"ExpressionList\",\"children\":[{\"type\":\"ColumnDeclaration\",\"name\":\"x\",\"data_type\":{\"type\":\"DataType\",\"name\":\"UInt8\"}}]},\"indices\":{\"type\":\"ExpressionList\",\"children\":[{\"type\":\"IndexDeclaration\",\"name\":\"i\",\"granularity\":1,\"expression\":{\"type\":\"Identifier\",\"name\":\"x\"},\"index_type\":{\"type\":\"Function\",\"name\":\"minmax\"$2}}]}},\"storage\":{\"type\":\"Storage\",\"engine\":{\"type\":\"Function\",\"name\":\"MergeTree\",\"no_empty_args\":true,\"kind\":\"TABLE_ENGINE\"},\"order_by\":{\"type\":\"Identifier\",\"name\":\"x\"}}}"
}

$CLICKHOUSE_CLIENT --enable_json_ast_dialect 1 --dialect clickhouse_json -q "$(create_query t_empty_parameters ',"parameters":{"type":"ExpressionList","children":[]}')" 2>&1 | grep -o -m1 'INCORRECT_QUERY'
$CLICKHOUSE_CLIENT -q "EXISTS TABLE t_empty_parameters"

$CLICKHOUSE_CLIENT --enable_json_ast_dialect 1 --dialect clickhouse_json -q "$(create_query t_no_parameters '')"
$CLICKHOUSE_CLIENT -q "SELECT name, type_full FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_no_parameters'"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_no_parameters"
