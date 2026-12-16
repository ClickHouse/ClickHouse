#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A query parameter in a subscript after an empty subscript is substituted after parsing, so it is calculated outside
# of the generated lambda function: the identifier `x` is the column, not the parameter of the generated lambda function.
${CLICKHOUSE_CLIENT} --param_idx=x -q "SELECT m[][{idx:Identifier}] FROM (SELECT [[1, 2], [2, 1]] AS m, 2 AS x)"
${CLICKHOUSE_CLIENT} -q "SELECT m[][x] FROM (SELECT [[1, 2], [2, 1]] AS m, 2 AS x)"
${CLICKHOUSE_CLIENT} --param_idx=2 -q "SELECT m[][{idx:UInt64}] FROM (SELECT [[1, 2], [2, 1]] AS m)"
