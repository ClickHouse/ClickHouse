#!/usr/bin/env bash
# Tags: long, no-fasttest, no-msan
# no-fasttest: needs the Protobuf format.
# no-msan: the analysis of a type this deep takes minutes under MSan.

# Without `format_schema` the Protobuf schema is generated from the header, recursing once per level of `Array`.
# Generating it for a column this deep must end in an exception.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

python3 -c "
query = 'SELECT 1 AS x'
for _ in range(40):
    query = 'SELECT ' + '[' * 500 + 'x' + ']' * 500 + ' AS x FROM (' + query + ')'
print(query + ' FORMAT Protobuf')" \
    | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&max_parser_depth=100000&max_ast_depth=100000" --data-binary @- \
    | grep -a -o -m1 'TOO_DEEP_RECURSION'

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT 1"
