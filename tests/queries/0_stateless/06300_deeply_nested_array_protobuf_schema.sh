#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: needs the Protobuf format.
# no-msan: the analysis of a type this deep is too slow under MSan.

# Without `format_schema` the Protobuf schema is generated from the header, recursing once per level of `Array`
# and once per dot-separated part of a column name. Generating it for such deep columns must end in an exception.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

python3 -c "
query = 'SELECT 1 AS x'
for _ in range(20):
    query = 'SELECT ' + '[' * 200 + 'x' + ']' * 200 + ' AS x FROM (' + query + ')'
print('SELECT x AS \`' + 'a.' * 6999 + 'a\` FROM (' + query + ') FORMAT Protobuf')" \
    | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary @- \
    | grep -a -o -m1 'TOO_DEEP_RECURSION'

python3 -c "print('SELECT 1 AS \`' + 'a.' * 29999 + 'a\` FORMAT Protobuf')" \
    | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary @- \
    | grep -a -o -m1 'TOO_DEEP_RECURSION'

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT 1"
