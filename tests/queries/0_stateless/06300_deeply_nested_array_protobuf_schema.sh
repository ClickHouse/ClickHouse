#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: needs the Protobuf format.
# no-msan: the analysis of a type this deep is too slow under MSan.

# Without `format_schema` the Protobuf schema is generated from the header, recursing once per level of `Array`
# and once per dot-separated part of a column name. Generating it for such deep columns must end in an exception.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Whether 6000 levels of `Array` reach the stack limit depends on the frame sizes of the build: if they don't, the
# generated schema is rejected by the nesting limit of the Protobuf parser instead. Both end in an exception.
python3 -c "
query = 'SELECT 1 AS x'
for _ in range(30):
    query = 'SELECT ' + '[' * 200 + 'x' + ']' * 200 + ' AS x FROM (' + query + ')'
print(query + ' FORMAT Protobuf')" \
    | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary @- \
    | grep -a -q -E 'TOO_DEEP_RECURSION|CANNOT_PARSE_PROTOBUF_SCHEMA' && echo 'OK' || echo 'FAIL'

python3 -c "print('SELECT 1 AS \`' + 'a.' * 29999 + 'a\` FORMAT Protobuf')" \
    | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary @- \
    | grep -a -o -m1 'TOO_DEEP_RECURSION'

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT 1"
