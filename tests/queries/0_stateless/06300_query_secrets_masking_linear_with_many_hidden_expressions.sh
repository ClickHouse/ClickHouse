#!/usr/bin/env bash
# Tags: no-fasttest, no-sanitizers
# Tag justification:
#   no-fasttest: `encrypt` needs OpenSSL, which a build without libraries does not have.
#   no-sanitizers: parsing and formatting a statement of a megabyte is slow under sanitizers.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A statement with many `encrypt` calls whose hidden arguments are a literal and a column takes time linear in its
# length to mask, also in its messages when every call hides a different value: it fails on the AST size limit in
# seconds rather than minutes.

statement_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.sql"

${CLICKHOUSE_LOCAL} -q "SELECT 'SELECT [' || arrayStringConcat(arrayMap(x -> 'encrypt(''a'', ''b'', c)', range(50000)), ', ') || ']' FORMAT TSVRaw" > "$statement_file"
${CLICKHOUSE_CLIENT} --max_query_size 10000000 --max_ast_elements 1000 < "$statement_file" 2>&1 | grep -o -m1 'TOO_BIG_AST'

${CLICKHOUSE_LOCAL} -q "SELECT 'SELECT [' || arrayStringConcat(arrayMap(x -> 'encrypt(''a'', ''hidden_value_' || toString(x) || ''', c)', range(30000)), ', ') || ']' FORMAT TSVRaw" > "$statement_file"
${CLICKHOUSE_CLIENT} --max_query_size 10000000 --max_ast_elements 1000 < "$statement_file" 2>&1 | grep -o -m1 'TOO_BIG_AST'

# Many hidden values with the same beginning, which the message repeats.
${CLICKHOUSE_LOCAL} -q "SELECT 'SELECT throwIf(1, repeat(''hidden_ '', 100000)), [' || arrayStringConcat(arrayMap(x -> 'encrypt(''aes-128-ecb'', ''x'', ''hidden_' || leftPad(toString(x), 9, '0') || ''')', range(4000)), ', ') || ']' FORMAT TSVRaw" > "$statement_file"
${CLICKHOUSE_CLIENT} --max_query_size 10000000 < "$statement_file" 2>&1 | grep -o -m1 'FUNCTION_THROW_IF_VALUE_IS_NON_ZERO'

rm -f "$statement_file"
