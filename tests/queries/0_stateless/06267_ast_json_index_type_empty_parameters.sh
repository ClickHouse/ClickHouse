#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: a DDL entry is executed with the `dialect` of the session, so `clickhouse_json` fails to parse the SQL text, https://github.com/ClickHouse/ClickHouse/issues/123323
# An index type with an empty list of parameters is rejected, because its metadata `TYPE minmax()()` would not parse.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

JSON=$(${CLICKHOUSE_CLIENT} -q "SELECT parseQueryToJSON('CREATE TABLE t_06267 (x UInt8, INDEX i x TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY x') FORMAT TSVRaw")
JSON_BAD=${JSON/'"name":"minmax","no_empty_args":true'/'"name":"minmax","parameters":{"type":"ExpressionList","children":[]}'}

${CLICKHOUSE_CLIENT} --enable_json_ast_dialect 1 --dialect clickhouse_json -q "$JSON_BAD" 2>&1 | grep -o -m1 'INCORRECT_QUERY'
${CLICKHOUSE_CLIENT} -q "EXISTS TABLE t_06267"

# The same with the arguments of an index type: `TYPE bloom_filter()(0.01)`.
JSON_ARGS=$(${CLICKHOUSE_CLIENT} -q "SELECT parseQueryToJSON('CREATE TABLE t_06267 (x UInt8, INDEX i x TYPE bloom_filter(0.01) GRANULARITY 1) ENGINE = MergeTree ORDER BY x') FORMAT TSVRaw")
JSON_ARGS_BAD=${JSON_ARGS/'"name":"bloom_filter"'/'"name":"bloom_filter","parameters":{"type":"ExpressionList","children":[]}'}
${CLICKHOUSE_CLIENT} --enable_json_ast_dialect 1 --dialect clickhouse_json -q "$JSON_ARGS_BAD" 2>&1 | grep -o -m1 'INCORRECT_QUERY'
${CLICKHOUSE_CLIENT} -q "EXISTS TABLE t_06267"

${CLICKHOUSE_CLIENT} --enable_json_ast_dialect 1 --dialect clickhouse_json -q "$JSON"
${CLICKHOUSE_CLIENT} -q "SELECT name, type_full FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_06267'"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_06267"
