#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: a DDL entry is executed with the `dialect` of the session, so `clickhouse_json` fails to parse the SQL text, https://github.com/ClickHouse/ClickHouse/issues/123323
# An index type with an empty list of parameters is rejected, because its metadata `TYPE minmax()()` would not parse.
# The same for an index of `CREATE TABLE` or `ALTER TABLE ... ADD INDEX` marked as the index of a standalone `CREATE INDEX`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The JSON queries are sent over HTTP: with `--allow_merge_tree_settings` (randomized `MergeTree` settings),
# `clickhouse-client` formats a `CREATE` query as SQL, which the server then fails to parse with or without the fix.
URL="${CLICKHOUSE_URL}&enable_json_ast_dialect=1&dialect=clickhouse_json"

JSON=$(${CLICKHOUSE_CLIENT} -q "SELECT parseQueryToJSON('CREATE TABLE t_06267 (x UInt8, INDEX i x TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY x') FORMAT TSVRaw")
JSON_BAD=${JSON/'"name":"minmax","no_empty_args":true'/'"name":"minmax","parameters":{"type":"ExpressionList","children":[]}'}

${CLICKHOUSE_CURL} -sS "$URL" --data-binary "$JSON_BAD" 2>&1 | grep -o -m1 'INCORRECT_QUERY'
${CLICKHOUSE_CLIENT} -q "EXISTS TABLE t_06267"

# The same with the arguments of an index type: `TYPE bloom_filter()(0.01)`.
JSON_ARGS=$(${CLICKHOUSE_CLIENT} -q "SELECT parseQueryToJSON('CREATE TABLE t_06267 (x UInt8, INDEX i x TYPE bloom_filter(0.01) GRANULARITY 1) ENGINE = MergeTree ORDER BY x') FORMAT TSVRaw")
JSON_ARGS_BAD=${JSON_ARGS/'"name":"bloom_filter"'/'"name":"bloom_filter","parameters":{"type":"ExpressionList","children":[]}'}
${CLICKHOUSE_CURL} -sS "$URL" --data-binary "$JSON_ARGS_BAD" 2>&1 | grep -o -m1 'INCORRECT_QUERY'
${CLICKHOUSE_CLIENT} -q "EXISTS TABLE t_06267"

# An index of `CREATE TABLE` marked as the index of a standalone `CREATE INDEX` would be stored without its name: `INDEX x TYPE minmax`.
JSON_CREATE_INDEX=${JSON/'"type":"IndexDeclaration"'/'"type":"IndexDeclaration","part_of_create_index_query":true'}
${CLICKHOUSE_CURL} -sS "$URL" --data-binary "$JSON_CREATE_INDEX" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
${CLICKHOUSE_CLIENT} -q "EXISTS TABLE t_06267"

${CLICKHOUSE_CURL} -sS "$URL" --data-binary "$JSON"
${CLICKHOUSE_CLIENT} -q "SELECT name, type_full FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_06267'"

# The same for `ALTER TABLE ... ADD INDEX`: `ADD INDEX j x + 1` would be stored as `INDEX x + 1`, an index `x` on `+1`.
JSON_ALTER=$(${CLICKHOUSE_CLIENT} -q "SELECT parseQueryToJSON('ALTER TABLE t_06267 ADD INDEX j x + 1 TYPE minmax GRANULARITY 1') FORMAT TSVRaw")
JSON_ALTER_BAD=${JSON_ALTER/'"type":"IndexDeclaration"'/'"type":"IndexDeclaration","part_of_create_index_query":true'}
${CLICKHOUSE_CURL} -sS "$URL" --data-binary "$JSON_ALTER_BAD" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
${CLICKHOUSE_CLIENT} -q "SELECT name, expr FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_06267' ORDER BY name"

${CLICKHOUSE_CLIENT} -q "DROP TABLE t_06267"
