#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: in a Replicated database `InterpreterAlterQuery`
# hands the ALTER to `tryEnqueueReplicatedDDL` (InterpreterAlterQuery.cpp:881)
# before the index declaration is validated; the entry is formatted back to SQL
# and re-parsed, so a declaration without a TYPE fails in the parser with
# SYNTAX_ERROR and never reaches `getIndexFromAST`.
#
# Definition checks of `IndexDescription::getIndexFromAST`
# (src/Storages/IndicesDescription.cpp): a skip index declaration must carry a
# name and a TYPE, the type must have no parameter list, GRANULARITY must be
# positive, and with `escape_index_filenames` disabled - where the name becomes
# part of the index file name as is - the name must not contain '/'.
#
# Expected behaviour: docs/reference/statements/alter/skipping-index.mdx
# (`ADD INDEX [IF NOT EXISTS] name expression TYPE type [GRANULARITY value]`,
# so a name and a bare type are mandatory and the type takes no parameter list)
# and the description of `escape_index_filenames` in
# src/Storages/MergeTree/MergeTreeSettings.cpp.
#
# A nameless index, a missing TYPE and a type parameter list are all syntax
# errors for the SQL parsers, so those three declarations are submitted as JSON
# ASTs with `dialect = 'clickhouse_json'`, which hands the server the AST itself
# (pattern: 04057_dialect_clickhouse_json.sh). A valid declaration of the same
# shape is submitted first, so a change of the JSON AST shape shows up as a
# failure of that positive control and not as a false rejection.
#
# Every statement goes through the HTTP interface, because on the coverage
# binary each client start writes a profile and costs about a second.
#
# Only error code names, index names and row counts are printed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -ue

JSON_URL="${CLICKHOUSE_URL}&enable_json_ast_dialect=1&dialect=clickhouse_json"

# Every table this test creates is dropped on every exit path. The HTTP
# interface takes one statement per request, and `DROP TABLE` takes a list of
# names, so the four tables are dropped by a single request.
cleanup() {
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary \
        "DROP TABLE IF EXISTS t, escaped, no_escape, zero_granularity" \
        >/dev/null 2>&1 || true
}
trap cleanup EXIT

# The error code name at the end of a server error message.
error_name() {
    local msg name
    msg=${1%% (version*}
    name=$(grep -m1 -oE '\([A-Z_]+\)$' <<< "$msg" | tr -d '()')
    echo "${name:-UNKNOWN}"
}

# Prints `accepted`, or the error code name when the server rejects the query.
submit() {
    local out
    out=$(${CLICKHOUSE_CURL} -sS "$1" --data-binary "$2" 2>&1)
    if [[ "$out" == *"DB::Exception"* ]]; then error_name "$out"; else echo "accepted"; fi
}

# `ALTER TABLE t ADD INDEX <declaration>` submitted as a JSON AST.
add_index_json() {
    submit "${JSON_URL}" '{"type":"AlterQuery","table":"t","table_ast":{"type":"Identifier","name":"t"},"alter_object":"TABLE","command_list":{"type":"ExpressionList","children":[{"type":"AlterCommand","command_type":"ADD_INDEX","index_decl":'"$1"'}]}}'
}

run_sql() {
    submit "${CLICKHOUSE_URL}" "$1"
}

query() {
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "$1"
}

query "CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a"

EXPR='"expression":{"type":"Identifier","name":"a"}'
MINMAX='"index_type":{"type":"Function","name":"minmax","no_empty_args":true}'
PARAMS='"index_type":{"type":"Function","name":"minmax","parameters":{"type":"ExpressionList","children":[{"type":"Literal","value":{"field_type":"UInt64","value":4}}]}}'

echo "=== ALTER TABLE ... ADD INDEX as a JSON AST ==="
echo "name and bare TYPE:   $(add_index_json '{"type":"IndexDeclaration","name":"ok","granularity":1,'"$EXPR"','"$MINMAX"'}')"
echo "empty name:           $(add_index_json '{"type":"IndexDeclaration","name":"","granularity":1,'"$EXPR"','"$MINMAX"'}')"
echo "no TYPE:              $(add_index_json '{"type":"IndexDeclaration","name":"n1","granularity":1,'"$EXPR"'}')"
echo "TYPE with parameters: $(add_index_json '{"type":"IndexDeclaration","name":"n2","granularity":1,'"$EXPR"','"$PARAMS"'}')"

# Only the valid declaration reached the table metadata.
echo "=== the indexes of t ==="
query "SELECT name, type, granularity FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't' ORDER BY name"

echo "=== index names in plain SQL ==="
# The name becomes part of the index file name as is when escaping is disabled.
echo "slash name, escape_index_filenames = 0: $(run_sql "CREATE TABLE no_escape (a UInt64, INDEX \`x/y\` a TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a SETTINGS escape_index_filenames = 0")"
echo "slash name, escape_index_filenames = 1: $(run_sql "CREATE TABLE escaped (a UInt64, INDEX \`x/y\` a TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a SETTINGS escape_index_filenames = 1")"
query "SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 'escaped'"
echo "zero granularity:                       $(run_sql "CREATE TABLE zero_granularity (a UInt64, INDEX i a TYPE minmax GRANULARITY 0) ENGINE = MergeTree ORDER BY a")"

# The two rejected definitions created no table.
echo "=== tables ==="
query "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"
