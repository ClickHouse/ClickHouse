#!/usr/bin/env bash
# StorageFactory::get rejects every CREATE form that carries an ENGINE clause it must not
# have, and the table form that carries none at all. Only the error code name is asserted.
# Expected behaviour: docs/reference/statements/create/view.mdx (the normal view syntax has
# no ENGINE clause), docs/reference/statements/create/dictionary.mdx (the dictionary syntax
# has none either) and docs/reference/statements/create/table/temporary-table.mdx (a
# temporary table is a column list with an optional ENGINE, there is no AS <table function>
# form).
# No SQL text can put an ENGINE clause on a view or on a dictionary, the parser stops first,
# so those two ASTs are handed to the server through the clickhouse_json dialect. The same
# AST without the engine is replayed first to show that the dialect itself accepts it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# the error code name of one statement, or NO_ERROR when the statement is accepted
run()
{
    local label="$1"
    local query="$2"
    shift 2
    local name
    name=$($CLICKHOUSE_LOCAL --log_queries 1 "$@" --query "$query" 2>&1 \
        | grep -o -E '\([A-Z_]{4,}\)' | head -n 1 | tr -d '()')
    echo "$label ${name:-NO_ERROR}"
}

# add a storage member to the CreateQuery object; no SQL text produces this AST
with_engine()
{
    sed 's/{"type":"CreateQuery",/{"type":"CreateQuery","storage":{"type":"Storage","engine":{"type":"Function","name":"Memory","no_empty_args":true,"kind":"TABLE_ENGINE"}},/'
}

JSON_OPTS=(--dialect clickhouse_json --enable_json_ast_dialect 1)

VIEW_AST=$($CLICKHOUSE_LOCAL --log_queries 1 --query \
    "SELECT parseQueryToJSON('CREATE VIEW v AS SELECT 1')")
DICT_AST=$($CLICKHOUSE_LOCAL --log_queries 1 --query \
    "SELECT parseQueryToJSON('CREATE DICTIONARY d (k UInt64) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0)')")

run 'view_as_parsed' "$VIEW_AST" "${JSON_OPTS[@]}"
run 'view_with_engine' "$(echo "$VIEW_AST" | with_engine)" "${JSON_OPTS[@]}"
run 'dictionary_as_parsed' "$DICT_AST" "${JSON_OPTS[@]}"
run 'dictionary_with_engine' "$(echo "$DICT_AST" | with_engine)" "${JSON_OPTS[@]}"

run 'temporary_table_as_table_function' 'CREATE TEMPORARY TABLE t AS numbers(1)'
run 'parametric_engine' 'CREATE TABLE t (x Int) ENGINE = Memory(1)(2)'
run 'engine_view' 'CREATE TABLE t (x Int) ENGINE = View'
run 'engine_materialized_view' 'CREATE TABLE t (x Int) ENGINE = MaterializedView'
