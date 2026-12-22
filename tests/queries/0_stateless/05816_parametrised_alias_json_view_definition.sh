#!/usr/bin/env bash
# A view whose definition comes from the `clickhouse_json` dialect is created with an alias parameter, `expr AS {name:Identifier}`,
# only when its stored definition, parsed back, keeps that parameter.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ALIAS=',"parametrised_alias":{"type":"QueryParameter","name":"a","param_type":"Identifier"}'

# Converts the SQL query $1 to AST JSON and inserts the alias parameter after the first occurrence of each of $2, $3, ...
function json_with_alias()
{
    local json at
    json=$($CLICKHOUSE_CLIENT --param_q="$1" -q "SELECT parseQueryToJSON({q:String}) FORMAT TSVRaw")
    shift
    for at in "$@"; do
        if [[ "$json" != *"$at"* ]]; then echo "no $at in the AST JSON"; return; fi
        json="${json%%"$at"*}${at}${ALIAS}${json#*"$at"}"
    done
    echo "$json"
}

function create_from_json()
{
    local out
    out=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&enable_json_ast_dialect=1&dialect=clickhouse_json&param_a=x" --data-binary @-)
    if grep -q 'would be stored without some of its alias parameters' <<< "$out"; then echo 'rejected'; elif [ -z "$out" ]; then echo 'created'; else echo "$out"; fi
}

$CLICKHOUSE_CLIENT -q "
    DROP VIEW IF EXISTS v_json_alias_argument;
    DROP VIEW IF EXISTS v_json_alias_join;
    DROP VIEW IF EXISTS v_json_alias_columns;
    DROP VIEW IF EXISTS v_json_alias_rewritten;
    DROP VIEW IF EXISTS v_json_alias_twice;
    DROP VIEW IF EXISTS v_json_alias_escape;
    DROP VIEW IF EXISTS v_json_alias_select;"

echo '-- on a function argument'
json_with_alias 'CREATE VIEW v_json_alias_argument AS SELECT plus(1, 2) AS s, x AS val' '"value":2}' | create_from_json
echo '-- on the ON expression of a join'
json_with_alias 'CREATE VIEW v_json_alias_join AS SELECT l.number AS c FROM numbers(2) AS l JOIN numbers(2) AS r ON l.number = r.number' '"name":"equals"' | create_from_json
echo '-- the same with a column list'
json_with_alias 'CREATE VIEW v_json_alias_columns (c UInt64) AS SELECT l.number AS c FROM numbers(2) AS l JOIN numbers(2) AS r ON l.number = r.number' '"name":"equals"' | create_from_json
echo '-- on an argument that the definition rewrites'
json_with_alias "CREATE VIEW v_json_alias_rewritten AS SELECT * FROM merge(currentDatabase(), '^v_json_alias_none')" '"name":"currentDatabase"' | create_from_json
echo '-- on a function argument and, with the same name, on an element of a subquery'
json_with_alias 'CREATE VIEW v_json_alias_twice AS SELECT plus(1, 2) AS s, x AS val FROM (SELECT 3)' '"value":1}' '"value":3}' | create_from_json
echo '-- on the escape character of LIKE, which the stored definition cannot keep'
json_with_alias "CREATE VIEW v_json_alias_escape AS SELECT 'a' LIKE 'a' ESCAPE 'b' AS l" '"value":"b"}' | create_from_json
echo '-- on an element of the select list'
json_with_alias 'CREATE VIEW v_json_alias_select AS SELECT 7' '"value":7}' | create_from_json

$CLICKHOUSE_CLIENT -q "
    SELECT name, parameterized_view_parameters, countSubstrings(create_table_query, 'AS {a:Identifier}')
    FROM system.tables WHERE database = currentDatabase() AND name LIKE 'v_json_alias_%' ORDER BY name;"

for view in argument join columns rewritten twice select; do
    $CLICKHOUSE_CLIENT -q "DETACH TABLE v_json_alias_$view; ATTACH TABLE v_json_alias_$view;"
done

$CLICKHOUSE_CLIENT -q "
    SELECT * FROM v_json_alias_argument(a = 'x') FORMAT TSVWithNames;
    SELECT * FROM v_json_alias_join(a = 'y') ORDER BY c FORMAT TSVWithNames;
    SELECT * FROM v_json_alias_columns(a = 'y') ORDER BY c FORMAT TSVWithNames;
    SELECT * FROM v_json_alias_twice(a = 'x') FORMAT TSVWithNames;
    SELECT * FROM v_json_alias_select(a = 'y') FORMAT TSVWithNames;
    DROP VIEW v_json_alias_argument;
    DROP VIEW v_json_alias_join;
    DROP VIEW v_json_alias_columns;
    DROP VIEW v_json_alias_rewritten;
    DROP VIEW v_json_alias_twice;
    DROP VIEW v_json_alias_select;"
