#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# SKIP and SKIP REGEXP drop the same paths in text and in binary input, except that binary input matches regular
# expressions in full regardless of type_json_use_partial_match_to_skip_paths_by_regexp.
function check()
{
    # Binary JSON is read back only as the type it is written with, so typed paths are written as typed.
    local type=$1 json=$2 settings=$3 written_type=${4:-JSON}
    echo "$type${settings:+ $settings}"
    $CLICKHOUSE_LOCAL ${settings:+"$settings"} -q "SELECT CAST('$json' AS $type)"
    $CLICKHOUSE_LOCAL -q "SELECT '$json'::$written_type FORMAT RowBinary" \
        | $CLICKHOUSE_LOCAL ${settings:+"$settings"} --input-format RowBinary --structure "j $type" -q "SELECT * FROM table"
}

echo "a skipped path, not a path with the same prefix"
check "JSON(SKIP a, SKIP b)" '{"a" : 1, "ab" : 2, "b" : 3, "t" : 4}'
check "JSON(SKIP s)" '{"s" : {"x" : 4}, "t" : 5}'

echo "a path inside a skipped one, with another skipped path sorted between them"
check "JSON(SKIP a, SKIP \`a-b\`)" '{"a.x" : 1, "a-b" : 2, "c" : 3}'

echo "a regular expression that matches an object skips the paths inside it"
check "JSON(SKIP REGEXP '^a\$')" '{"a" : {"b" : 1}, "x" : 2}'

echo "a dot in a key separates objects, so a regular expression that matches an object inside the key skips it"
check "JSON(SKIP REGEXP '^a\$')" '{"a.b" : 1, "x" : 2}'
check "JSON(SKIP REGEXP '^x[.]a\$')" '{"x" : {"a.b" : 1, "c" : 2}}'
$CLICKHOUSE_LOCAL --json_type_escape_dots_in_keys=1 -q "SELECT length(JSONAllPaths('{\"a.b\" : 1}'::JSON(SKIP REGEXP '^a\$')))"

echo "a regular expression that matches the root skips everything but the typed paths"
check "JSON(a UInt32, SKIP REGEXP '^\$')" '{"a" : 1, "b" : 2}' "" "JSON(a UInt32)"
$CLICKHOUSE_LOCAL -q "
SELECT countIf(empty(JSONAllPaths(j))) FROM (SELECT j FROM generateRandom('j JSON', 45, 1, 1, SETTINGS max_json_depth = 1, max_json_keys_per_object = 10, null_ratio = 0) LIMIT 10);
SELECT countIf(empty(JSONAllPaths(j))) FROM (SELECT j FROM generateRandom('j JSON(SKIP REGEXP \'^\$\')', 45, 1, 1, SETTINGS max_json_depth = 1, max_json_keys_per_object = 10, null_ratio = 0) LIMIT 10);"

echo "a typed path is never skipped"
check "JSON(ab UInt32, SKIP REGEXP '^a')" '{"ab" : 5, "ac" : 6}' "--type_json_use_partial_match_to_skip_paths_by_regexp=1" "JSON(ab UInt32)"
check "JSON(a.b UInt32, SKIP REGEXP '^a\$')" '{"a" : {"b" : 1, "c" : 2}, "x" : 3}' "" "JSON(a.b UInt32)"

echo "a typed path is never skipped by a conversion between JSON types"
$CLICKHOUSE_LOCAL --type_json_use_partial_match_to_skip_paths_by_regexp=1 -q "
SELECT CAST('{\"ab\" : 5, \"ac\" : 6}'::JSON AS JSON(ab UInt32, SKIP REGEXP '^a'));
SELECT CAST('{\"ab\" : 5, \"ac\" : 6}'::JSON(ab UInt32) AS JSON(ab UInt32, SKIP REGEXP '^a'));
SELECT CAST('{\"ab\" : 5, \"ac\" : 6}'::JSON(max_dynamic_paths=0) AS JSON(ab UInt32, SKIP REGEXP '^a'));"

echo "a path under a typed path inside a skipped object is skipped"
$CLICKHOUSE_LOCAL --type_json_allow_duplicated_key_with_literal_and_nested_object=1 -q "
SELECT JSONAllPaths('{\"a\" : {\"b\" : {\"c\" : 2, \"d\" : 3}}, \"x\" : 4}'::JSON(a.b UInt32, a.b.c UInt32, SKIP REGEXP '^a\$'));
SELECT JSONAllPaths(CAST('{\"a\" : {\"b\" : {\"c\" : 2, \"d\" : 3}}, \"x\" : 4}'::JSON AS JSON(a.b UInt32, a.b.c UInt32, SKIP REGEXP '^a\$')))
SETTINGS json_use_optimized_type_conversion = 1;
SELECT JSONAllPaths(CAST('{\"a\" : {\"b\" : {\"c\" : 2, \"d\" : 3}}, \"x\" : 4}'::JSON AS JSON(a.b UInt32, a.b.c UInt32, SKIP REGEXP '^a\$')))
SETTINGS json_use_optimized_type_conversion = 0;"

echo "regular expressions match partially or fully by the setting in text, fully in binary input"
check "JSON(SKIP REGEXP 'b')" '{"ab" : 1, "c" : 2}' "--type_json_use_partial_match_to_skip_paths_by_regexp=1"
check "JSON(SKIP REGEXP 'b')" '{"ab" : 1, "c" : 2}' "--type_json_use_partial_match_to_skip_paths_by_regexp=0"

echo "a value parsed with full matching keeps its paths in an aggregate state and in Dynamic read with default settings"
$CLICKHOUSE_LOCAL --type_json_use_partial_match_to_skip_paths_by_regexp=0 -q "
SELECT JSONAllPaths(finalizeAggregation(CAST(unhex(hex(anyState(j))), 'AggregateFunction(any, JSON(SKIP REGEXP \'^a\'))')))
FROM (SELECT materialize('{\"ab\" : 1}'::JSON(SKIP REGEXP '^a')) AS j);
SELECT JSONAllPaths(finalizeAggregation(CAST(unhex(hex(groupArrayInsertAtState(j, 0))), 'AggregateFunction(groupArrayInsertAt, JSON(SKIP REGEXP \'^a\'), UInt8)'))[1])
FROM (SELECT materialize('{\"ab\" : 1}'::JSON(SKIP REGEXP '^a')) AS j);
SELECT d, isDynamicElementInSharedData(d) FROM (SELECT materialize('{\"ab\" : 1}'::JSON(SKIP REGEXP '^a'))::Dynamic(max_types=0) AS d);"

echo "a typed path inside a skipped path is not allowed, a path with the same prefix is"
$CLICKHOUSE_LOCAL -q "SELECT '{\"ab\" : 1}'::JSON(ab UInt32, SKIP a)"
$CLICKHOUSE_LOCAL -q "SELECT '{}'::JSON(\`a.b\` UInt32, SKIP a)" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"
$CLICKHOUSE_LOCAL -q "SELECT '{}'::JSON(a UInt32, SKIP a)" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"
