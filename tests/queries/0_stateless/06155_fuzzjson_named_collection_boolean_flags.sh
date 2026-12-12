#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: CREATE NAMED COLLECTION is not replicated, but the FuzzJSON table's DDL is

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

NC="nc_fuzzjson_${CLICKHOUSE_DATABASE}"
JSON='{"a":[1,2,3],"b":{"c":"x"}}'

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_reuse; DROP TABLE IF EXISTS t_malform;"
    for flag in reuse malform; do
        for value in true false 1 0; do
            $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${NC}_${flag}_${value}"
        done
    done
}

# Prints the label and 1 if the first 20 rows of both sources are equal, 0 otherwise.
function same()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT '$1',
            (SELECT groupArray(json) FROM (SELECT json FROM $2 LIMIT 20))
            = (SELECT groupArray(json) FROM (SELECT json FROM $3 LIMIT 20))
        SETTINGS max_threads = 1"
}

cleanup

for flag in reuse malform; do
    for value in true false 1 0; do
        $CLICKHOUSE_CLIENT -q "CREATE NAMED COLLECTION ${NC}_${flag}_${value} AS json_str = '$JSON', random_seed = 42, ${flag}_output = $value"
    done
done

for flag in reuse malform; do
    same "$flag true = 1" "fuzzJSON(${NC}_${flag}_true)" "fuzzJSON(${NC}_${flag}_1)"
    same "$flag false = 0" "fuzzJSON(${NC}_${flag}_false)" "fuzzJSON(${NC}_${flag}_0)"
    same "$flag 1 = 0" "fuzzJSON(${NC}_${flag}_1)" "fuzzJSON(${NC}_${flag}_0)"
done

same "reuse override true = 1" "fuzzJSON(${NC}_reuse_0, reuse_output = true)" "fuzzJSON(${NC}_reuse_1)"

$CLICKHOUSE_CLIENT -q "ALTER NAMED COLLECTION ${NC}_reuse_0 SET reuse_output = true"
same "reuse altered to true = 1" "fuzzJSON(${NC}_reuse_0)" "fuzzJSON(${NC}_reuse_1)"

$CLICKHOUSE_CLIENT -q "CREATE TABLE t_reuse (json String) ENGINE = FuzzJSON(${NC}_reuse_true)"
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_malform (json String) ENGINE = FuzzJSON(${NC}_malform_true)"
same "reuse engine true = 1" "t_reuse" "fuzzJSON(${NC}_reuse_1)"
same "malform engine true = 1" "t_malform" "fuzzJSON(${NC}_malform_1)"

cleanup
