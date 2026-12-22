#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

reader="inline_reader_${CLICKHOUSE_DATABASE}"
table="${CLICKHOUSE_DATABASE}.inline_access"
cleanup()
{
    ${CLICKHOUSE_CLIENT} --multiquery -q "DROP TABLE IF EXISTS $table; DROP USER IF EXISTS $reader;"
}
trap cleanup EXIT
cleanup

run_query()
{
    local enabled="$1"
    local query="$2"
    ${CLICKHOUSE_CLIENT} --user "$reader" --enable_parallel_replicas=0 --optimize_map_alias_pushdown="$enabled" -q "$query"
}

expect_denied()
{
    local enabled="$1"
    local query="$2"
    local output
    if output=$(run_query "$enabled" "$query" 2>&1); then
        echo "Unexpected access for optimize_map_alias_pushdown=$enabled: $query"
        exit 1
    fi
    grep -o 'ACCESS_DENIED' <<< "$output" | sort -u
}

${CLICKHOUSE_CLIENT} --multiquery -q "
    CREATE USER $reader;
    CREATE TABLE $table
    (
        service String,
        a Map(String, String),
        b Map(String, String),
        attrs ALIAS mapUpdate(b, map('service', service))
    ) ENGINE = MergeTree ORDER BY service;
    INSERT INTO $table VALUES ('api', map(), map('service', 'old'));"

allowed="mapUpdate(a, map('service', service))['service']"
expr="mapUpdate(b, map('service', service))['service']"

# All three lookups reduce to the same column. Explicit references to b and service still require their grants.
for enabled in 0 1; do
    ${CLICKHOUSE_CLIENT} --multiquery -q "
        REVOKE SELECT ON $table FROM $reader;
        GRANT SELECT(service, a, attrs) ON $table TO $reader;"
    run_query "$enabled" "SELECT $allowed, attrs['service'] FROM $table"
    expect_denied "$enabled" "SELECT $allowed, $expr FROM $table"
    expect_denied "$enabled" "SELECT $allowed FROM $table PREWHERE $expr = 'api'"
    expect_denied "$enabled" "SELECT service FROM $table WHERE indexHint($expr = 'api')"

    ${CLICKHOUSE_CLIENT} --multiquery -q "
        REVOKE SELECT(service, a, attrs) ON $table FROM $reader;
        GRANT SELECT(b) ON $table TO $reader;"
    expect_denied "$enabled" "SELECT $expr FROM $table"
    expect_denied "$enabled" "SELECT b FROM $table PREWHERE $expr = 'api'"
    expect_denied "$enabled" "SELECT b FROM $table WHERE indexHint($expr = 'api')"

    ${CLICKHOUSE_CLIENT} -q "GRANT SELECT(service) ON $table TO $reader;"
    run_query "$enabled" "SELECT $expr FROM $table"
    run_query "$enabled" "SELECT b FROM $table PREWHERE $expr = 'api'"
    run_query "$enabled" "SELECT b FROM $table WHERE indexHint($expr = 'api')"
done
