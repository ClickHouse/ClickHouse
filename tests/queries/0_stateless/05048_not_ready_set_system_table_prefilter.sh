#!/usr/bin/env bash
# Random settings limits: max_bytes_before_external_set=(0, 0); max_bytes_ratio_before_external_set=(0, 0)
# The set of `IN` stays in memory: a set on disk throws `QUERY_WAS_CANCELLED` in the `break` mode.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A one-block system table builds the sets of its pre-filter while the query is planned.
$CLICKHOUSE_CLIENT --query "SELECT count() FROM system.databases WHERE name IN (SELECT 'system')"
$CLICKHOUSE_CLIENT --query "SELECT count() FROM system.databases WHERE name IN (SELECT '05048_no_such_database')"

# A subquery that a time limit stops in `break` mode leaves the set unbuilt and unbuildable.
BIG="(SELECT toString(number) FROM numbers(300000000))"

# Report the client's exit status next to the count, so that a query failing for an unrelated reason
# is distinguishable from one that succeeded.
# The subquery has to keep reading until the time limit stops it, so `max_rows_to_read` must be
# lifted: the functional-test profile caps it at 20M rows, and a read limit, unlike a time limit,
# still lets the set finish building.
check() {
    local out="${CLICKHOUSE_TMP}/05048_${CLICKHOUSE_DATABASE}_$1_${3// /_}.out"
    $CLICKHOUSE_CLIENT --max_rows_to_read 0 --max_execution_time 0.3 --timeout_overflow_mode break \
        --query "SELECT count() FROM system.$1 WHERE $2 $3 $BIG FORMAT Null" > "$out" 2>&1
    local rc=$?
    echo "$1 $3: $(grep -c -F 'Not-ready Set' "$out") $([ "$rc" -eq 0 ] && echo ok || echo "rc=$rc")"
    rm -f "$out"
}

check databases       name     "IN"
check mutations       database "IN"
check iceberg_history database "IN"
check databases       name     "GLOBAL IN"

$CLICKHOUSE_CLIENT --query "SELECT 'alive'"
