#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: a row policy on `system.one` is a server-wide side effect. While it exists, every other
# user is denied a `FROM`-less `SELECT` (`throw_on_unmatched_row_policies` is enabled in the test
# config), so concurrently running tests would fail with `ACCESS_DENIED`.

# A query with no `FROM` reads `system.one`, so a row policy on `system.one` filters the rows of a chain
# of `UNION` of such queries. Nothing would filter the rows of the `values` table function,
# so the chain is not replaced by a query from it while there is such a row policy.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06142_${CLICKHOUSE_DATABASE}"
policy="policy_06142_${CLICKHOUSE_DATABASE}"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS ${policy} ON system.one"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
}
# The row policy on `system.one` must never outlive the test, even if it fails early: it would deny
# every `FROM`-less `SELECT` to the tests which run after it.
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -q "CREATE USER ${user}"

run()
{
    $CLICKHOUSE_CLIENT --user "${user}" --optimize_min_union_of_constants_chain_length 3 -q "$1"
}

chain="SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3"

echo "no row policy"
run "EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1 ${chain}"
run "SELECT count(), sum(x) FROM (${chain})"

$CLICKHOUSE_CLIENT -q "CREATE ROW POLICY ${policy} ON system.one USING dummy != 0 TO ${user}"
echo "row policy that filters the row out"
run "EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1 ${chain}"
run "SELECT count(), sum(x) FROM (${chain})"

$CLICKHOUSE_CLIENT -q "ALTER ROW POLICY ${policy} ON system.one USING dummy = 0"
echo "row policy that keeps the row"
run "EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1 ${chain}"
run "SELECT count(), sum(x) FROM (${chain})"
