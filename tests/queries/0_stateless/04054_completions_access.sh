#!/usr/bin/env bash

# Test that system.completions respects per-table grants correctly.
# A user with only per-table SHOW TABLES/SHOW COLUMNS grants (no global grant)
# should see completions for their permitted tables, not others.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "CREATE TABLE ${CLICKHOUSE_DATABASE}.visible_table (id UInt32, name String) ENGINE = Memory;"
$CLICKHOUSE_CLIENT --query "CREATE TABLE ${CLICKHOUSE_DATABASE}.hidden_table (id UInt32, value Float64) ENGINE = Memory;"

$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_user;"
$CLICKHOUSE_CLIENT --query "CREATE USER ${CLICKHOUSE_DATABASE}_user IDENTIFIED WITH no_password;"
# Grant only per-table access (no global SHOW TABLES/SHOW COLUMNS grant)
$CLICKHOUSE_CLIENT --query "GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.visible_table TO ${CLICKHOUSE_DATABASE}_user;"
$CLICKHOUSE_CLIENT --query "GRANT SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.visible_table TO ${CLICKHOUSE_DATABASE}_user;"

echo "=== Per-table grant user sees the permitted table ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_user" \
    --query "SELECT word FROM system.completions WHERE context = 'table' AND belongs = '${CLICKHOUSE_DATABASE}' ORDER BY word;"

echo "=== Per-table grant user sees columns of the permitted table ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_user" \
    --query "SELECT word FROM system.completions WHERE context = 'column' AND belongs = 'visible_table' ORDER BY word;"

echo "=== Per-table grant user does NOT see the hidden table ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_user" \
    --query "SELECT count() FROM system.completions WHERE context = 'table' AND word = 'hidden_table';"

$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_user;"

# Case A: per-db SHOW DATABASES grant controls context = 'database' rows
$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_db_user;"
$CLICKHOUSE_CLIENT --query "CREATE USER ${CLICKHOUSE_DATABASE}_db_user IDENTIFIED WITH no_password;"
$CLICKHOUSE_CLIENT --query "GRANT SHOW DATABASES ON ${CLICKHOUSE_DATABASE}.* TO ${CLICKHOUSE_DATABASE}_db_user;"

echo "=== Per-db grant user sees the permitted database ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_db_user" \
    --query "SELECT word FROM system.completions WHERE context = 'database' AND word = '${CLICKHOUSE_DATABASE}';"

echo "=== Per-db grant user does NOT see other databases ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_db_user" \
    --query "SELECT count() FROM system.completions WHERE context = 'database' AND word = 'default';"

$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_db_user;"

# Case B: per-db SHOW TABLES/SHOW COLUMNS grant controls table and column rows
$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_dbtables_user;"
$CLICKHOUSE_CLIENT --query "CREATE USER ${CLICKHOUSE_DATABASE}_dbtables_user IDENTIFIED WITH no_password;"
$CLICKHOUSE_CLIENT --query "GRANT SHOW DATABASES ON ${CLICKHOUSE_DATABASE}.* TO ${CLICKHOUSE_DATABASE}_dbtables_user;"
$CLICKHOUSE_CLIENT --query "GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.* TO ${CLICKHOUSE_DATABASE}_dbtables_user;"
$CLICKHOUSE_CLIENT --query "GRANT SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.* TO ${CLICKHOUSE_DATABASE}_dbtables_user;"

echo "=== Per-db SHOW TABLES grant user sees all tables in the database ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_dbtables_user" \
    --query "SELECT word FROM system.completions WHERE context = 'table' AND belongs = '${CLICKHOUSE_DATABASE}' ORDER BY word;"

echo "=== Per-db SHOW COLUMNS grant user sees columns of all tables ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_dbtables_user" \
    --query "SELECT word FROM system.completions WHERE context = 'column' AND belongs = 'visible_table' ORDER BY word;"

$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_dbtables_user;"

# Case C: SHOW TABLES granted but SHOW COLUMNS not granted — table visible, columns hidden
$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_notcols_user;"
$CLICKHOUSE_CLIENT --query "CREATE USER ${CLICKHOUSE_DATABASE}_notcols_user IDENTIFIED WITH no_password;"
$CLICKHOUSE_CLIENT --query "GRANT SHOW DATABASES ON ${CLICKHOUSE_DATABASE}.* TO ${CLICKHOUSE_DATABASE}_notcols_user;"
$CLICKHOUSE_CLIENT --query "GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.visible_table TO ${CLICKHOUSE_DATABASE}_notcols_user;"
# No SHOW COLUMNS grant at all

echo "=== SHOW TABLES only: table is visible ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_notcols_user" \
    --query "SELECT word FROM system.completions WHERE context = 'table' AND belongs = '${CLICKHOUSE_DATABASE}' ORDER BY word;"

echo "=== SHOW TABLES only: columns are NOT visible ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_notcols_user" \
    --query "SELECT count() FROM system.completions WHERE context = 'column' AND belongs = 'visible_table';"

$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_notcols_user;"

# Case D: per-column SHOW COLUMNS revoke — revoked column is hidden, others visible
$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_percol_user;"
$CLICKHOUSE_CLIENT --query "CREATE USER ${CLICKHOUSE_DATABASE}_percol_user IDENTIFIED WITH no_password;"
$CLICKHOUSE_CLIENT --query "GRANT SHOW DATABASES ON ${CLICKHOUSE_DATABASE}.* TO ${CLICKHOUSE_DATABASE}_percol_user;"
$CLICKHOUSE_CLIENT --query "GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.visible_table TO ${CLICKHOUSE_DATABASE}_percol_user;"
$CLICKHOUSE_CLIENT --query "GRANT SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.visible_table TO ${CLICKHOUSE_DATABASE}_percol_user;"
$CLICKHOUSE_CLIENT --query "REVOKE SHOW COLUMNS(id) ON ${CLICKHOUSE_DATABASE}.visible_table FROM ${CLICKHOUSE_DATABASE}_percol_user;"
# 'id' column is revoked, 'name' should still be visible

echo "=== Per-column revoke: non-revoked column is visible ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_percol_user" \
    --query "SELECT word FROM system.completions WHERE context = 'column' AND belongs = 'visible_table' ORDER BY word;"

$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_percol_user;"

# Case E: external tables (session temporary tables) branch
echo "=== Temporary table appears in completions ==="
$CLICKHOUSE_CLIENT -nm --query "
CREATE TEMPORARY TABLE tmp_completions_04054 (x UInt32, y String);
SELECT word FROM system.completions WHERE context = 'table' AND word = 'tmp_completions_04054';
"

# Case F: cluster and storage policy names are listed only to a user who can read them
# in `system.clusters` / `system.storage_policies`
$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_nogrant_user, ${CLICKHOUSE_DATABASE}_clusters_user, ${CLICKHOUSE_DATABASE}_policies_user, ${CLICKHOUSE_DATABASE}_clustercol_user, ${CLICKHOUSE_DATABASE}_policycol_user, ${CLICKHOUSE_DATABASE}_othercol_user;"
$CLICKHOUSE_CLIENT --query "CREATE USER ${CLICKHOUSE_DATABASE}_nogrant_user IDENTIFIED WITH no_password;"
$CLICKHOUSE_CLIENT --query "CREATE USER ${CLICKHOUSE_DATABASE}_clusters_user IDENTIFIED WITH no_password;"
$CLICKHOUSE_CLIENT --query "GRANT SELECT ON system.clusters TO ${CLICKHOUSE_DATABASE}_clusters_user;"
$CLICKHOUSE_CLIENT --query "CREATE USER ${CLICKHOUSE_DATABASE}_policies_user IDENTIFIED WITH no_password;"
$CLICKHOUSE_CLIENT --query "GRANT SELECT ON system.storage_policies TO ${CLICKHOUSE_DATABASE}_policies_user;"
$CLICKHOUSE_CLIENT --query "CREATE USER ${CLICKHOUSE_DATABASE}_clustercol_user IDENTIFIED WITH no_password;"
$CLICKHOUSE_CLIENT --query "GRANT SELECT(cluster) ON system.clusters TO ${CLICKHOUSE_DATABASE}_clustercol_user;"
$CLICKHOUSE_CLIENT --query "CREATE USER ${CLICKHOUSE_DATABASE}_policycol_user IDENTIFIED WITH no_password;"
$CLICKHOUSE_CLIENT --query "GRANT SELECT(policy_name) ON system.storage_policies TO ${CLICKHOUSE_DATABASE}_policycol_user;"
$CLICKHOUSE_CLIENT --query "CREATE USER ${CLICKHOUSE_DATABASE}_othercol_user IDENTIFIED WITH no_password;"
$CLICKHOUSE_CLIENT --query "GRANT SELECT(host_name) ON system.clusters TO ${CLICKHOUSE_DATABASE}_othercol_user;"
$CLICKHOUSE_CLIENT --query "GRANT SELECT(volume_name) ON system.storage_policies TO ${CLICKHOUSE_DATABASE}_othercol_user;"

COMPLETIONS_QUERY="SELECT countIf(context = 'cluster') > 0, countIf(context = 'cluster' AND word = 'test_shard_localhost'), countIf(context = 'policy') > 0, countIf(context = 'policy' AND word = 'default') FROM system.completions"

echo "=== No grant: system.clusters and system.storage_policies are denied ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_nogrant_user" --query "SELECT count() FROM system.clusters" 2>&1 | grep -o -m1 "ACCESS_DENIED"
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_nogrant_user" --query "SELECT count() FROM system.storage_policies" 2>&1 | grep -o -m1 "ACCESS_DENIED"

echo "=== No grant: no cluster or storage policy names ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_nogrant_user" --query "$COMPLETIONS_QUERY"

echo "=== SELECT ON system.clusters: cluster names only ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_clusters_user" --query "$COMPLETIONS_QUERY"

echo "=== SELECT ON system.storage_policies: storage policy names only ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_policies_user" --query "$COMPLETIONS_QUERY"

echo "=== SELECT(cluster) ON system.clusters: cluster names ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_clustercol_user" --query "$COMPLETIONS_QUERY"

echo "=== SELECT(policy_name) ON system.storage_policies: storage policy names ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_policycol_user" --query "$COMPLETIONS_QUERY"

echo "=== Grants on other columns only: those columns are readable, the name columns are denied ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_othercol_user" --query "SELECT max(length(host_name)) > 0 FROM system.clusters"
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_othercol_user" --query "SELECT max(length(volume_name)) > 0 FROM system.storage_policies"
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_othercol_user" --query "SELECT cluster FROM system.clusters" 2>&1 | grep -o -m1 "ACCESS_DENIED"
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_othercol_user" --query "SELECT policy_name FROM system.storage_policies" 2>&1 | grep -o -m1 "ACCESS_DENIED"

echo "=== Grants on other columns only: no cluster or storage policy names ==="
$CLICKHOUSE_CLIENT --user="${CLICKHOUSE_DATABASE}_othercol_user" --query "$COMPLETIONS_QUERY"

$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_nogrant_user, ${CLICKHOUSE_DATABASE}_clusters_user, ${CLICKHOUSE_DATABASE}_policies_user, ${CLICKHOUSE_DATABASE}_clustercol_user, ${CLICKHOUSE_DATABASE}_policycol_user, ${CLICKHOUSE_DATABASE}_othercol_user;"

# Case G: a user who cannot read `system.macros` in full sees only the names of the public macros, as in `system.macros`
$CLICKHOUSE_CLIENT --query "
DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_nomacros_user, ${CLICKHOUSE_DATABASE}_macros_user, ${CLICKHOUSE_DATABASE}_macrocol_user, ${CLICKHOUSE_DATABASE}_substitution_user;
CREATE USER ${CLICKHOUSE_DATABASE}_nomacros_user, ${CLICKHOUSE_DATABASE}_macros_user, ${CLICKHOUSE_DATABASE}_macrocol_user, ${CLICKHOUSE_DATABASE}_substitution_user IDENTIFIED WITH no_password;
GRANT SELECT ON system.macros TO ${CLICKHOUSE_DATABASE}_macros_user;
GRANT SELECT(macro) ON system.macros TO ${CLICKHOUSE_DATABASE}_macrocol_user;
GRANT SELECT(substitution) ON system.macros TO ${CLICKHOUSE_DATABASE}_substitution_user;"

# In the test config `test` is a private macro and `shard` is a public one
MACROS_QUERY="SELECT countIf(word = 'test'), countIf(word = 'shard'), arraySort(groupArray(word)) = (SELECT arraySort(groupArray(macro)) FROM system.macros) FROM system.completions WHERE context = 'macro'"

echo "=== No grant: only public macro names ==="
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${CLICKHOUSE_DATABASE}_nomacros_user" -d "$MACROS_QUERY"

echo "=== SELECT ON system.macros: all macro names ==="
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${CLICKHOUSE_DATABASE}_macros_user" -d "$MACROS_QUERY"

echo "=== SELECT(macro) ON system.macros: all macro names ==="
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${CLICKHOUSE_DATABASE}_macrocol_user" -d "$MACROS_QUERY"

echo "=== SELECT(substitution) ON system.macros: only public macro names ==="
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${CLICKHOUSE_DATABASE}_substitution_user" -d "$MACROS_QUERY"

$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${CLICKHOUSE_DATABASE}_nomacros_user, ${CLICKHOUSE_DATABASE}_macros_user, ${CLICKHOUSE_DATABASE}_macrocol_user, ${CLICKHOUSE_DATABASE}_substitution_user;"
