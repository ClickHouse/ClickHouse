#!/usr/bin/env bash

# `CREATE TABLE ... AS f(...)` builds the storage with the global context, which has no user. The
# arguments of `numbers`, `zeros`, `primes`, `generate_series` and `values` must still be evaluated
# as the creating user, so a subquery in them cannot read a table that user cannot read.
# A new `CREATE TABLE` with these functions is not supported, after its arguments are checked. The tables that
# exist are defined by a full `ATTACH`, which is checked like a `CREATE` and needs a `UUID` in an `Atomic` database.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The arguments below are subqueries, which a new definition may only have with this setting.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --allow_nondeterministic_engine_arguments 1"

db=${CLICKHOUSE_DATABASE}
db_local=${CLICKHOUSE_DATABASE}_local
user_a="user_06168_a_${CLICKHOUSE_DATABASE}_$RANDOM"
user_b="user_06168_b_${CLICKHOUSE_DATABASE}_$RANDOM"

# The rows of ${db}.secret as the expressions below render them, none of which a refused statement may reveal.
# A bare value is not enough: the server log lines the client prints carry numeric query ids and timestamps.
leaked() { grep -oE 'alice:190000|bob:85000' | LC_ALL=C sort -u | tr '\n' ' ' | sed 's/ $//'; }

new_uuid() { ${CLICKHOUSE_CLIENT} --query "SELECT generateUUIDv4()"; }
# `send_logs_level=fatal` suppresses the "full table definition is not recommended" warning of a full `ATTACH`.

secret_expr="toUInt64(assumeNotNull((SELECT arrayStringConcat(groupArray(name || ':' || toString(salary)), ' | ') FROM ${db}.secret)))"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS $user_a, $user_b"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${db_local}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${db}.secret (name String, salary UInt64) ENGINE = MergeTree ORDER BY name"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${db}.secret VALUES ('alice', 190000), ('bob', 85000)"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${db}.readable (s String) ENGINE = MergeTree ORDER BY s"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${db}.readable VALUES ('v1'), ('v1')"

# $user_a can create tables in ${db} and read ${db}.readable, but has no grant on ${db}.secret.
${CLICKHOUSE_CLIENT} --query "CREATE USER $user_a NOT IDENTIFIED"
${CLICKHOUSE_CLIENT} --query "GRANT CREATE TABLE ON ${db}.* TO $user_a"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${db}.readable TO $user_a"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${db}.ok_lit TO $user_a"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${db}.ok_readable TO $user_a"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${db}.ok_values TO $user_a"

echo "--- control: a direct read of the source is refused ---"
${CLICKHOUSE_CLIENT} --user "$user_a" --query "SELECT * FROM ${db}.secret" 2>&1 | grep -m1 -o "ACCESS_DENIED"

echo "--- control: the expression discloses the source when it is evaluated ---"
out=$(${CLICKHOUSE_CLIENT} --query "SELECT * FROM numbers(${secret_expr})" 2>&1)
echo "leaked: [$(echo "$out" | leaked)]"

echo "--- numbers ---"
out=$(${CLICKHOUSE_CLIENT} --user "$user_a" --query "CREATE TABLE ${db}.x_numbers AS numbers(${secret_expr})" 2>&1)
echo "$out" | grep -m1 -o "ACCESS_DENIED"
echo "leaked: [$(echo "$out" | leaked)]"

echo "--- numbers, with a column list ---"
out=$(${CLICKHOUSE_CLIENT} --user "$user_a" --query "CREATE TABLE ${db}.x_cols (number UInt64) AS numbers(${secret_expr})" 2>&1)
echo "$out" | grep -m1 -o "ACCESS_DENIED"
echo "leaked: [$(echo "$out" | leaked)]"

echo "--- values ---"
out=$(${CLICKHOUSE_CLIENT} --user "$user_a" --query "CREATE TABLE ${db}.x_values AS values('s String', (SELECT arrayStringConcat(groupArray(name || ':' || toString(salary)), ' | ') FROM ${db}.secret))" 2>&1)
echo "$out" | grep -m1 -o "ACCESS_DENIED"
echo "leaked: [$(echo "$out" | leaked)]"
${CLICKHOUSE_CLIENT} --query "EXISTS TABLE ${db}.x_values"

echo "--- zeros, generate_series, primes ---"
count_expr="assumeNotNull((SELECT count() FROM ${db}.secret))"
for f in "zeros(${count_expr})" "generate_series(1, ${count_expr})" "primes(${count_expr})"; do
    ${CLICKHOUSE_CLIENT} --user "$user_a" --query "CREATE TABLE ${db}.x_other AS $f" 2>&1 | grep -m1 -o "ACCESS_DENIED"
    ${CLICKHOUSE_CLIENT} --query "EXISTS TABLE ${db}.x_other"
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${db}.x_other"
done

echo "--- allowed: a literal and a readable source ---"
${CLICKHOUSE_CLIENT} --send_logs_level fatal --user "$user_a" --query "ATTACH TABLE ${db}.ok_lit UUID '$(new_uuid)' (number UInt64) AS numbers(3)"
${CLICKHOUSE_CLIENT} --send_logs_level fatal --user "$user_a" --query "ATTACH TABLE ${db}.ok_readable UUID '$(new_uuid)' (number UInt64) AS numbers(assumeNotNull((SELECT count() FROM ${db}.readable)))"
${CLICKHOUSE_CLIENT} --send_logs_level fatal --user "$user_a" --query "ATTACH TABLE ${db}.ok_values UUID '$(new_uuid)' (s String) AS values('s String', (SELECT any(s) FROM ${db}.readable))"
${CLICKHOUSE_CLIENT} --user "$user_a" --query "SELECT count() FROM ${db}.ok_lit"
${CLICKHOUSE_CLIENT} --user "$user_a" --query "SELECT count() FROM ${db}.ok_readable"
${CLICKHOUSE_CLIENT} --user "$user_a" --query "SELECT * FROM ${db}.ok_values"

echo "--- the stored definitions load back ---"
${CLICKHOUSE_CLIENT} --query "DETACH TABLE ${db}.ok_readable PERMANENTLY"
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE ${db}.ok_readable"
${CLICKHOUSE_CLIENT} --query "DETACH TABLE ${db}.ok_values PERMANENTLY"
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE ${db}.ok_values"
${CLICKHOUSE_CLIENT} --user "$user_a" --query "SELECT count() FROM ${db}.ok_readable"
${CLICKHOUSE_CLIENT} --user "$user_a" --query "SELECT * FROM ${db}.ok_values"

# A local database, so that the table is built on this server from the values evaluated as $user_b; a Memory one, so
# that a restart never loads `ok_rp`, whose definition reads ${db}.secret, if the test stops before its DROP.
echo "--- the row policy of the creating user applies ---"
${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${db_local} ENGINE = Memory"
${CLICKHOUSE_CLIENT} --query "CREATE USER $user_b NOT IDENTIFIED"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${db}.secret TO $user_b"
${CLICKHOUSE_CLIENT} --query "GRANT CREATE TABLE ON ${db_local}.* TO $user_b"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${db_local}.ok_rp TO $user_b"
${CLICKHOUSE_CLIENT} --query "CREATE ROW POLICY p_06168 ON ${db}.secret USING name = 'alice' TO $user_b"
${CLICKHOUSE_CLIENT} --send_logs_level fatal --user "$user_b" --query "ATTACH TABLE ${db_local}.ok_rp (s String) AS values('s String', (SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM ${db}.secret ORDER BY name)))"
${CLICKHOUSE_CLIENT} --user "$user_b" --query "SELECT * FROM ${db_local}.ok_rp"
${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY p_06168 ON ${db}.secret"

${CLICKHOUSE_CLIENT} --query "DROP DATABASE ${db_local}"
${CLICKHOUSE_CLIENT} --query "DROP USER $user_a, $user_b"
