#!/usr/bin/env bash

# Tests for column-level SELECT grants on ALIAS columns.
#
# 1. Reading an ALIAS column requires the SELECT grant on it and on the columns its expression
#    reads, transitively, in SELECT, WHERE and additional_table_filters, and through a Merge table
#    whose child defines the column as ALIAS.
# 2. SELECT count() with a grant on only an ALIAS column must work and not throw a
#    "No available columns" LOGICAL_ERROR (https://github.com/ClickHouse/ClickHouse/issues/31912):
#    a trivial query needs a grant on any one column.
# 3. A DEFAULT column is stored, so it needs only its own grant.
# 4. A child row policy over an ALIAS column is not checked against the user's grants.
# 5. The statements that read an ALIAS column to change the table require the same grants.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER="user_${CLICKHOUSE_DATABASE}"
USER2="user2_${CLICKHOUSE_DATABASE}"
USER3="user3_${CLICKHOUSE_DATABASE}"
USER4="user4_${CLICKHOUSE_DATABASE}"
POLICY="policy_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${USER}, ${USER2}, ${USER3}, ${USER4}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE test_alias (str String, sub_str String ALIAS substring(str, 1, 3)) ENGINE = Memory"
${CLICKHOUSE_CLIENT} --query "INSERT INTO test_alias(str) VALUES ('0123456')"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE test_alias_merge (sub_str String) ENGINE = Merge(currentDatabase(), '^test_alias$')"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${USER}"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(sub_str) ON ${CLICKHOUSE_DATABASE}.test_alias TO ${USER}"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.test_alias_merge TO ${USER}"

run_as() { ${CLICKHOUSE_CLIENT} --user "$1" --query "$2"; }
denied_as() { ${CLICKHOUSE_CLIENT} --user "$1" --query "$2" 2>&1 | grep -o 'ACCESS_DENIED' | head -1; }
run() { run_as "${USER}" "$1"; }
denied() { denied_as "${USER}" "$1"; }

FILTER="additional_table_filters = {'test_alias': 'sub_str = ''012'''}"

echo "-- read alias column"
denied "SELECT sub_str FROM test_alias"
echo "-- read alias column with always-false WHERE"
denied "SELECT sub_str FROM test_alias WHERE 1 = 0"
echo "-- read alias column with always-true WHERE"
denied "SELECT sub_str FROM test_alias WHERE 1 = 1"
echo "-- read alias column with WHERE on the alias itself"
denied "SELECT sub_str FROM test_alias WHERE sub_str = '012'"
echo "-- alias column in additional_table_filters"
denied "SELECT count() FROM test_alias SETTINGS ${FILTER}"
echo "-- count() with a grant on only the alias column"
run "SELECT count() FROM test_alias"
echo "-- count() with always-false WHERE"
run "SELECT count() FROM test_alias WHERE 1 = 0"

echo "-- reading the underlying physical column directly is still denied"
denied "SELECT str FROM test_alias"
echo "-- referencing the physical column in WHERE is still denied"
denied "SELECT sub_str FROM test_alias WHERE str = '0123456'"

echo "-- Merge table over a child that defines the column as ALIAS"
denied "SELECT sub_str FROM test_alias_merge"
denied "SELECT max(sub_str) FROM test_alias_merge"

${CLICKHOUSE_CLIENT} --query "GRANT SELECT(str) ON ${CLICKHOUSE_DATABASE}.test_alias TO ${USER}"

echo "-- with the grant on the source column"
run "SELECT sub_str FROM test_alias"
run "SELECT sub_str FROM test_alias WHERE sub_str = '012'"
run "SELECT count() FROM test_alias SETTINGS ${FILTER}"
run "SELECT sub_str FROM test_alias_merge"
run "SELECT max(sub_str) FROM test_alias_merge"

echo "-- alias over an alias, a subcolumn in an alias, a subcolumn of an alias, a DEFAULT column"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE test_alias_nested
    (
        str String,
        t Tuple(x String),
        a1 String ALIAS upper(str),
        a2 String ALIAS concat(a1, '!'),
        tx String ALIAS t.x,
        ta Tuple(s String) ALIAS tuple(str),
        d String DEFAULT concat('d', str)
    ) ENGINE = Memory"
${CLICKHOUSE_CLIENT} --query "INSERT INTO test_alias_nested (str, t) VALUES ('abc', tuple('x1'))"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${USER2}"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(a1, a2, tx, ta, d) ON ${CLICKHOUSE_DATABASE}.test_alias_nested TO ${USER2}"
denied_as "${USER2}" "SELECT a2 FROM test_alias_nested"
denied_as "${USER2}" "SELECT tx FROM test_alias_nested"
denied_as "${USER2}" "SELECT ta.s FROM test_alias_nested"
run_as "${USER2}" "SELECT d FROM test_alias_nested"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(\`t.x\`) ON ${CLICKHOUSE_DATABASE}.test_alias_nested TO ${USER2}"
run_as "${USER2}" "SELECT tx FROM test_alias_nested"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(str) ON ${CLICKHOUSE_DATABASE}.test_alias_nested TO ${USER2}"
run_as "${USER2}" "SELECT a2 FROM test_alias_nested"
run_as "${USER2}" "SELECT ta.s FROM test_alias_nested"
echo "-- the inner alias of an alias over an alias needs its own grant"
${CLICKHOUSE_CLIENT} --query "REVOKE SELECT(a1) ON ${CLICKHOUSE_DATABASE}.test_alias_nested FROM ${USER2}"
denied_as "${USER2}" "SELECT a2 FROM test_alias_nested"

echo "-- a child row policy over an ALIAS column, read through a Merge table"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE test_alias_rp (n UInt8, str String, sub_str String ALIAS substring(str, 1, 3)) ENGINE = Memory"
${CLICKHOUSE_CLIENT} --query "INSERT INTO test_alias_rp (n, str) VALUES (1, '0123456'), (2, 'abcdefg')"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE test_alias_rp_merge (n UInt8) ENGINE = Merge(currentDatabase(), '^test_alias_rp$')"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${USER3}"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.test_alias_rp_merge TO ${USER3}"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(n) ON ${CLICKHOUSE_DATABASE}.test_alias_rp TO ${USER3}"
${CLICKHOUSE_CLIENT} --query "CREATE ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.test_alias_rp USING sub_str = '012' TO ${USER3}"
run_as "${USER3}" "SELECT n FROM test_alias_rp_merge"

echo "-- UPDATE, DELETE and column expressions that read an ALIAS column need the grants on its sources too"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE test_alias_alter (pub String, str String, a1 String ALIAS upper(str), a2 String ALIAS concat(a1, '!')) ENGINE = MergeTree ORDER BY ()"
${CLICKHOUSE_CLIENT} --query "INSERT INTO test_alias_alter (pub, str) VALUES ('p', 'abc')"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${USER4}"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(pub, a1, a2), ALTER UPDATE, ALTER DELETE, ALTER ADD COLUMN ON ${CLICKHOUSE_DATABASE}.test_alias_alter TO ${USER4}"
UPDATE_QUERY="ALTER TABLE test_alias_alter UPDATE pub = a2 WHERE 1 SETTINGS mutations_sync = 1"
denied_as "${USER4}" "${UPDATE_QUERY}"
denied_as "${USER4}" "DELETE FROM test_alias_alter WHERE a2 = 'x'"
denied_as "${USER4}" "ALTER TABLE test_alias_alter ADD COLUMN m String MATERIALIZED a2"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(str) ON ${CLICKHOUSE_DATABASE}.test_alias_alter TO ${USER4}"
run_as "${USER4}" "${UPDATE_QUERY}"
run_as "${USER4}" "SELECT pub FROM test_alias_alter"

${CLICKHOUSE_CLIENT} --query "DROP TABLE test_alias_alter"
${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.test_alias_rp"
${CLICKHOUSE_CLIENT} --query "DROP TABLE test_alias_rp_merge"
${CLICKHOUSE_CLIENT} --query "DROP TABLE test_alias_rp"
${CLICKHOUSE_CLIENT} --query "DROP TABLE test_alias_nested"
${CLICKHOUSE_CLIENT} --query "DROP TABLE test_alias_merge"
${CLICKHOUSE_CLIENT} --query "DROP TABLE test_alias"
${CLICKHOUSE_CLIENT} --query "DROP USER ${USER}, ${USER2}, ${USER3}, ${USER4}"
