#!/usr/bin/env bash
# Tags: no-darwin
# no-darwin: the file system is case-insensitive, and names that differ only in case need separate metadata files.
# Mixed-case database, access control and real-name logging with enable_case_insensitive_syntax.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
mixed_db="${db}_MyDb"
mixed_db_lower="${db}_mydb"
user_granted="user_granted_${db}"
user_denied="user_denied_${db}"

set_ci="SET enable_case_insensitive_syntax = 1;"

${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${mixed_db}"
${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${user_granted}, ${user_denied}"

${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${mixed_db}"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${mixed_db}.MixedTab (id UInt64) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "INSERT INTO ${mixed_db}.MixedTab VALUES (42)"

echo "-- mixed-case database, lower-case qualified"
${CLICKHOUSE_CLIENT} -q "${set_ci} SELECT id FROM ${mixed_db_lower}.mixedtab"

echo "-- mixed-case database, unqualified after USE"
${CLICKHOUSE_CLIENT} -q "${set_ci} USE ${mixed_db}; SELECT id FROM MIXEDTAB"

echo "-- with the setting off the lower-case database name is unknown"
${CLICKHOUSE_CLIENT} -q "SELECT id FROM ${mixed_db_lower}.mixedtab" 2>&1 | grep -o -m1 "UNKNOWN_DATABASE"

# Access control: a user granted on the real, mixed-case name reaches the table as a lower-case name.
${CLICKHOUSE_CLIENT} -q "CREATE USER ${user_granted} IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${user_denied} IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${mixed_db}.MixedTab TO ${user_granted}"

echo "-- granted user resolves the lower-case name"
${CLICKHOUSE_CLIENT} --user "${user_granted}" -q "${set_ci} SELECT id FROM ${mixed_db_lower}.mixedtab"

echo "-- user without the grant is denied"
${CLICKHOUSE_CLIENT} --user "${user_denied}" -q "${set_ci} SELECT id FROM ${mixed_db_lower}.mixedtab" 2>&1 | grep -o -m1 "ACCESS_DENIED"

# Ambiguity respects visibility: two tables differ only in case, the user sees one.
${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${mixed_db}.Twin (id UInt64) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${mixed_db}.TWIN (id UInt64) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "INSERT INTO ${mixed_db}.Twin VALUES (1)"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${mixed_db}.Twin TO ${user_granted}"

echo "-- only one twin visible: resolves without ambiguity"
${CLICKHOUSE_CLIENT} --user "${user_granted}" -q "${set_ci} SELECT count() FROM ${mixed_db_lower}.twin"

${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${mixed_db}.TWIN TO ${user_granted}"
echo "-- both twins visible: ambiguous"
${CLICKHOUSE_CLIENT} --user "${user_granted}" -q "${set_ci} SELECT count() FROM ${mixed_db_lower}.twin" 2>&1 | grep -o -m1 "AMBIGUOUS_IDENTIFIER"

# The real, stored name reaches system.query_log, not the lower-cased identifier.
query_id="ci_tables_${db}_$RANDOM"
${CLICKHOUSE_CLIENT} --query_id "${query_id}" -q "SELECT count() FROM ${mixed_db_lower}.mixedtab SETTINGS enable_case_insensitive_syntax = 1 FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
echo "-- real name in query_log.tables"
${CLICKHOUSE_CLIENT} -q "SELECT hasAll(tables, ['${mixed_db}.MixedTab']) FROM system.query_log WHERE current_database = currentDatabase() AND query_id = '${query_id}' AND type = 'QueryFinish'"

# The body of a SQL user defined function is text expanded into the query: lower-cased, as the query is.
# Functions are global, hence the names.
fn_in="in_mixed_${db}"
fn_in_both="in_both_${db}"
fn_args="two_args_${db}"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${mixed_db}.Src (Id UInt32, id UInt32, Val UInt32) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "INSERT INTO ${mixed_db}.Src VALUES (3, 30, 7)"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${mixed_db}.Plain (Id UInt32, Val UInt32) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "INSERT INTO ${mixed_db}.Plain VALUES (3, 7)"
${CLICKHOUSE_CLIENT} -q "CREATE FUNCTION ${fn_in} AS (x) -> x IN (SELECT Id FROM ${mixed_db}.Plain)"
${CLICKHOUSE_CLIENT} -q "CREATE FUNCTION ${fn_in_both} AS (x) -> x IN (SELECT Id FROM ${mixed_db}.Src)"
${CLICKHOUSE_CLIENT} -q "CREATE FUNCTION ${fn_args} AS (X, x) -> X * 10 + x"

echo "-- SQL function body is lower-cased: the body's 'Id' is the column 'Id'"
${CLICKHOUSE_CLIENT} -q "${set_ci} SELECT ${fn_in}(3), ${fn_in}(30)"
echo "-- and is ambiguous over a table with the columns 'Id' and 'id'"
${CLICKHOUSE_CLIENT} -q "${set_ci} SELECT ${fn_in_both}(3), ${fn_in_both}(30)" 2>&1 | grep -o -m1 "AMBIGUOUS_IDENTIFIER"
echo "-- SQL function parameters that differ only in case collide once the body is lower-cased"
${CLICKHOUSE_CLIENT} -q "${set_ci} SELECT ${fn_args}(1, 2)" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"
echo "-- a call argument is query text: resolved in the query ignoring case"
${CLICKHOUSE_CLIENT} -q "${set_ci} SELECT ${fn_in}(Val - 4) FROM ${mixed_db_lower}.src"
${CLICKHOUSE_CLIENT} -q "${set_ci} SELECT ${fn_in}(val - 3) FROM ${mixed_db_lower}.src"

# A column-level grant on the real name is reached ignoring case by a lower-case identifier.
${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${mixed_db}.Grants (Allowed UInt32, Denied UInt32) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "INSERT INTO ${mixed_db}.Grants VALUES (1, 2)"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT(Allowed) ON ${mixed_db}.Grants TO ${user_granted}"
echo "-- column grant: the granted column resolves ignoring case"
${CLICKHOUSE_CLIENT} --user "${user_granted}" -q "${set_ci} SELECT allowed FROM ${mixed_db_lower}.grants"
echo "-- column grant: a non-granted column is denied"
${CLICKHOUSE_CLIENT} --user "${user_granted}" -q "${set_ci} SELECT denied FROM ${mixed_db_lower}.grants" 2>&1 | grep -o -m1 "ACCESS_DENIED"

# A table without a grant, found exactly, hides a granted sibling that differs only in case.
${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${mixed_db}.hidden (x UInt8) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${mixed_db}.Hidden (x UInt8) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${mixed_db}.Hidden TO ${user_granted}"
echo "-- the exact lower-case table (no grant) hides the granted mixed-case sibling"
${CLICKHOUSE_CLIENT} --user "${user_granted}" -q "${set_ci} SELECT count() FROM ${mixed_db_lower}.hidden" 2>&1 | grep -o -m1 "ACCESS_DENIED"

echo "-- SQL SECURITY DEFINER view body is read as written; the view resolves ignoring case"
${CLICKHOUSE_CLIENT} -q "CREATE VIEW ${mixed_db}.DefView DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT Id FROM ${mixed_db}.Src"
${CLICKHOUSE_CLIENT} -q "${set_ci} SELECT id FROM ${mixed_db_lower}.defview"

# USE stays case-sensitive: a mixed-case database is not reached by its lower-case name.
echo "-- USE does not match a database ignoring case"
${CLICKHOUSE_CLIENT} -q "${set_ci} USE ${mixed_db_lower}" 2>&1 | grep -o -m1 "UNKNOWN_DATABASE"

# Two mixed-case sibling databases that both hold the table make the lower-case name ambiguous.
mixed_db2="${db}_MYDB"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${mixed_db2}"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${mixed_db2}"
echo "-- database-level ambiguity: two databases differ only in case and both hold the table"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${mixed_db2}.MixedTab (id UInt64) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "${set_ci} SELECT count() FROM ${mixed_db_lower}.mixedtab" 2>&1 | grep -o -m1 "AMBIGUOUS_IDENTIFIER"

# A query over a Distributed table sends the real table name to the shard (is_initial_query = 0).
${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${mixed_db}.Dist AS ${mixed_db}.MixedTab ENGINE = Distributed('test_cluster_two_shards', '${mixed_db}', 'MixedTab')"
# The shard applies the setting too, so while the sibling database that differs only in case still exists, the
# real database name is ambiguous ignoring case on the shard. A name clash on a shard is an accepted limitation.
echo "-- with a sibling database that differs only in case, the shard read is ambiguous (accepted limitation)"
${CLICKHOUSE_CLIENT} -q "${set_ci} SET prefer_localhost_replica = 0; SELECT count() FROM ${mixed_db}.Dist" 2>&1 | grep -o -m1 "AMBIGUOUS_IDENTIFIER"
# Drop the sibling so the real name is unambiguous again, then repeat the read to check the shard query text.
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${mixed_db2}"
shard_qid="ci_shard_${db}_$RANDOM"
${CLICKHOUSE_CLIENT} --query_id "${shard_qid}" -q "${set_ci} SET prefer_localhost_replica = 0; SELECT count() FROM ${mixed_db}.Dist FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
echo "-- the shard query text carries the real table name, not the lower-cased one"
${CLICKHOUSE_CLIENT} -q "SELECT countIf(position(query, 'MixedTab') > 0) > 0, countIf(position(query, 'mixedtab') > 0) FROM system.query_log WHERE initial_query_id = '${shard_qid}' AND is_initial_query = 0 AND type = 'QueryFinish'"

# system.query_log.columns holds the real column name reached ignoring case.
col_qid="ci_cols_${db}_$RANDOM"
${CLICKHOUSE_CLIENT} --query_id "${col_qid}" -q "${set_ci} SELECT val FROM ${mixed_db_lower}.src FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
echo "-- real column name in query_log.columns"
${CLICKHOUSE_CLIENT} -q "SELECT countIf(has(columns, '${mixed_db}.Src.Val')) > 0 FROM system.query_log WHERE current_database = currentDatabase() AND query_id = '${col_qid}' AND type = 'QueryFinish'"

# The table list of an external database (isExternal) is not scanned ignoring case.
fs_root="${USER_FILES_PATH}/ci_${db}"
rm -rf "${fs_root}"
mkdir -p "${fs_root}"
printf '1\tx\n' > "${fs_root}/lower.tsv"
printf '2\ty\n' > "${fs_root}/Mixed.tsv"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${db}_fs"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${db}_fs ENGINE = Filesystem('${fs_root}')"
echo "-- lower-case file resolves, a mixed-case file is not reachable (external db is not scanned)"
${CLICKHOUSE_CLIENT} -q "${set_ci} SELECT c1 FROM ${db}_fs.\`lower.tsv\`"
${CLICKHOUSE_CLIENT} -q "${set_ci} SELECT c1 FROM ${db}_fs.\`Mixed.tsv\`" 2>&1 | grep -o -m1 "UNKNOWN_TABLE"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${db}_fs"
rm -rf "${fs_root}"

# An empty lower-case database, found exactly, hides a mixed-case sibling that holds the table.
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${mixed_db_lower}"
echo "-- the exact lower-case database (empty) hides the mixed-case sibling that holds the table"
${CLICKHOUSE_CLIENT} -q "${set_ci} SELECT count() FROM ${mixed_db_lower}.mixedtab" 2>&1 | grep -o -m1 "UNKNOWN_TABLE"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${mixed_db_lower}"

${CLICKHOUSE_CLIENT} -q "DROP FUNCTION ${fn_in}"
${CLICKHOUSE_CLIENT} -q "DROP FUNCTION ${fn_in_both}"
${CLICKHOUSE_CLIENT} -q "DROP FUNCTION ${fn_args}"
${CLICKHOUSE_CLIENT} -q "DROP USER ${user_granted}, ${user_denied}"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${mixed_db}"
