#!/usr/bin/env bash
# Mixed-case database, access control and real-name logging with enable_case_insensitive_identifiers.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
mixed_db="${db}_MyDb"
mixed_db_lower="${db}_mydb"
user_granted="user_granted_${db}"
user_denied="user_denied_${db}"

set_ci="SET enable_case_insensitive_identifiers = 1;"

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
${CLICKHOUSE_CLIENT} --query_id "${query_id}" -q "SELECT count() FROM ${mixed_db_lower}.mixedtab SETTINGS enable_case_insensitive_identifiers = 1 FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS"
echo "-- real name in query_log.tables"
${CLICKHOUSE_CLIENT} -q "SELECT hasAll(tables, ['${mixed_db}.MixedTab']) FROM system.query_log WHERE query_id = '${query_id}' AND type = 'QueryFinish'"

${CLICKHOUSE_CLIENT} -q "DROP USER ${user_granted}, ${user_denied}"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${mixed_db}"
