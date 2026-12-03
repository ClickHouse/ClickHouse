#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A dictionary with the ClickHouse source of this server and without `user` and `password` reads the source
# as its SQL SECURITY clause says: nobody authenticates, like in the refresh of a materialized view.

db="${CLICKHOUSE_DATABASE}"
definer="definer_${db}"
creator="creator_${db}"
reader="reader_${db}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP DICTIONARY IF EXISTS ${db}.d_definer SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_who SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_none SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_creator SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_creator_implicit SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_settings SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_settings_changed SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_settings_clamped SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_bad SYNC;
        DROP USER IF EXISTS ${definer}, ${creator}, ${reader};
    "
}

trap cleanup EXIT
cleanup

# The definers are released when their dictionaries are dropped, so the dictionaries are dropped with SYNC.

# Prints the name of the error, or the output of the query.
run()
{
    "$@" 2>&1 | grep -o -m1 -E 'ACCESS_DENIED|BAD_ARGUMENTS|HAVE_DEPENDENT_OBJECTS|NOT_IMPLEMENTED|SYNTAX_ERROR|UNKNOWN_USER' || "$@" 2>&1
}

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${db}.src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
    INSERT INTO ${db}.src VALUES (1, 'a');

    CREATE USER ${definer} SETTINGS max_execution_time = 77 MAX 100;
    CREATE USER ${creator};
    CREATE USER ${reader};
    GRANT SELECT ON ${db}.src TO ${definer};
    GRANT CREATE DICTIONARY, DROP DICTIONARY ON ${db}.* TO ${creator};
    GRANT SELECT ON ${db}.src TO ${creator};
"

echo "-- DEFINER = user"
${CLICKHOUSE_CLIENT} --query "
    CREATE DICTIONARY ${db}.d_definer (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(DIRECT())
    DEFINER = ${definer} SQL SECURITY DEFINER COMMENT 'c';

    CREATE DICTIONARY ${db}.d_who (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(QUERY 'SELECT 1 AS k, currentUser() AS v')) LAYOUT(DIRECT())
    DEFINER = ${definer};
"
${CLICKHOUSE_CLIENT} --query "SHOW CREATE DICTIONARY ${db}.d_definer"
${CLICKHOUSE_CLIENT} --query "
    SELECT name, definer FROM system.tables
    WHERE database = currentDatabase() AND name IN ('d_definer', 'd_who') ORDER BY name;
    SELECT dictGet('${db}.d_definer', 'v', toUInt64(1)), dictGet('${db}.d_who', 'v', toUInt64(1));
"

echo "-- a reader needs only dictGet"
${CLICKHOUSE_CLIENT} --query "GRANT dictGet ON ${db}.d_definer TO ${reader}"
${CLICKHOUSE_CLIENT} --user "${reader}" --query "SELECT dictGet('${db}.d_definer', 'v', toUInt64(1))"
run ${CLICKHOUSE_CLIENT} --user "${reader}" --query "SELECT * FROM ${db}.src"

echo "-- the privileges of the definer are checked at every query"
${CLICKHOUSE_CLIENT} --query "REVOKE SELECT ON ${db}.src FROM ${definer}"
run ${CLICKHOUSE_CLIENT} --query "SELECT dictGet('${db}.d_definer', 'v', toUInt64(1))"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${db}.src TO ${definer}"
${CLICKHOUSE_CLIENT} --query "SELECT dictGet('${db}.d_definer', 'v', toUInt64(1))"

echo "-- the comment can be changed, the clause stays"
${CLICKHOUSE_CLIENT} --query "ALTER TABLE ${db}.d_definer MODIFY COMMENT 'changed'"
${CLICKHOUSE_CLIENT} --query "SHOW CREATE DICTIONARY ${db}.d_definer" | grep -E 'DEFINER|COMMENT'
${CLICKHOUSE_CLIENT} --query "SELECT dictGet('${db}.d_definer', 'v', toUInt64(1))"

echo "-- the clause is changed by CREATE OR REPLACE DICTIONARY only"
run ${CLICKHOUSE_CLIENT} --query "ALTER TABLE ${db}.d_definer MODIFY SQL SECURITY NONE"

echo "-- the clause is read from the stored definition"
${CLICKHOUSE_CLIENT} --query "DETACH DICTIONARY ${db}.d_definer"
${CLICKHOUSE_CLIENT} --query "ATTACH DICTIONARY ${db}.d_definer"
${CLICKHOUSE_CLIENT} --query "
    SELECT definer FROM system.tables WHERE database = currentDatabase() AND name = 'd_definer';
    SELECT dictGet('${db}.d_definer', 'v', toUInt64(1));
"

echo "-- the settings of the definer, then the settings of the dictionary within the constraints of the definer"
${CLICKHOUSE_CLIENT} --query "
    CREATE DICTIONARY ${db}.d_settings (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(QUERY 'SELECT 1 AS k, toString(getSetting(''max_execution_time'')) AS v')) LAYOUT(DIRECT())
    DEFINER = ${definer};

    CREATE DICTIONARY ${db}.d_settings_changed (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(QUERY 'SELECT 1 AS k, toString(getSetting(''max_execution_time'')) AS v')) LAYOUT(DIRECT())
    SETTINGS(max_execution_time = 50)
    DEFINER = ${definer};

    CREATE DICTIONARY ${db}.d_settings_clamped (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(QUERY 'SELECT 1 AS k, toString(getSetting(''max_execution_time'')) AS v')) LAYOUT(DIRECT())
    SETTINGS(max_execution_time = 500)
    DEFINER = ${definer};

    SELECT dictGet('${db}.d_settings', 'v', toUInt64(1)), dictGet('${db}.d_settings_changed', 'v', toUInt64(1)), dictGet('${db}.d_settings_clamped', 'v', toUInt64(1));
"

echo "-- the definer cannot be dropped"
run ${CLICKHOUSE_CLIENT} --query "DROP USER ${definer}"

echo "-- SQL SECURITY NONE"
${CLICKHOUSE_CLIENT} --query "
    CREATE DICTIONARY ${db}.d_none (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(QUERY 'SELECT k, v || currentUser() AS v FROM ${db}.src')) LAYOUT(DIRECT())
    SQL SECURITY NONE;
"
${CLICKHOUSE_CLIENT} --query "SHOW CREATE DICTIONARY ${db}.d_none" | grep -E 'DEFINER|SQL SECURITY'
${CLICKHOUSE_CLIENT} --query "SELECT dictGet('${db}.d_none', 'v', toUInt64(1))"

echo "-- a user without the privileges"
run ${CLICKHOUSE_CLIENT} --user "${creator}" --query "
    CREATE DICTIONARY ${db}.d_creator (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(DIRECT()) SQL SECURITY NONE"
run ${CLICKHOUSE_CLIENT} --user "${creator}" --query "
    CREATE DICTIONARY ${db}.d_creator (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(DIRECT()) DEFINER = ${definer}"

echo "-- DEFINER = CURRENT_USER"
${CLICKHOUSE_CLIENT} --user "${creator}" --query "
    CREATE DICTIONARY ${db}.d_creator (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(QUERY 'SELECT k, currentUser() AS v FROM ${db}.src')) LAYOUT(DIRECT()) DEFINER = CURRENT_USER;

    CREATE DICTIONARY ${db}.d_creator_implicit (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(QUERY 'SELECT k, currentUser() AS v FROM ${db}.src')) LAYOUT(DIRECT()) SQL SECURITY DEFINER;
"
${CLICKHOUSE_CLIENT} --query "
    SELECT name, definer FROM system.tables
    WHERE database = currentDatabase() AND name LIKE 'd_creator%' ORDER BY name;
    SELECT dictGet('${db}.d_creator', 'v', toUInt64(1)), dictGet('${db}.d_creator_implicit', 'v', toUInt64(1));
"
${CLICKHOUSE_CLIENT} --query "REVOKE SELECT ON ${db}.src FROM ${creator}"
run ${CLICKHOUSE_CLIENT} --query "SELECT dictGet('${db}.d_creator', 'v', toUInt64(1))"

echo "-- where the clause has no meaning"
create="CREATE DICTIONARY ${db}.d_bad (k UInt64, v String) PRIMARY KEY k"
run ${CLICKHOUSE_CLIENT} --query "${create} SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(DIRECT()) SQL SECURITY INVOKER"
run ${CLICKHOUSE_CLIENT} --query "${create} SOURCE(CLICKHOUSE(TABLE 'src' USER '${definer}')) LAYOUT(DIRECT()) SQL SECURITY NONE"
run ${CLICKHOUSE_CLIENT} --query "${create} SOURCE(CLICKHOUSE(TABLE 'src' PASSWORD '')) LAYOUT(DIRECT()) DEFINER = ${definer}"
run ${CLICKHOUSE_CLIENT} --query "${create} SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0) SQL SECURITY NONE"
run ${CLICKHOUSE_CLIENT} --query "${create} SOURCE(CLICKHOUSE(TABLE 'src')) DEFINER = ${definer} LAYOUT(DIRECT())"
run ${CLICKHOUSE_CLIENT} --query "${create} SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(DIRECT()) DEFINER = no_such_user_${db}"

echo "-- the clause in the formatted query and in its JSON form"
query="CREATE DICTIONARY d (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't')) LAYOUT(FLAT()) LIFETIME(0) DEFINER = u SQL SECURITY DEFINER COMMENT 'c'"
${CLICKHOUSE_FORMAT} --oneline --query "${query}"
${CLICKHOUSE_CLIENT} --query "SELECT formatQueryFromJSON(parseQueryToJSON(\$\$${query}\$\$))"

echo "-- the definer can be dropped after its dictionaries"
${CLICKHOUSE_CLIENT} --query "
    DROP DICTIONARY ${db}.d_definer SYNC;
    DROP DICTIONARY ${db}.d_who SYNC;
    DROP DICTIONARY ${db}.d_settings SYNC;
    DROP DICTIONARY ${db}.d_settings_changed SYNC;
    DROP DICTIONARY ${db}.d_settings_clamped SYNC;
    DROP USER ${definer};
    SELECT count() FROM system.users WHERE name = '${definer}';
"
