#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `additional_table_filters` in the `SETTINGS` of a dictionary are a part of its definition, like the `WHERE`
# of its source: they apply to the queries of the source also when the dictionary has an SQL SECURITY clause.
# The context of such a query is built like the one of the body of a view, where the filters of the invoker are dropped.
# The same holds for the `additional_result_filter` of a dictionary (the `r_*` dictionaries below).

db="${CLICKHOUSE_DATABASE}"
definer="definer_${db}"
restricted="restricted_${db}"
restricted_result="restricted_result_${db}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP DICTIONARY IF EXISTS ${db}.d_plain SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_definer SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_current_user SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_none SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_restricted SYNC;
        DROP DICTIONARY IF EXISTS ${db}.r_plain SYNC;
        DROP DICTIONARY IF EXISTS ${db}.r_definer SYNC;
        DROP DICTIONARY IF EXISTS ${db}.r_current_user SYNC;
        DROP DICTIONARY IF EXISTS ${db}.r_none SYNC;
        DROP DICTIONARY IF EXISTS ${db}.r_restricted SYNC;
        DROP USER IF EXISTS ${definer}, ${restricted};
        DROP USER IF EXISTS ${restricted_result};
    "
}

trap cleanup EXIT
cleanup

# The definers are released when their dictionaries are dropped, so the dictionaries are dropped with SYNC.

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${db}.src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
    INSERT INTO ${db}.src VALUES (1, 'kept'), (2, 'filtered');

    CREATE USER ${definer};
    CREATE USER ${restricted} SETTINGS additional_table_filters CONST;
    GRANT SELECT ON ${db}.src TO ${definer}, ${restricted};
    CREATE USER ${restricted_result} SETTINGS additional_result_filter CONST;
    GRANT SELECT ON ${db}.src TO ${restricted_result};
"

definition="(k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src' DB '${db}')) LAYOUT(FLAT()) LIFETIME(0)
    SETTINGS(additional_table_filters = '{\\'${db}.src\\': \\'k = 1\\'}')"

${CLICKHOUSE_CLIENT} --query "
    CREATE DICTIONARY ${db}.d_plain ${definition};
    CREATE DICTIONARY ${db}.d_definer ${definition} DEFINER = ${definer} SQL SECURITY DEFINER;
    CREATE DICTIONARY ${db}.d_current_user ${definition} DEFINER = CURRENT_USER SQL SECURITY DEFINER;
    CREATE DICTIONARY ${db}.d_none ${definition} SQL SECURITY NONE;
    CREATE DICTIONARY ${db}.d_restricted ${definition} DEFINER = ${restricted} SQL SECURITY DEFINER;
"

for dictionary in d_plain d_definer d_current_user d_none
do
    ${CLICKHOUSE_CLIENT} --query "SELECT '${dictionary}', groupArray(k) FROM (SELECT k FROM ${db}.${dictionary} ORDER BY k)"
done

# A definer who is not allowed to change the setting: the dictionary is not loaded without its filters.
${CLICKHOUSE_CLIENT} --query "SELECT k FROM ${db}.d_restricted ORDER BY k" 2>&1 \
    | grep -o -m1 "SETTING_CONSTRAINT_VIOLATION" | sed 's/^/d_restricted\t/'

# The same for `additional_result_filter`.
result_definition="(k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src' DB '${db}')) LAYOUT(FLAT()) LIFETIME(0)
    SETTINGS(additional_result_filter = 'k = 1')"

${CLICKHOUSE_CLIENT} --query "
    CREATE DICTIONARY ${db}.r_plain ${result_definition};
    CREATE DICTIONARY ${db}.r_definer ${result_definition} DEFINER = ${definer} SQL SECURITY DEFINER;
    CREATE DICTIONARY ${db}.r_current_user ${result_definition} DEFINER = CURRENT_USER SQL SECURITY DEFINER;
    CREATE DICTIONARY ${db}.r_none ${result_definition} SQL SECURITY NONE;
    CREATE DICTIONARY ${db}.r_restricted ${result_definition} DEFINER = ${restricted_result} SQL SECURITY DEFINER;
"

for dictionary in r_plain r_definer r_current_user r_none
do
    ${CLICKHOUSE_CLIENT} --query "SELECT '${dictionary}', groupArray(k) FROM (SELECT k FROM ${db}.${dictionary} ORDER BY k)"
done

${CLICKHOUSE_CLIENT} --query "SELECT k FROM ${db}.r_restricted ORDER BY k" 2>&1 \
    | grep -o -m1 "SETTING_CONSTRAINT_VIOLATION" | sed 's/^/r_restricted\t/'
