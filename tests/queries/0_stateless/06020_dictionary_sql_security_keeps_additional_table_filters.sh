#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `additional_table_filters` in the `SETTINGS` of a dictionary are a part of its definition, like the `WHERE`
# of its source: they apply to the queries of the source also when the dictionary has an SQL SECURITY clause.
# The context of such a query is built like the one of the body of a view, where the filters of the invoker are dropped.

db="${CLICKHOUSE_DATABASE}"
definer="definer_${db}"
restricted="restricted_${db}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP DICTIONARY IF EXISTS ${db}.d_plain SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_definer SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_current_user SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_none SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_restricted SYNC;
        DROP USER IF EXISTS ${definer}, ${restricted};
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
