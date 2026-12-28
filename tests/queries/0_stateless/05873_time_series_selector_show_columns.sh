#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `timeSeriesSelector` parses the selector with the PromQL parser, which needs ANTLR4, disabled in the fast-test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `timeSeriesSelector` needs `SHOW COLUMNS` on the TimeSeries table, as `DESCRIBE TABLE` of that table does: the returned columns
# come from its definition. Without the grant, no error tells whether the table stores native histograms.

username="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -m --query "
    DROP USER IF EXISTS ${username};
    SET enable_time_series_table = 1;
    CREATE TABLE ts ENGINE = TimeSeries;
    CREATE TABLE ts_v11 ENGINE = TimeSeries SETTINGS version = 11;
    CREATE USER ${username} NOT IDENTIFIED;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${username};
    GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.ts TO ${username};
    GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.ts_v11 TO ${username};
"

function as_user()
{
    echo "$1"
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "${username}" --query "$1" 2>&1)
    if grep -q ACCESS_DENIED <<< "${output}"
    then
        echo ACCESS_DENIED
    else
        echo "${output}"
    fi
}

# The structure depends on the version of the TimeSeries table, so it is compared with the owner's instead of printed.
function same_as_owner()
{
    echo "$1"
    local expected actual
    expected=$(${CLICKHOUSE_CLIENT} --query "$1" 2>&1)
    actual=$(${CLICKHOUSE_CLIENT} --user "${username}" --query "$1" 2>&1)
    if [ -n "${expected}" ] && [ "${expected}" = "${actual}" ]
    then
        echo "same as for the owner"
    else
        echo "${actual}"
    fi
}

echo "--- SHOW TABLES"
as_user "DESCRIBE TABLE timeSeriesSelector(ts, 'up', min_time = 0, max_time = 1, return_columns = 'samples')"
# The owner gets BAD_ARGUMENTS here: a table of version 11 stores no histograms.
as_user "DESCRIBE TABLE timeSeriesSelector(ts_v11, 'up', min_time = 0, max_time = 1, return_columns = 'histograms')"

# A missing table must look the same as an existing one without access.
echo "--- missing table"
as_user "DESCRIBE TABLE timeSeriesSelector(no_such_table, 'up', min_time = 0, max_time = 1, return_columns = 'histograms')"

echo "--- SHOW COLUMNS"
${CLICKHOUSE_CLIENT} --query "GRANT SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.ts TO ${username}"
# The selector reads the table, so it also asks for `SELECT`, which carries `SHOW COLUMNS`.
as_user "DESCRIBE TABLE timeSeriesSelector(ts, 'up', min_time = 0, max_time = 1, return_columns = 'histograms')"

echo "--- SELECT"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.ts TO ${username}"
same_as_owner "DESCRIBE TABLE timeSeriesSelector(ts, 'up', min_time = 0, max_time = 1, return_columns = 'histograms')"

${CLICKHOUSE_CLIENT} -m --query "
    DROP USER ${username};
    DROP TABLE ts;
    DROP TABLE ts_v11;
"
