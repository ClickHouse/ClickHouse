#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `prometheusQuery` parses the query with the PromQL parser, which needs ANTLR4, disabled in the fast-test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `prometheusQuery` and `prometheusQueryRange` need `SHOW COLUMNS` on the TimeSeries table, as `DESCRIBE TABLE` of that table does:
# the result columns follow its definition. Without the grant, no result tells whether the table stores native histograms.

username="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -m --query "
    DROP USER IF EXISTS ${username};
    SET enable_time_series_table = 1;
    CREATE TABLE ts ENGINE = TimeSeries;
    CREATE USER ${username} NOT IDENTIFIED;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${username};
    GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.ts TO ${username};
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
as_user "DESCRIBE TABLE prometheusQuery(ts, 'up', time = 0)"
as_user "DESCRIBE TABLE prometheusQuery(ts, 'up', start_time = 0, end_time = 60, step = 15)"
# The query reads no samples, but its result columns still follow the table.
as_user "SELECT * FROM prometheusQuery(ts, 'vector(1)', time = 0)"

# A missing table must look the same as an existing one without access.
echo "--- missing table"
as_user "DESCRIBE TABLE prometheusQuery(no_such_table, 'up', time = 0)"

echo "--- SHOW COLUMNS"
${CLICKHOUSE_CLIENT} --query "GRANT SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.ts TO ${username}"
same_as_owner "DESCRIBE TABLE prometheusQuery(ts, 'up', time = 0)"
same_as_owner "DESCRIBE TABLE prometheusQuery(ts, 'up', start_time = 0, end_time = 60, step = 15)"

${CLICKHOUSE_CLIENT} -m --query "
    DROP USER ${username};
    DROP TABLE ts;
"
