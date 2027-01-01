#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Prints the text of the error without the scope.
function error_message()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "$1" | sed -n 's/^.*DB::Exception: \(.*\) In scope .*$/\1/p'
}

error_message "SELECT q FROM (SELECT 1 AS q) AS b LEFT JOIN (SELECT 2 AS q) AS c ON b.q = c.q LEFT JOIN (SELECT 3 AS z) AS d ON b.q = d.z"
error_message "SELECT q FROM (SELECT 1 AS q) AS b, (SELECT 2 AS q) AS c, (SELECT 3 AS z) AS d"
error_message "SELECT 1 FROM (SELECT 1 AS q) AS b LEFT JOIN (SELECT 2 AS z) AS c USING (q)"
error_message "SELECT 1 FROM (SELECT 1 AS q) AS b ARRAY JOIN q AS x"
