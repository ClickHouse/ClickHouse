#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires Azure

# https://github.com/ClickHouse/ClickHouse/issues/142724
# A scheme-only Azure account URL with an empty container has no '/' after the authority in the access check URI.
# The check must refuse it for the grant on the whole source instead of crashing the server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_06226_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
${CLICKHOUSE_CLIENT} --multiquery -q "
CREATE USER $user;
GRANT CREATE TEMPORARY TABLE ON *.* TO $user;
"

for url in 'http://' 'https://'; do
    ${CLICKHOUSE_CLIENT} --user "$user" -q "SELECT * FROM azureBlobStorage('$url', '', 'a.csv', 'CSV', 'auto', 'x UInt8')" 2>&1 \
        | grep -o -m1 -F "necessary to have the grant READ ON AZURE"
done

${CLICKHOUSE_CLIENT} -q "SELECT 1"
