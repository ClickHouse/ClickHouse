#!/usr/bin/env bash

# Verify that CHECK GRANT and WITH GRANT OPTION respect filtered source privileges (e.g. READ ON S3('s3://bucket/.*')).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
grantee="grantee_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}, ${grantee}"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -q "
    CREATE USER ${user};
    CREATE USER ${grantee};
    GRANT READ ON S3('s3://bucket/.*') TO ${user};
"

echo "--- filtered grant without grant option"
$CLICKHOUSE_CLIENT -q "EXECUTE AS ${user} CHECK GRANT READ ON S3('s3://bucket/.*')"
$CLICKHOUSE_CLIENT -q "EXECUTE AS ${user} CHECK GRANT READ ON S3('s3://other/.*')"
$CLICKHOUSE_CLIENT -q "EXECUTE AS ${user} CHECK GRANT READ ON S3"
$CLICKHOUSE_CLIENT -q "EXECUTE AS ${user} CHECK GRANT READ ON URL('s3://bucket/.*')"

$CLICKHOUSE_CLIENT -q "
    GRANT READ ON URL('http://127[.]0[.]0[.]1:8123/ping') TO ${user} WITH GRANT OPTION;
"

echo "--- filtered grant with grant option"
$CLICKHOUSE_CLIENT -q "EXECUTE AS ${user} CHECK GRANT READ ON URL('http://127[.]0[.]0[.]1:8123/ping')"
$CLICKHOUSE_CLIENT -q "EXECUTE AS ${user} CHECK GRANT READ ON URL"
$CLICKHOUSE_CLIENT --user "${user}" -q "GRANT READ ON URL('http://127[.]0[.]0[.]1:8123/ping') TO ${grantee}"
$CLICKHOUSE_CLIENT -q "EXECUTE AS ${grantee} CHECK GRANT READ ON URL('http://127[.]0[.]0[.]1:8123/ping')"

echo "--- after revoke"
$CLICKHOUSE_CLIENT -q "REVOKE READ ON S3('s3://bucket/.*') FROM ${user}"
$CLICKHOUSE_CLIENT -q "EXECUTE AS ${user} CHECK GRANT READ ON S3('s3://bucket/.*')"
