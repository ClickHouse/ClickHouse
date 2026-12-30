#!/usr/bin/env bash

# `CHECK GRANT` tells if a privilege is granted. The settings that restrict the session do not change the answer.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -q "
    CREATE USER ${user} SETTINGS allow_introspection_functions = 0;
    GRANT ALL ON *.* TO ${user};
"

function check()
{
    echo -n "${*//${db}/db}: "
    $CLICKHOUSE_CLIENT --user "${user}" "${@:2}" -q "CHECK GRANT $1"
}

echo "--- granted"
check "ALL ON *.*"
check "INTROSPECTION ON *.*"
check "ALL ON ${db}.*"
check "ALL ON *"
check "CREATE TABLE ON ${db}.*" --allow_ddl 0
check "INSERT ON ${db}.*" --readonly 1

echo "--- as another user"
$CLICKHOUSE_CLIENT --allow_introspection_functions 0 -q "EXECUTE AS ${user} CHECK GRANT ALL ON *.*"

echo "--- one privilege is revoked"
queries=""
for privilege in "READ ON S3" "TABLE ENGINE ON *" "NAMED COLLECTION ON *" "SET DEFINER ON *" "CREATE USER ON *" "INTROSPECTION ON *.*" "SELECT ON ${db}.t"
do
    queries+="
        REVOKE ${privilege} FROM ${user};
        EXECUTE AS ${user} CHECK GRANT ALL ON *.*;
        GRANT ALL ON *.* TO ${user};"
done
$CLICKHOUSE_CLIENT --allow_introspection_functions 0 -q "${queries}"

echo "--- and granted again"
$CLICKHOUSE_CLIENT --allow_introspection_functions 0 -q "EXECUTE AS ${user} CHECK GRANT ALL ON *.*"
