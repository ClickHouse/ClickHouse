#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database

# `DataLakeCatalog('url', s3_collection)` sends the keys of the collection to the endpoint of the database,
# so `CREATE DATABASE` and a user `ATTACH DATABASE` need the access to the secrets of the collection,
# the same as reading them. The check is before the catalog is contacted, so it does not need a catalog.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

NC_NAME="test_datalake_s3_access_nc_${CLICKHOUSE_DATABASE}"
DB_NAME="${CLICKHOUSE_DATABASE}_datalake_access"
USER_NAME="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
NO_GRANT_USER_NAME="user_no_grant_${CLICKHOUSE_TEST_UNIQUE_NAME}"

# ast_fuzzer_runs = 0: the stress profile enables the server-side AST fuzzer, which can clone a statement
# that works with the named collection.
CLIENT="$CLICKHOUSE_CLIENT --ast_fuzzer_runs 0 --allow_database_iceberg 1"

function cleanup()
{
    $CLIENT -q "DROP DATABASE IF EXISTS ${DB_NAME}"
    $CLIENT -q "DROP USER IF EXISTS ${USER_NAME}"
    $CLIENT -q "DROP USER IF EXISTS ${NO_GRANT_USER_NAME}"
    $CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${NC_NAME}"
}

cleanup
trap cleanup EXIT

$CLIENT -q "CREATE NAMED COLLECTION ${NC_NAME} AS access_key_id = 'key', secret_access_key = 'secret'"
$CLIENT -q "CREATE USER ${USER_NAME}"
$CLIENT -q "GRANT CREATE DATABASE ON ${DB_NAME}.* TO ${USER_NAME}"
# Database engines are covered by `TABLE ENGINE ON *`.
$CLIENT -q "GRANT TABLE ENGINE ON * TO ${USER_NAME}"
$CLIENT -q "GRANT NAMED COLLECTION ON ${NC_NAME} TO ${USER_NAME}"
$CLIENT -q "CREATE USER ${NO_GRANT_USER_NAME}"
$CLIENT -q "GRANT CREATE DATABASE ON ${DB_NAME}.* TO ${NO_GRANT_USER_NAME}"
$CLIENT -q "GRANT TABLE ENGINE ON * TO ${NO_GRANT_USER_NAME}"

DEFINITION="ENGINE = DataLakeCatalog('http://localhost:1/catalog', ${NC_NAME}) SETTINGS catalog_type = 'rest', warehouse = 'demo'"

# Prints OK if the query `$2` of the user `$1` is denied, and the error names the missing grant `$3`.
# `grant NAMED COLLECTION ON` is not a part of `grant SHOW NAMED COLLECTIONS SECRETS ON`, so the checks tell the two apart.
function check_denied()
{
    local error
    if error=$($CLIENT --user "$1" -q "$2 ${DB_NAME} ${DEFINITION}" 2>&1); then
        echo "Unexpected success: $2"
        return 1
    fi
    if [[ "$error" != *"ACCESS_DENIED"* || "$error" != *"$3"* ]]; then
        echo "$error"
        return 1
    fi
    echo "OK"
}

echo "No access to the collection: CREATE DATABASE"
check_denied "${NO_GRANT_USER_NAME}" "CREATE DATABASE" "grant NAMED COLLECTION ON"

echo "No access to the collection: ATTACH DATABASE"
check_denied "${NO_GRANT_USER_NAME}" "ATTACH DATABASE" "grant NAMED COLLECTION ON"

echo "Only the access to the collection: CREATE DATABASE"
check_denied "${USER_NAME}" "CREATE DATABASE" "grant SHOW NAMED COLLECTIONS SECRETS ON"

# Even an explicitly overridable destination does not grant access to the collection's secrets.
$CLIENT -q "ALTER NAMED COLLECTION ${NC_NAME} SET url = 'http://localhost:1/bucket/' OVERRIDABLE"
DEFINITION+=", storage_endpoint = 'http://localhost:2/other/'"

echo "Only the access to the collection: ATTACH DATABASE"
check_denied "${USER_NAME}" "ATTACH DATABASE" "grant SHOW NAMED COLLECTIONS SECRETS ON"

# A full-definition `ATTACH` checks both grants and defers the connection to the catalog.
$CLIENT -q "GRANT SHOW NAMED COLLECTIONS SECRETS ON ${NC_NAME} TO ${USER_NAME}"

echo "The access to the collection and to its secrets"
$CLIENT --user "${USER_NAME}" -q "ATTACH DATABASE ${DB_NAME} ${DEFINITION}"
echo "OK"
