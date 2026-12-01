#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database

# `storage_endpoint` of `DataLakeCatalog('url', s3_collection)` replaces the `url` of the collection as the destination
# of its keys, so it is an override of `url`: refused if `url` is `NOT OVERRIDABLE`, as for the table engines and functions.
# The check is before the catalog is contacted, so it does not need a catalog.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

NC_LOCKED="test_datalake_s3_nc_locked_${CLICKHOUSE_DATABASE}"
NC_OPEN="test_datalake_s3_nc_open_${CLICKHOUSE_DATABASE}"
DB_NAME="${CLICKHOUSE_DATABASE}_datalake"

# ast_fuzzer_runs = 0: the stress profile enables the server-side AST fuzzer, which can clone a statement
# that works with the named collection.
CLIENT="$CLICKHOUSE_CLIENT --ast_fuzzer_runs 0 --allow_database_iceberg 1"

function cleanup()
{
    $CLIENT -q "DROP DATABASE IF EXISTS ${DB_NAME}"
    $CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${NC_LOCKED}"
    $CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${NC_OPEN}"
}

cleanup

$CLIENT -q "CREATE NAMED COLLECTION ${NC_LOCKED} AS url = 'http://localhost:1/bucket/' NOT OVERRIDABLE, access_key_id = 'key', secret_access_key = 'secret'"
$CLIENT -q "CREATE NAMED COLLECTION ${NC_OPEN} AS url = 'http://localhost:1/bucket/', access_key_id = 'key', secret_access_key = 'secret'"

# Prints OK if `CREATE DATABASE` with the collection `$1` and the `storage_endpoint` `$2` is refused because the `url` cannot be overridden.
# The catalog is not reachable, so a query that passes the check is either created or fails for that reason.
function check_refused()
{
    local error
    error=$($CLIENT -q "CREATE DATABASE ${DB_NAME} ENGINE = DataLakeCatalog('http://localhost:1/catalog', $1)
        SETTINGS catalog_type = 'rest', warehouse = 'demo', storage_endpoint = '$2'" 2>&1)
    $CLIENT -q "DROP DATABASE IF EXISTS ${DB_NAME}"
    if [[ "$error" == *"BAD_ARGUMENTS"* && "$error" == *"Override not allowed for 'url'"* ]]; then echo "refused"; else echo "allowed"; fi
}

echo "A locked url, another storage_endpoint"
check_refused "${NC_LOCKED}" "http://localhost:2/other/"

echo "A locked url, the same storage_endpoint"
check_refused "${NC_LOCKED}" "http://localhost:1/bucket"

echo "An open url, another storage_endpoint"
check_refused "${NC_OPEN}" "http://localhost:2/other/"

cleanup
