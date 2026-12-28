#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database

# `storage_endpoint` of `DataLakeCatalog('url', s3_collection)` replaces the `url` of the collection as the destination
# of its keys, so it is an override of `url`: refused if `url` is `NOT OVERRIDABLE`, as for the table engines and functions.
# The check is before the catalog is contacted, so it does not need a catalog.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

NC_LOCKED="test_datalake_s3_nc_locked_${CLICKHOUSE_DATABASE}"
NC_OPEN="test_datalake_s3_nc_open_${CLICKHOUSE_DATABASE}"
DB_NAME="${CLICKHOUSE_DATABASE}_datalake_locked_url"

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
trap cleanup EXIT

$CLIENT -q "CREATE NAMED COLLECTION ${NC_LOCKED} AS url = 'http://localhost:1/bucket/' NOT OVERRIDABLE, access_key_id = 'key', secret_access_key = 'secret'"
$CLIENT -q "CREATE NAMED COLLECTION ${NC_OPEN} AS url = 'http://localhost:1/bucket/' OVERRIDABLE, access_key_id = 'key', secret_access_key = 'secret'"

# Full-definition `ATTACH` checks the override without contacting the catalog.
function check_override()
{
    local error
    if error=$($CLIENT -q "ATTACH DATABASE ${DB_NAME} ENGINE = DataLakeCatalog('http://localhost:1/catalog', $1)
        SETTINGS catalog_type = 'rest', warehouse = 'demo', storage_endpoint = '$2'" 2>&1); then
        $CLIENT -q "DROP DATABASE ${DB_NAME}"
        echo "allowed"
    elif [[ "$error" == *"BAD_ARGUMENTS"* && "$error" == *"Override not allowed for 'url'"* ]]; then
        echo "refused"
    else
        echo "$error"
        return 1
    fi
}

echo "A locked url, another storage_endpoint"
check_override "${NC_LOCKED}" "http://localhost:2/other/"

echo "A locked url, the same storage_endpoint"
check_override "${NC_LOCKED}" "http://localhost:1/bucket"

echo "An open url, another storage_endpoint"
check_override "${NC_OPEN}" "http://localhost:2/other/"
