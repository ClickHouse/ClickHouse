#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database

# `DataLakeCatalog('url', s3_collection)` checks the named collection when the database is created,
# before the catalog is contacted, so the checks do not need a catalog.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

NC_NAME="test_datalake_s3_nc_${CLICKHOUSE_DATABASE}"
DB_NAME="${CLICKHOUSE_DATABASE}_datalake"
OTHER_DB="${DB_NAME}_other"

# ast_fuzzer_runs = 0: the stress profile enables the server-side AST fuzzer, which can clone a statement
# that works with the named collection.
function create_collection()
{
    $CLICKHOUSE_CLIENT --ast_fuzzer_runs 0 -q "DROP NAMED COLLECTION IF EXISTS ${NC_NAME}"
    $CLICKHOUSE_CLIENT --ast_fuzzer_runs 0 -q "CREATE NAMED COLLECTION ${NC_NAME} AS $1"
}

# Prints OK if the error of `CREATE DATABASE` has the error code `$1` and mentions `$2`.
function check_create_database_error()
{
    local error
    error=$($CLICKHOUSE_CLIENT --ast_fuzzer_runs 0 --allow_database_iceberg 1 -q "
        CREATE DATABASE ${DB_NAME} ENGINE = DataLakeCatalog('http://localhost:1/catalog', ${NC_NAME})
        SETTINGS catalog_type = 'rest', warehouse = 'demo'${3:+, $3}" 2>&1)
    if [[ "$error" == *"$1"* && "$error" == *"$2"* ]]; then echo "OK"; else echo "FAIL: $error"; fi
}

function cleanup()
{
    $CLICKHOUSE_CLIENT --ast_fuzzer_runs 0 -m -q "
        DROP DATABASE IF EXISTS ${DB_NAME};
        DROP DATABASE IF EXISTS ${OTHER_DB};
        DROP NAMED COLLECTION IF EXISTS ${NC_NAME};"
}

trap cleanup EXIT
cleanup

echo "A collection that does not exist"
check_create_database_error "NAMED_COLLECTION_DOESNT_EXIST" "${NC_NAME}"

echo "A collection without the access key"
create_collection "url = 'http://localhost:1/bucket/'"
check_create_database_error "BAD_ARGUMENTS" "access_key_id"

echo "A collection with a role"
create_collection "access_key_id = 'key', secret_access_key = 'secret', role_arn = 'arn:aws:iam::123456789012:role/some_role'"
check_create_database_error "BAD_ARGUMENTS" "role_arn"

echo "A collection without signing"
create_collection "access_key_id = 'key', secret_access_key = 'secret', no_sign_request = 1"
check_create_database_error "BAD_ARGUMENTS" "no_sign_request"

echo "A collection with the environment credentials"
create_collection "access_key_id = 'key', secret_access_key = 'secret', use_environment_credentials = 1"
check_create_database_error "BAD_ARGUMENTS" "use_environment_credentials"

echo "An S3 named collection with a disk"
create_collection "access_key_id = 'key', secret_access_key = 'secret'"
check_create_database_error "BAD_ARGUMENTS" 'disk` setting cannot be combined' "disk = 'default'"

# Explicit BigLake credentials also authenticate data requests. Reject the conflict before parsing
# the service account key (otherwise INCORRECT_DATA) and on full ATTACH, which defers catalog access.
echo "An S3 named collection with BigLake"
$CLICKHOUSE_CLIENT --ast_fuzzer_runs 0 --allow_database_iceberg 1 -m -q "
    CREATE DATABASE ${DB_NAME} ENGINE = DataLakeCatalog('http://localhost:1/iceberg', ${NC_NAME})
        SETTINGS catalog_type = 'biglake', warehouse = 'gs://bucket', google_service_account_key = 'not a json'; -- { serverError BAD_ARGUMENTS }
    ATTACH DATABASE ${DB_NAME} ENGINE = DataLakeCatalog('http://localhost:1/iceberg', ${NC_NAME})
        SETTINGS catalog_type = 'biglake', warehouse = 'gs://bucket',
            google_adc_client_id = 'id', google_adc_client_secret = 'secret', google_adc_refresh_token = 'token'; -- { serverError BAD_ARGUMENTS }
    ATTACH DATABASE ${DB_NAME} ENGINE = DataLakeCatalog('http://localhost:1/iceberg', ${NC_NAME})
        SETTINGS catalog_type = 'biglake', warehouse = 'gs://bucket', google_adc_refresh_token = 'token'; -- { serverError BAD_ARGUMENTS }

    -- A project ID alone does not set credentials for the data files.
    ATTACH DATABASE ${DB_NAME} ENGINE = DataLakeCatalog('http://localhost:1/iceberg', ${NC_NAME})
        SETTINGS catalog_type = 'biglake', warehouse = 'gs://bucket', google_project_id = 'project';
    SELECT count() FROM system.databases WHERE name = '${DB_NAME}';
    DROP DATABASE ${DB_NAME} SYNC;

    ATTACH DATABASE ${DB_NAME} ENGINE = DataLakeCatalog('http://localhost:1/iceberg')
        SETTINGS catalog_type = 'biglake', warehouse = 'gs://bucket',
            google_adc_client_id = 'id', google_adc_client_secret = 'secret', google_adc_refresh_token = 'token';
    SELECT count() FROM system.databases WHERE name = '${DB_NAME}';
    DROP DATABASE ${DB_NAME} SYNC;
" || exit 1

echo "The database protects its collection before and after reattachment"
$CLICKHOUSE_CLIENT --ast_fuzzer_runs 0 --allow_database_iceberg 1 --check_named_collection_dependencies 1 -m -q "
    ATTACH DATABASE ${DB_NAME} ENGINE = DataLakeCatalog('http://localhost:1/catalog', ${NC_NAME})
        SETTINGS catalog_type = 'rest', warehouse = 'demo';
    DROP NAMED COLLECTION ${NC_NAME}; -- { serverError NAMED_COLLECTION_IS_USED }
    DETACH DATABASE ${DB_NAME};
    ATTACH DATABASE ${DB_NAME};
    DROP NAMED COLLECTION ${NC_NAME}; -- { serverError NAMED_COLLECTION_IS_USED }
    SET check_named_collection_dependencies = 0;
    DROP NAMED COLLECTION ${NC_NAME};
    CREATE NAMED COLLECTION ${NC_NAME} AS access_key_id = 'new_key', secret_access_key = 'new_secret';
    SET check_named_collection_dependencies = 1;
    DROP NAMED COLLECTION ${NC_NAME}; -- { serverError NAMED_COLLECTION_IS_USED }
    ATTACH DATABASE ${OTHER_DB} ENGINE = DataLakeCatalog('http://localhost:1/catalog', ${NC_NAME})
        SETTINGS catalog_type = 'rest', warehouse = 'demo';
    DROP DATABASE ${DB_NAME};
    DROP NAMED COLLECTION ${NC_NAME}; -- { serverError NAMED_COLLECTION_IS_USED }
    DROP DATABASE ${OTHER_DB};
    DROP NAMED COLLECTION ${NC_NAME};
"
