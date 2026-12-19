#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `DataLakeCatalog` requires Avro and Parquet.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

db="${CLICKHOUSE_DATABASE}_datalake_env_credentials"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
client="$CLICKHOUSE_CLIENT --ast_fuzzer_runs 0 --allow_database_iceberg 1"

cleanup()
{
    $client -m -q "DROP DATABASE IF EXISTS $db SYNC; DROP NAMED COLLECTION IF EXISTS $nc;"
}
trap cleanup EXIT
cleanup

# Full-definition `ATTACH` validates the collection without contacting the catalog.
# The S3 setting `use_environment_credentials` is a boolean, including after `ALTER`.
$client -q "CREATE NAMED COLLECTION $nc AS access_key_id = 'key', secret_access_key = 'secret'"
for value in 0 false "'false'" "'off'" true 1; do
    $client -q "ALTER NAMED COLLECTION $nc SET use_environment_credentials = $value"
    if error=$($client -q "ATTACH DATABASE $db ENGINE = DataLakeCatalog('http://127.0.0.1:1/catalog', $nc)
        SETTINGS catalog_type = 'rest', warehouse = 'demo'" 2>&1); then
        $client -q "DROP DATABASE $db SYNC"
        echo "$value allowed"
    elif [[ "$error" == *"BAD_ARGUMENTS"* && "$error" == *"use_environment_credentials"*"are not supported"* ]]; then
        echo "$value refused"
    else
        echo "$error"
        exit 1
    fi
done
