#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs USE_AZURE_BLOB_STORAGE and Azurite.
#
# `NOSIGN` makes `azureBlobStorage` send unsigned requests, like in `s3`.
# The emulator serves a request without credentials, so an unsigned read returns the row.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The reads go through the distributed cache by default where it is enabled, but the test checks the reads of this server.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --table_engine_read_through_distributed_cache 0"

URL="http://localhost:10000/devstoreaccount1"
KEY="Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
CONN_STRING="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=${KEY};BlobEndpoint=${URL};"
CONTAINER="cont-$(echo "${CLICKHOUSE_TEST_UNIQUE_NAME}" | tr _ -)"
CLUSTER="test_cluster_one_shard_three_replicas_localhost"

NC="azure_nosign_${CLICKHOUSE_DATABASE}"
NC_WITH_KEY="azure_nosign_key_${CLICKHOUSE_DATABASE}"

cleanup() {
    $CLICKHOUSE_CLIENT -m -q "
        DROP TABLE IF EXISTS azure_nosign;
        DROP NAMED COLLECTION IF EXISTS ${NC};
        DROP NAMED COLLECTION IF EXISTS ${NC_WITH_KEY};
    " 2>/dev/null
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -m -q "
    INSERT INTO FUNCTION azureBlobStorage('${CONN_STRING}', '${CONTAINER}', 'f.csv', 'CSV', 'auto', 'x UInt8')
        SELECT 7 SETTINGS azure_truncate_on_insert = 1;
    CREATE NAMED COLLECTION ${NC} AS storage_account_url = '${URL}', container = '${CONTAINER}', blob_path = 'f.csv';
    CREATE NAMED COLLECTION ${NC_WITH_KEY} AS storage_account_url = '${URL}', container = '${CONTAINER}', blob_path = 'f.csv',
        account_name = 'devstoreaccount1', account_key = '${KEY}';
" > /dev/null

echo "--- signatures"
$CLICKHOUSE_CLIENT -q "DESCRIBE azureBlobStorage('${URL}', '${CONTAINER}', 'f.csv', NOSIGN, 'CSV', 'auto', 'x UInt8')" | cut -f1,2
$CLICKHOUSE_CLIENT -q "DESCRIBE azureBlobStorage('${URL}', '${CONTAINER}', 'f.csv', nosign, 'x UInt16')" | cut -f1,2
$CLICKHOUSE_CLIENT -q "DESCRIBE azureBlobStorage('${URL}', '${CONTAINER}', 'f.csv', 'NOSIGN', 'CSV', 'auto', 'x UInt32')" | cut -f1,2

echo "--- table function"
$CLICKHOUSE_CLIENT -m -q "
    SELECT * FROM azureBlobStorage('${URL}', '${CONTAINER}', 'f.csv', 'CSV', 'auto', 'x UInt8'); -- { serverError ACCESS_DENIED }
    SELECT * FROM azureBlobStorage('${URL}', '${CONTAINER}', 'f.csv', NOSIGN, 'CSV', 'auto', 'x UInt8');
    SELECT * FROM azureBlobStorage('${URL}', '${CONTAINER}', 'f.csv', NOSIGN);
"

# Where the server's own identity is allowed but the environment has no workload identity, the request is unsigned like in `s3`.
echo "--- no credentials in the environment"
$CLICKHOUSE_CLIENT --s3_allow_server_credentials_in_user_queries 1 -q "
    SELECT * FROM azureBlobStorage('${URL}', '${CONTAINER}', 'f.csv', 'CSV', 'auto', 'x UInt8')"

echo "--- cluster"
$CLICKHOUSE_CLIENT -m -q "
    SELECT * FROM azureBlobStorageCluster('${CLUSTER}', '${URL}', '${CONTAINER}', 'f.csv', 'CSV', 'auto', 'x UInt8'); -- { serverError ACCESS_DENIED }
    SELECT * FROM azureBlobStorageCluster('${CLUSTER}', '${URL}', '${CONTAINER}', 'f.csv', NOSIGN, 'CSV', 'auto', 'x UInt8');
    SELECT * FROM azureBlobStorageCluster('${CLUSTER}', '${URL}', '${CONTAINER}', 'f.csv', NOSIGN);
"

echo "--- table engine"
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE azure_nosign (x UInt8) ENGINE = AzureBlobStorage('${URL}', '${CONTAINER}', 'f.csv', NOSIGN, 'CSV');
    SELECT replaceAll(engine_full, '${CONTAINER}', 'CONTAINER') FROM system.tables WHERE database = currentDatabase() AND name = 'azure_nosign';
    SELECT * FROM azure_nosign;
"

echo "--- named collection"
$CLICKHOUSE_CLIENT -m -q "
    SELECT * FROM azureBlobStorage(${NC}, format = 'CSV', structure = 'x UInt8'); -- { serverError ACCESS_DENIED }
    SELECT * FROM azureBlobStorage(${NC}, no_sign_request = 1, format = 'CSV', structure = 'x UInt8');
"

echo "--- invalid"
$CLICKHOUSE_CLIENT -m -q "
    DESCRIBE azureBlobStorage('BlobEndpoint=${URL};', '${CONTAINER}', 'f.csv', NOSIGN, 'CSV', 'auto', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
    DESCRIBE azureBlobStorage('${URL}?sig=abc', '${CONTAINER}', 'f.csv', NOSIGN, 'CSV', 'auto', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
    DESCRIBE azureBlobStorage('${URL}', '${CONTAINER}', 'f.csv', NOSIGN, 'CSV', 'auto', 'x UInt8',
        extra_credentials(client_id = 'c0ffee00-0000-0000-0000-000000000000',
                          tenant_id = 'deadbeef-0000-0000-0000-000000000000')); -- { serverError BAD_ARGUMENTS }
    DESCRIBE azureBlobStorage(${NC_WITH_KEY}, no_sign_request = 1, format = 'CSV', structure = 'x UInt8'); -- { serverError BAD_ARGUMENTS }
"
