#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs USE_AZURE_BLOB_STORAGE.
#
# `NOSIGN` makes `azureBlobStorage` send unsigned requests, like in `s3`. Nothing listens on the endpoint:
# the cases only need the client to be built.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --azure_sdk_max_retries 0"

URL="https://localhost:11111/nosign"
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

# Without ACCESS_DENIED the client was built and the request failed on the unreachable endpoint.
classify() {
    local description="$1"
    local query="$2"
    if $CLICKHOUSE_CLIENT -q "${query}" 2>&1 | grep -qF 'ACCESS_DENIED'; then
        echo "restricted: ${description}"
    else
        echo "allowed: ${description}"
    fi
}

echo "--- signatures"
$CLICKHOUSE_CLIENT -q "DESCRIBE azureBlobStorage('${URL}', 'cont', 'f.csv', NOSIGN, 'CSV', 'auto', 'x UInt8')" | cut -f1,2
$CLICKHOUSE_CLIENT -q "DESCRIBE azureBlobStorage('${URL}', 'cont', 'f.csv', nosign, 'x UInt16')" | cut -f1,2
$CLICKHOUSE_CLIENT -q "DESCRIBE azureBlobStorage('${URL}', 'cont', 'f.csv', 'NOSIGN', 'CSV', 'auto', 'x UInt32')" | cut -f1,2

echo "--- access"
classify "no credentials" "SELECT * FROM azureBlobStorage('${URL}', 'cont', 'f.csv', 'CSV', 'auto', 'x UInt8')"
classify "NOSIGN" "SELECT * FROM azureBlobStorage('${URL}', 'cont', 'f.csv', NOSIGN, 'CSV', 'auto', 'x UInt8')"
classify "NOSIGN without format" "SELECT * FROM azureBlobStorage('${URL}', 'cont', 'f.csv', NOSIGN)"

# Where the server's own identity is allowed but the environment has no workload identity, the request is unsigned like in `s3`.
echo "--- no credentials in the environment"
if $CLICKHOUSE_CLIENT --s3_allow_server_credentials_in_user_queries 1 \
    -q "SELECT * FROM azureBlobStorage('${URL}', 'cont', 'f.csv', 'CSV', 'auto', 'x UInt8')" 2>&1 | grep -qF 'WorkloadIdentityCredential'; then
    echo "workload identity"
else
    echo "unsigned"
fi

echo "--- cluster"
CLUSTER="test_cluster_one_shard_three_replicas_localhost"
$CLICKHOUSE_CLIENT -q "DESCRIBE azureBlobStorageCluster('${CLUSTER}', '${URL}', 'cont', 'f.csv', NOSIGN, 'CSV', 'auto', 'x UInt8')" | cut -f1,2
classify "cluster without credentials" "SELECT * FROM azureBlobStorageCluster('${CLUSTER}', '${URL}', 'cont', 'f.csv', 'CSV', 'auto', 'x UInt8')"
classify "cluster with NOSIGN" "SELECT * FROM azureBlobStorageCluster('${CLUSTER}', '${URL}', 'cont', 'f.csv', NOSIGN, 'CSV', 'auto', 'x UInt8')"
classify "cluster with NOSIGN without format" "SELECT * FROM azureBlobStorageCluster('${CLUSTER}', '${URL}', 'cont', 'f.csv', NOSIGN)"

echo "--- table engine"
# The server warns that it could not check the container on the unreachable endpoint.
$CLICKHOUSE_CLIENT -m -q "
    SET send_logs_level = 'error';
    CREATE TABLE azure_nosign (x UInt8) ENGINE = AzureBlobStorage('${URL}', 'cont', 'f.csv', NOSIGN, 'CSV');
    SELECT engine_full FROM system.tables WHERE database = currentDatabase() AND name = 'azure_nosign';
"
classify "table" "SELECT * FROM azure_nosign"

echo "--- named collection"
$CLICKHOUSE_CLIENT -m -q "
    CREATE NAMED COLLECTION ${NC} AS storage_account_url = '${URL}', container = 'cont', blob_path = 'f.csv';
    CREATE NAMED COLLECTION ${NC_WITH_KEY} AS storage_account_url = '${URL}', container = 'cont', blob_path = 'f.csv',
        account_name = 'account', account_key = 'a2V5';
"
classify "collection" "SELECT * FROM azureBlobStorage(${NC}, format = 'CSV', structure = 'x UInt8')"
classify "collection with no_sign_request" "SELECT * FROM azureBlobStorage(${NC}, no_sign_request = 1, format = 'CSV', structure = 'x UInt8')"

echo "--- invalid"
$CLICKHOUSE_CLIENT -m -q "
    DESCRIBE azureBlobStorage('BlobEndpoint=${URL};', 'cont', 'f.csv', NOSIGN, 'CSV', 'auto', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
    DESCRIBE azureBlobStorage('${URL}?sig=abc', 'cont', 'f.csv', NOSIGN, 'CSV', 'auto', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
    DESCRIBE azureBlobStorage('${URL}', 'cont', 'f.csv', NOSIGN, 'CSV', 'auto', 'x UInt8',
        extra_credentials(client_id = 'c0ffee00-0000-0000-0000-000000000000',
                          tenant_id = 'deadbeef-0000-0000-0000-000000000000')); -- { serverError BAD_ARGUMENTS }
    DESCRIBE azureBlobStorage(${NC_WITH_KEY}, no_sign_request = 1, format = 'CSV', structure = 'x UInt8'); -- { serverError BAD_ARGUMENTS }
"
