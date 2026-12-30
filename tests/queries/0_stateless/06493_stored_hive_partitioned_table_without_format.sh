#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: S3 and AzureBlobStorage are not in the fast test build
# Tag no-replicated-database: named collections created by SQL are not replicated, so the other replicas cannot create the tables

# A stored S3 or AzureBlobStorage table with the `hive` partition strategy loads when its format is `auto`, and its reads,
# writes and `TRUNCATE` ask for an explicit format. A definition the user writes still fails at once.

# A stored table that loads with the format unresolved logs a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
nc_s3="${name}_s3"
nc_az="${name}_az"
az_key="AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
az="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;${az_key};BlobEndpoint=http://localhost:10000/devstoreaccount1;"
az_down="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;${az_key};BlobEndpoint=http://127.0.0.1:1/devstoreaccount1;"

# The Azure client retries a refused connection otherwise.
client="${CLICKHOUSE_CLIENT} --azure_sdk_max_retries 0 --file_like_engine_default_partition_strategy hive"

# Prints the error code of a query that must fail, and whether its message contains the given text.
function expect_error()
{
    local query=$1 text=$2
    if output=$(${client} --query "$query" 2>&1); then
        echo "Expected an error: $query"
    fi
    echo "$output" | grep -oE '\([A-Z0-9_]+\)$' | head -1
    echo "$output" | grep -o -m1 "$text"
}

${client} --query "
    CREATE NAMED COLLECTION ${nc_s3} AS url = 'http://localhost:11111/test/${name}/hive', access_key_id = 'test', secret_access_key = 'testtest', format = 'TSV';
    CREATE NAMED COLLECTION ${nc_az} AS connection_string = '${az}', container = 'cont', blob_path = '${name}/hive', format = 'TSV';
    CREATE TABLE t_implicit (x UInt64, k UInt64) ENGINE = S3(${nc_s3}) PARTITION BY k;
    CREATE TABLE t_explicit (x UInt64, k UInt64) ENGINE = S3(${nc_s3}, partition_strategy = 'hive') PARTITION BY k;
    CREATE TABLE t_azure (x UInt64, k UInt64) ENGINE = AzureBlobStorage(${nc_az}) PARTITION BY k;
    INSERT INTO t_implicit VALUES (1, 10), (2, 20);
    INSERT INTO t_azure VALUES (1, 10), (2, 20);
    SELECT 't_implicit', * FROM t_implicit ORDER BY ALL;
    SELECT 't_explicit', * FROM t_explicit ORDER BY ALL;
    SELECT 't_azure', * FROM t_azure ORDER BY ALL;
"

echo "-- The format is auto: the tables load, their reads, writes and TRUNCATE make no request"
${client} --query "
    ALTER NAMED COLLECTION ${nc_s3} SET format = 'auto';
    ALTER NAMED COLLECTION ${nc_az} SET format = 'auto', connection_string = '${az_down}';
"
for table in t_implicit t_explicit t_azure; do
    ${client} --query "DETACH TABLE ${table}"
    ${client} --query "ATTACH TABLE ${table}"
    ${client} --query "SELECT name, partition_key FROM system.tables WHERE database = currentDatabase() AND name = '${table}'"
    expect_error "SELECT * FROM ${table}" "needs an explicit format"
    expect_error "SELECT count() FROM ${table}" "needs an explicit format"
    expect_error "INSERT INTO ${table} VALUES (3, 30)" "needs an explicit format"
    expect_error "TRUNCATE TABLE ${table}" "needs an explicit format"
done

echo "-- A definition the user writes is refused"
hive_error="File format can't be empty for hive style partitioning"
expect_error "CREATE TABLE t_fresh (x UInt64, k UInt64) ENGINE = S3(${nc_s3}) PARTITION BY k" "$hive_error"
expect_error "CREATE TABLE t_fresh (x UInt64, k UInt64) ENGINE = AzureBlobStorage(${nc_az}) PARTITION BY k" "$hive_error"
uuid=$(${client} --query "SELECT generateUUIDv4()")
# A server refuses a full definition in ATTACH, so clickhouse-local runs it.
client="${CLICKHOUSE_LOCAL} --file_like_engine_default_partition_strategy hive" expect_error "
    ATTACH TABLE t_fresh UUID '${uuid}' (x UInt64, k UInt64)
    ENGINE = S3('http://localhost:11111/test/${name}/hive', 'test', 'testtest', 'auto') PARTITION BY k" "$hive_error"

echo "-- The format is explicit again"
${client} --query "
    ALTER NAMED COLLECTION ${nc_s3} SET format = 'TSV';
    ALTER NAMED COLLECTION ${nc_az} SET format = 'TSV', connection_string = '${az}';
"
for table in t_implicit t_explicit t_azure; do
    ${client} --query "DETACH TABLE ${table}"
    ${client} --query "ATTACH TABLE ${table}"
done
${client} --query "
    INSERT INTO t_explicit VALUES (3, 30);
    SELECT 't_implicit', * FROM t_implicit ORDER BY ALL;
    SELECT 't_azure', * FROM t_azure ORDER BY ALL;
    DROP TABLE t_implicit;
    DROP TABLE t_explicit;
    DROP TABLE t_azure;
    DROP NAMED COLLECTION ${nc_s3};
    DROP NAMED COLLECTION ${nc_az};
"
