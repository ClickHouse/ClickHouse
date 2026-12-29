#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-random-detach
# Tag no-fasttest: S3 and AzureBlobStorage are not in the fast test build
# Tag no-replicated-database: named collections created by SQL are not replicated, so the other replicas cannot create the tables
# Tag no-random-detach: the test detaches and attaches the tables itself to load them with the format unresolved, and a random
# reattach before a query reloads a table at another moment, which changes whether its format is resolved.

# A stored S3 or AzureBlobStorage table whose format is `auto` loads although the format cannot be detected,
# and its reads and writes detect it again. A definition the user writes still fails at once.
# The format becomes `auto` by changing the named collection, as for a table created before 24.12.

# A stored table that loads with the format unresolved logs a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
s3="http://localhost:11111/test/${name}"
nc_s3="${name}_s3"
nc_az="${name}_az"
az_key="AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
az="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;${az_key};BlobEndpoint=http://localhost:10000/devstoreaccount1;"
az_down="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;${az_key};BlobEndpoint=http://127.0.0.1:1/devstoreaccount1;"

# The Azure client retries a refused connection otherwise.
client="${CLICKHOUSE_CLIENT} --azure_sdk_max_retries 0"

# Prints the error code of a query that must fail, and whether its message contains the given text.
function expect_error()
{
    local query=$1 text=${2:-}
    if output=$(${client} --query "$query" 2>&1); then
        echo "Expected an error: $query"
    fi
    echo "$output" | grep -oE '\([A-Z0-9_]+\)$' | head -1
    if [ -n "$text" ]; then
        echo "$output" | grep -o -m1 "$text"
    fi
}

function check_loaded()
{
    local table=$1
    ${client} --query "SELECT '$table', count() FROM system.tables WHERE database = currentDatabase() AND name = '$table'"
}

${client} --query "
    INSERT INTO FUNCTION s3('${s3}/noext', 'test', 'testtest', 'TSV', 'x UInt64') VALUES (1), (2);
    INSERT INTO FUNCTION azureBlobStorage('${az}', 'cont', '${name}/noext', 'TSV', 'auto', 'x UInt64') VALUES (1), (2);
    CREATE NAMED COLLECTION ${nc_s3} AS url = '${s3}/noext', access_key_id = 'test', secret_access_key = 'testtest', format = 'TSV';
    CREATE NAMED COLLECTION ${nc_az} AS connection_string = '${az}', container = 'cont', blob_path = '${name}/noext', format = 'TSV';
    CREATE TABLE t_engine (x UInt64) ENGINE = S3(${nc_s3});
    CREATE TABLE t_function AS s3(${nc_s3}, structure = 'x UInt64');
    CREATE TABLE t_lazy AS s3(${nc_s3});
    CREATE TABLE t_columns (x Nullable(UInt64)) AS s3(${nc_s3}, structure = 'x UInt64');
    CREATE TABLE t_azure (x UInt64) ENGINE = AzureBlobStorage(${nc_az});
    SELECT 'created', * FROM t_engine ORDER BY ALL;
    SELECT 'created', * FROM t_function ORDER BY ALL;
    SELECT 'created', * FROM t_azure ORDER BY ALL;
    SELECT 'created', * FROM t_lazy ORDER BY ALL;
    SELECT 'created', * FROM t_columns ORDER BY ALL;
"

echo "-- S3: the object is missing when the table is loaded"
${client} --query "ALTER NAMED COLLECTION ${nc_s3} SET format = 'auto', url = '${s3}/later'"
for table in t_engine t_function; do
    ${client} --query "DETACH TABLE ${table}"
    ${client} --query "ATTACH TABLE ${table}"
    check_loaded ${table}
    expect_error "SELECT * FROM ${table}"
    expect_error "SELECT count() FROM ${table}"
    expect_error "INSERT INTO ${table} VALUES (3)"
    expect_error "INSERT INTO ${table} SELECT 3"
done
${client} --query "DETACH TABLE t_lazy"
${client} --query "ATTACH TABLE t_lazy"
check_loaded t_lazy
expect_error "SELECT * FROM t_lazy"
${client} --query "DETACH TABLE t_columns"
${client} --query "ATTACH TABLE t_columns"
check_loaded t_columns
expect_error "SELECT * FROM t_columns"

echo "-- S3: a definition the user writes is refused"
expect_error "CREATE TABLE t_fresh (x UInt64) ENGINE = S3(${nc_s3})"
expect_error "ATTACH TABLE t_fresh UUID '$(${client} --query "SELECT generateUUIDv4()")' (x UInt64) ENGINE = S3(${nc_s3})"

echo "-- S3: the object exists now"
${client} --query "INSERT INTO FUNCTION s3('${s3}/later', 'test', 'testtest', 'TSV', 'x UInt64') VALUES (3), (4)"
${client} --query "SELECT 't_lazy', * FROM t_lazy ORDER BY ALL"
${client} --query "SELECT 't_columns', * FROM t_columns ORDER BY ALL"
# A table whose format is unresolved reads itself, also with parallel replicas: building the plan reports why.
pr_settings="enable_parallel_replicas = 1, max_parallel_replicas = 3, automatic_parallel_replicas_mode = 0, parallel_replicas_mode = 'read_tasks',
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_cluster_engines = 1,
    parallel_replicas_for_object_storage_tables = 1, allow_correlated_subqueries = 1"
expect_error "EXPLAIN SELECT * FROM t_engine SETTINGS ${pr_settings}" "run DETACH TABLE"
for table in t_engine t_function; do
    expect_error "SELECT * FROM ${table}" "run DETACH TABLE"
    expect_error "INSERT INTO ${table} VALUES (5)" "run DETACH TABLE"
    ${client} --query "DETACH TABLE ${table}"
    ${client} --query "ATTACH TABLE ${table}"
    ${client} --query "SELECT '${table}', * FROM ${table} ORDER BY ALL"
done
# The same settings hand the read of a resolved table to the replicas.
echo "t_engine delegated: $(${client} --query "EXPLAIN SELECT * FROM t_engine SETTINGS ${pr_settings}" | grep -c ReadFromCluster)"
${client} --query "INSERT INTO t_engine SETTINGS s3_truncate_on_insert = 1 VALUES (5)"
${client} --query "SELECT 'inserted', * FROM t_function ORDER BY ALL"

echo "-- AzureBlobStorage: the endpoint is down when the table is loaded"
${client} --query "ALTER NAMED COLLECTION ${nc_az} SET format = 'auto', connection_string = '${az_down}'"
${client} --query "DETACH TABLE t_azure"
${client} --query "ATTACH TABLE t_azure"
check_loaded t_azure
expect_error "SELECT * FROM t_azure" "Connection refused"
expect_error "INSERT INTO t_azure VALUES (3)" "Connection refused"
${client} --query "DETACH TABLE t_azure"

echo "-- AzureBlobStorage: the blob is missing when the table is loaded, and exists later"
${client} --query "ALTER NAMED COLLECTION ${nc_az} SET connection_string = '${az}', blob_path = '${name}/later'"
${client} --query "ATTACH TABLE t_azure"
check_loaded t_azure
expect_error "SELECT * FROM t_azure"
${client} --query "INSERT INTO FUNCTION azureBlobStorage('${az}', 'cont', '${name}/later', 'TSV', 'auto', 'x UInt64') VALUES (3), (4)"
expect_error "SELECT * FROM t_azure" "run DETACH TABLE"
${client} --query "DETACH TABLE t_azure"
${client} --query "ATTACH TABLE t_azure"
${client} --query "SELECT 't_azure', * FROM t_azure ORDER BY ALL"

${client} --query "
    DROP TABLE t_engine;
    DROP TABLE t_function;
    DROP TABLE t_lazy;
    DROP TABLE t_columns;
    DROP TABLE t_azure;
    DROP NAMED COLLECTION ${nc_s3};
    DROP NAMED COLLECTION ${nc_az};
"
