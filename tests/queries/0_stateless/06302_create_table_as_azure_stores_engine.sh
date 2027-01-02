#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs Azurite

# A new `CREATE TABLE ... AS azureBlobStorage(...)` without a column list is stored as a table of the
# `AzureBlobStorage` engine, with the same arguments without `structure`. A query with a column list keeps the function.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

AZURE_URL="http://localhost:10000/devstoreaccount1"
AZURE_ACCOUNT="devstoreaccount1"
AZURE_KEY="Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
AZURE_CONN="DefaultEndpointsProtocol=http;AccountName=${AZURE_ACCOUNT};AccountKey=${AZURE_KEY};BlobEndpoint=${AZURE_URL};"
container="cont$(echo "${CLICKHOUSE_TEST_UNIQUE_NAME}" | md5sum | cut -c1-24)"

# The insert creates the container and the blob.
$CLICKHOUSE_CLIENT --azure_truncate_on_insert 1 -q "
    INSERT INTO FUNCTION azureBlobStorage('${AZURE_CONN}', '${container}', 'a.csv', 'CSV', 'auto', 'x UInt32, s String')
    SELECT * FROM values('x UInt32, s String', (1, 'a'), (2, 'b'))"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_azure AS azureBlobStorage('${AZURE_CONN}', '${container}', 'a.csv', 'CSV', 'auto', 'x UInt32, s String');
    CREATE TABLE t_azure_key AS azureBlobStorage('${AZURE_URL}', '${container}', 'a.csv', '${AZURE_ACCOUNT}', '${AZURE_KEY}', 'CSV', 'auto', 'x UInt32, s String');
    CREATE TABLE t_azure_list (x UInt32, s String) AS azureBlobStorage('${AZURE_CONN}', '${container}', 'a.csv', 'CSV', 'auto', 'x UInt32, s String');
"

function show_tables()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT name, engine, replaceAll(replaceAll(create_table_query, '${container}', 'CONTAINER'), currentDatabase(), 'db')
        FROM system.tables WHERE database = currentDatabase() ORDER BY name"
}

echo "--- the definitions"
show_tables

echo "--- the table and the function read the same"
$CLICKHOUSE_CLIENT -q "
    SELECT * FROM t_azure ORDER BY ALL;
    SELECT * FROM t_azure_key ORDER BY ALL;
    SELECT * FROM azureBlobStorage('${AZURE_CONN}', '${container}', 'a.csv', 'CSV', 'auto', 'x UInt32, s String') ORDER BY ALL"

echo "--- the definitions after the tables are attached again"
$CLICKHOUSE_CLIENT -q "
    DETACH TABLE t_azure; ATTACH TABLE t_azure;
    DETACH TABLE t_azure_key; ATTACH TABLE t_azure_key;
    DETACH TABLE t_azure_list; ATTACH TABLE t_azure_list"
show_tables

echo "--- an account named like a format: the storage answers, not the parser"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_azure_format_account AS azureBlobStorage('${AZURE_URL}', '${container}', 'a.csv', 'csv', '${AZURE_KEY}', 'CSV', 'auto', 'wildcard', 'x UInt32, s String')
" 2>&1 | grep -o "Code: [0-9]*" | head -n1
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_azure_format_account_engine (x UInt32, s String) ENGINE = AzureBlobStorage('${AZURE_URL}', '${container}', 'a.csv', 'csv', '${AZURE_KEY}', 'CSV', 'auto', 'wildcard')
" 2>&1 | grep -o "Code: [0-9]*" | head -n1

$CLICKHOUSE_CLIENT -q "DROP TABLE t_azure, t_azure_key, t_azure_list"
