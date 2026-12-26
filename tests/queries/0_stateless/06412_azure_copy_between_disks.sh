#!/usr/bin/env bash
# Tags: no-fasttest, no-shared-merge-tree, no-distributed-cache
# Tag no-fasttest: requires Azure
# Tag no-shared-merge-tree: the tables are on disks defined in the query
# Tag no-distributed-cache: Not supported auth type

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Azure caps container names at 63 chars, so the full ${CLICKHOUSE_TEST_UNIQUE_NAME} does not fit.
container="cont-$(echo "${CLICKHOUSE_TEST_NAME}" | tr _ - | cut -c1-16)-$(echo -n "${CLICKHOUSE_TEST_NAME}" | md5sum | cut -c1-6)-$(echo "${CLICKHOUSE_DATABASE}" | tr _ -)"

function create_table()
{
    local table=$1
    local suffix=$2
    local use_native_copy=$3

    ${CLICKHOUSE_CLIENT} --query "
        CREATE TABLE ${table} (a UInt64, b String) ENGINE = MergeTree ORDER BY a
        SETTINGS disk = disk(
            type = object_storage,
            object_storage_type = azure_blob_storage,
            name = '${container}-${suffix}',
            endpoint = 'http://localhost:10000/devstoreaccount1/${container}-${suffix}/data',
            account_name = 'devstoreaccount1',
            account_key = 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==',
            use_native_copy = ${use_native_copy})"
}

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS src, dst_native_copy, dst_read_write"

create_table src a 1
create_table dst_native_copy b 1
create_table dst_read_write c 0

${CLICKHOUSE_CLIENT} --query "INSERT INTO src SELECT number, toString(number) FROM numbers(10000)"

# The disks are in the same storage account, so the part is copied blob by blob from one object storage to the other.
native_copy_query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_native_copy"
${CLICKHOUSE_CLIENT} --query_id "${native_copy_query_id}" --query "ALTER TABLE dst_native_copy ATTACH PARTITION tuple() FROM src"

# The native copy needs both disks to allow it.
read_write_query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_read_write"
${CLICKHOUSE_CLIENT} --query_id "${read_write_query_id}" --query "ALTER TABLE dst_read_write ATTACH PARTITION tuple() FROM src"

${CLICKHOUSE_CLIENT} --query "
    SELECT 'src', count(), sum(a), sum(length(b)) FROM src;
    SELECT 'dst_native_copy', count(), sum(a), sum(length(b)) FROM dst_native_copy;
    SELECT 'dst_read_write', count(), sum(a), sum(length(b)) FROM dst_read_write;

    SYSTEM FLUSH LOGS query_log;

    SELECT 'native copy', ProfileEvents['AzureCopyObject'] > 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${native_copy_query_id}' AND type = 'QueryFinish';

    SELECT 'read and write', ProfileEvents['AzureCopyObject'] > 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${read_write_query_id}' AND type = 'QueryFinish';

    DROP TABLE src;
    DROP TABLE dst_native_copy;
    DROP TABLE dst_read_write;"
