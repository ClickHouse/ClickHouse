#!/usr/bin/env bash
# Tags: no-fasttest, no-object-storage, no-replicated-database, no-shared-merge-tree
# no-fasttest: an Azure disk
# no-shared-merge-tree: custom disk

# The disk of `mergeTreeParts` only reads, and the query needs only `READ` on its source, so it does not create
# the container of an Azure disk when the container does not exist.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER="user_mtpc_${CLICKHOUSE_DATABASE}"
ACCOUNT_URL="http://localhost:10000/devstoreaccount1"
ACCOUNT_KEY="Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
# The name of a container has lowercase letters, digits and hyphens only.
CONTAINER="mtp-no-create-$(echo "${CLICKHOUSE_DATABASE}" | tr '[:upper:]_' '[:lower:]-')"
QUERY_ID="mtp_no_create_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${USER};
    CREATE USER ${USER};
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${USER};
    GRANT READ ON AZURE TO ${USER};"

${CLICKHOUSE_CLIENT} --user "${USER}" --query "CHECK GRANT WRITE ON AZURE"

# The disk is created, because there is a part to read, and the read fails, because there is no such container.
${CLICKHOUSE_CLIENT} --user "${USER}" --query_id "${QUERY_ID}" --query "
    SELECT count() FROM mergeTreeParts(
        structure('id UInt64'),
        parts(Wide(path = 'all_1_1_0/', marks_count = 2, ranges = [(0, 1)], has_lightweight_delete = 0)),
        disk(type = azure_blob_storage, storage_account_url = '${ACCOUNT_URL}', container_name = '${CONTAINER}',
            metadata_type = plain, account_name = 'devstoreaccount1', account_key = '${ACCOUNT_KEY}'),
        table_settings(index_granularity_bytes = 10485760))" > /dev/null 2>&1 && echo "the read did not fail"

${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'containers created by the query', sum(ProfileEvents['AzureCreateContainer'])
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query_id = '${QUERY_ID}' AND type != 'QueryStart'"

# A read of the container by the table function does not create it either, so it tells whether it exists.
${CLICKHOUSE_CLIENT} --query "
    SELECT count() FROM azureBlobStorage('${ACCOUNT_URL}', '${CONTAINER}', '*.none', 'devstoreaccount1', '${ACCOUNT_KEY}', 'CSV', 'none', 'x UInt8')" 2>&1 \
    | grep -q "The specified container does not exist" && echo "the container does not exist" || echo "the container exists"

${CLICKHOUSE_CLIENT} --query "DROP USER ${USER}"
