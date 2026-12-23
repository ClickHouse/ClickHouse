#!/usr/bin/env bash

# BACKUP ... TO Client sends the backup through the connection of the query. It is for another server
# (ALTER TABLE ... FETCH PARTITION ... FROM remote(...)), and everything else gets a clear error.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} -q "
DROP TABLE IF EXISTS backup_to_client;
CREATE TABLE backup_to_client (k UInt64, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO backup_to_client SELECT number, toString(number) FROM numbers(1000);
"

# Prints the name of the error of a query.
error_of()
{
    "$@" 2>&1 | grep -o -m1 -E 'NOT_IMPLEMENTED|SUPPORT_IS_DISABLED|BAD_ARGUMENTS|NUMBER_OF_ARGUMENTS_DOESNT_MATCH|BACKUP_ENGINE_NOT_FOUND' | head -1
}

echo "clickhouse-client does not accept binary data: $(error_of ${CLICKHOUSE_CLIENT} -q "BACKUP TABLE backup_to_client TO Client")"
echo "the connection is closed, and the next query uses a new one: $(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM backup_to_client")"
echo "ASYNC: $(error_of ${CLICKHOUSE_CLIENT} -q "BACKUP TABLE backup_to_client TO Client ASYNC")"
echo "ON CLUSTER: $(error_of ${CLICKHOUSE_CLIENT} -q "BACKUP TABLE backup_to_client ON CLUSTER test_shard_localhost TO Client")"
echo "arguments: $(error_of ${CLICKHOUSE_CLIENT} -q "BACKUP TABLE backup_to_client TO Client('name')")"
echo "base backup: $(error_of ${CLICKHOUSE_CLIENT} -q "BACKUP TABLE backup_to_client TO Client SETTINGS base_backup = Null")"
echo "RESTORE: $(error_of ${CLICKHOUSE_CLIENT} -q "RESTORE TABLE backup_to_client FROM Client")"
echo "HTTP: $(error_of ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "BACKUP TABLE backup_to_client TO Client")"

${CLICKHOUSE_CLIENT} -q "DROP TABLE backup_to_client"
