#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: without `enable_read_write_grants`, the replicated access storage drops the source filter of a grant

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A filtered source grant is not enough to restore a table created `AS url(...)`: like a local `RESTORE`, a
# `RESTORE ... ON CLUSTER` requires `TABLE ENGINE ON URL`.

db=${CLICKHOUSE_DATABASE}
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
${CLICKHOUSE_CLIENT} <<EOL
CREATE TABLE $db.source (x UInt32) AS url('http://localhost:11111/allowed/data.tsv', 'TSV', 'x UInt32');
BACKUP TABLE $db.source TO $backup FORMAT Null;
CREATE USER $user;
GRANT CREATE TABLE ON $db.* TO $user;
GRANT CLUSTER, CREATE TEMPORARY TABLE ON *.* TO $user;
GRANT READ ON DISK TO $user;
GRANT READ, WRITE ON URL('^http://localhost:11111/allowed/.*$') TO $user;
EOL

${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.source AS $db.restored_local FROM $backup FORMAT Null" 2>&1 | grep -o -m1 "TABLE ENGINE ON URL"
${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.source AS $db.restored ON CLUSTER test_shard_localhost FROM $backup FORMAT Null" 2>&1 | grep -o -m1 "TABLE ENGINE ON URL"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name IN ('restored_local', 'restored')"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
