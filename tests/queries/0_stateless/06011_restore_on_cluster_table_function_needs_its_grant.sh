#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# The hosts of `RESTORE ... ON CLUSTER` create the tables without the user, so the initiator checks the grant that a
# table function in a definition needs, as `CREATE` does.

db=${CLICKHOUSE_DATABASE}
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
${CLICKHOUSE_CLIENT} <<EOL
CREATE TABLE $db.src (x UInt64) AS url('http://127.0.0.1:1/data.csv', CSV, 'x UInt64');
BACKUP TABLE $db.src TO $backup FORMAT Null;
CREATE USER $user;
GRANT CREATE TABLE, SHOW TABLES, SHOW COLUMNS ON $db.* TO $user;
GRANT CLUSTER ON *.* TO $user;
GRANT READ ON DISK TO $user;
EOL

${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.src AS $db.local_copy FROM $backup FORMAT Null" 2>&1 | grep -o -m1 "ACCESS_DENIED"
${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.src AS $db.cluster_copy ON CLUSTER test_shard_localhost FROM $backup FORMAT Null" 2>&1 | grep -o -m1 "ACCESS_DENIED"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name IN ('local_copy', 'cluster_copy')"

# Replaced by `Null` on the hosts, the table function needs only the grant for `Null`.
${CLICKHOUSE_CLIENT} -q "GRANT TABLE ENGINE ON Null TO $user"
${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.src AS $db.null_copy ON CLUSTER test_shard_localhost FROM $backup SETTINGS restore_replace_external_table_functions_to_null = 1, allow_different_table_def = 1 FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SELECT engine FROM system.tables WHERE database = '$db' AND name = 'null_copy'"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
