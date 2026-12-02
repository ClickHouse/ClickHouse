#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# The hosts of `RESTORE ... ON CLUSTER` create a view without the user, so a materialized view with
# `DEFINER = CURRENT_USER` gets `SQL SECURITY NONE` there and needs `ALLOW SQL SECURITY NONE`. Such a backup is
# emulated by changing the definer in the metadata.

db=${CLICKHOUSE_DATABASE}
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
${CLICKHOUSE_CLIENT} <<EOL
CREATE TABLE $db.source (x UInt64) ENGINE = Memory;
CREATE TABLE $db.target (x UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW $db.mv REFRESH EVERY 1 HOUR TO $db.target AS SELECT x FROM $db.source;
BACKUP TABLE $db.mv TO $backup FORMAT Null;
DROP TABLE $db.mv SYNC;
CREATE USER $user;
GRANT CREATE VIEW, SHOW TABLES, SHOW COLUMNS ON $db.* TO $user;
GRANT SELECT ON $db.source TO $user;
GRANT SELECT, INSERT ON $db.target TO $user;
GRANT CLUSTER ON *.* TO $user;
GRANT READ ON DISK TO $user;
EOL

metadata="$(${CLICKHOUSE_CLIENT} -q "SELECT path FROM system.disks WHERE name = 'backups'")${CLICKHOUSE_TEST_UNIQUE_NAME}/metadata/${db}/mv.sql"
sed -i -E 's/DEFINER = [^ ]+ SQL SECURITY DEFINER/DEFINER = CURRENT_USER SQL SECURITY DEFINER/' "$metadata"
grep -c "DEFINER = CURRENT_USER" "$metadata"

${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.mv ON CLUSTER test_shard_localhost FROM $backup FORMAT Null" 2>&1 | grep -o -m1 "ALLOW SQL SECURITY NONE"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 'mv'"

${CLICKHOUSE_CLIENT} -q "GRANT ALLOW SQL SECURITY NONE ON *.* TO $user"
${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.mv ON CLUSTER test_shard_localhost FROM $backup SETTINGS allow_different_table_def = 1 FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 'mv'"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
