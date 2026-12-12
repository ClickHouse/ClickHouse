#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: `CREATE ... ON CLUSTER` is not allowed for a `Replicated` database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# Creating a view with `SQL SECURITY NONE` requires `ALLOW SQL SECURITY NONE`, also when the hosts of `ON CLUSTER`
# create it, by `CREATE` or by `RESTORE`, and when `NONE` comes from the default setting.

db=${CLICKHOUSE_DATABASE}
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
${CLICKHOUSE_CLIENT} <<EOL
CREATE TABLE $db.source (x UInt64) ENGINE = Memory;
CREATE TABLE $db.target (x UInt64) ENGINE = Memory;
INSERT INTO $db.source VALUES (42);
CREATE VIEW $db.view SQL SECURITY NONE AS SELECT x FROM $db.source;
BACKUP TABLE $db.view TO $backup FORMAT Null;
DROP TABLE $db.view SYNC;
CREATE USER $user;
GRANT CREATE VIEW, SHOW TABLES, SHOW COLUMNS ON $db.* TO $user;
GRANT SELECT ON $db.source TO $user;
GRANT SELECT, INSERT ON $db.target TO $user;
GRANT CLUSTER ON *.* TO $user;
GRANT READ ON DISK TO $user;
EOL

echo "without ALLOW SQL SECURITY NONE"
${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.view FROM $backup FORMAT Null" 2>&1 | grep -o -m1 "ALLOW SQL SECURITY NONE"
${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.view ON CLUSTER test_shard_localhost FROM $backup FORMAT Null" 2>&1 | grep -o -m1 "ALLOW SQL SECURITY NONE"
${CLICKHOUSE_CLIENT} --user "$user" -q "CREATE VIEW $db.created ON CLUSTER test_shard_localhost SQL SECURITY NONE AS SELECT x FROM $db.source" 2>&1 | grep -o -m1 "ALLOW SQL SECURITY NONE"
${CLICKHOUSE_CLIENT} --user "$user" --default_materialized_view_sql_security NONE -q "CREATE MATERIALIZED VIEW $db.refreshed ON CLUSTER test_shard_localhost REFRESH EVERY 1 HOUR TO $db.target AS SELECT x FROM $db.source" 2>&1 | grep -o -m1 "ALLOW SQL SECURITY NONE"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name IN ('view', 'created', 'refreshed')"

echo "with ALLOW SQL SECURITY NONE"
${CLICKHOUSE_CLIENT} -q "GRANT ALLOW SQL SECURITY NONE ON *.* TO $user"
${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.view ON CLUSTER test_shard_localhost FROM $backup FORMAT Null"
${CLICKHOUSE_CLIENT} --user "$user" -q "CREATE VIEW $db.created ON CLUSTER test_shard_localhost SQL SECURITY NONE AS SELECT x FROM $db.source" > /dev/null
${CLICKHOUSE_CLIENT} --user "$user" --default_materialized_view_sql_security NONE -q "CREATE MATERIALIZED VIEW $db.refreshed ON CLUSTER test_shard_localhost REFRESH EVERY 1 HOUR TO $db.target AS SELECT x FROM $db.source" > /dev/null
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name IN ('view', 'created', 'refreshed')"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
# Temporary line to make the flaky check run this test.
