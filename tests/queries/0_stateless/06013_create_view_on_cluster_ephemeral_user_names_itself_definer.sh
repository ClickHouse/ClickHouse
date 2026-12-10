#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: `CREATE ... ON CLUSTER` is not allowed for a `Replicated` database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# A user of the `memory` access storage who names themselves as the definer needs no `SET DEFINER`, on a cluster too.

db=${CLICKHOUSE_DATABASE}
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} <<EOL
DROP USER IF EXISTS $user;
CREATE USER $user IN memory;
GRANT CREATE VIEW, SHOW TABLES ON $db.* TO $user;
GRANT CLUSTER ON *.* TO $user;
EOL

${CLICKHOUSE_CLIENT} --user "$user" -q "CREATE VIEW $db.local_view DEFINER = $user SQL SECURITY DEFINER AS SELECT 1 AS x"
${CLICKHOUSE_CLIENT} --user "$user" -q "CREATE VIEW $db.cluster_view ON CLUSTER test_shard_localhost DEFINER = $user SQL SECURITY DEFINER AS SELECT 1 AS x FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '$db' ORDER BY name"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"

# A definition in a backup that names the persistent account `<user>:definer` needs `SET DEFINER` on a cluster too.
restorer="${user}_restorer"
definer="${restorer}:definer"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
${CLICKHOUSE_CLIENT} <<EOL
DROP USER IF EXISTS \`$definer\`;
CREATE USER \`$definer\`;
CREATE VIEW $db.definer_view DEFINER = \`$definer\` SQL SECURITY DEFINER AS SELECT 1 AS x;
BACKUP TABLE $db.definer_view TO $backup FORMAT Null;
DROP USER IF EXISTS $restorer;
CREATE USER $restorer IN memory;
GRANT CREATE VIEW, SHOW TABLES, SHOW COLUMNS ON $db.* TO $restorer;
GRANT CLUSTER ON *.* TO $restorer;
GRANT READ ON DISK TO $restorer;
EOL
${CLICKHOUSE_CLIENT} --user "$restorer" -q "RESTORE TABLE $db.definer_view AS $db.restored_view ON CLUSTER test_shard_localhost FROM $backup FORMAT Null" 2>&1 \
    | grep -o -m1 "SET DEFINER"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 'restored_view'"

${CLICKHOUSE_CLIENT} -q "DROP VIEW IF EXISTS $db.definer_view"
${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $restorer, \`$definer\`"
