#!/usr/bin/env bash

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
