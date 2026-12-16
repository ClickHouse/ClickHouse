#!/usr/bin/env bash
# Tags: no-shared-merge-tree
# no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY PRIMARY KEY yet

# `ALTER TABLE ... MODIFY PRIMARY KEY` requires the `ALTER ORDER BY` privilege.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06211_${CLICKHOUSE_DATABASE}_$RANDOM"

${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP TABLE IF EXISTS t_modify_primary_key_access;
    CREATE TABLE t_modify_primary_key_access (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY (a, b);
    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_modify_primary_key_access TO $user;
"

${CLICKHOUSE_CLIENT} --user "$user" --query "
    ALTER TABLE ${CLICKHOUSE_DATABASE}.t_modify_primary_key_access MODIFY PRIMARY KEY a
    SETTINGS allow_experimental_modify_sorting_key = 1" 2>&1 | grep -o -m1 'ACCESS_DENIED'

${CLICKHOUSE_CLIENT} --query "SELECT primary_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_primary_key_access'"

${CLICKHOUSE_CLIENT} --query "GRANT ALTER ORDER BY ON ${CLICKHOUSE_DATABASE}.t_modify_primary_key_access TO $user"

${CLICKHOUSE_CLIENT} --user "$user" --query "
    ALTER TABLE ${CLICKHOUSE_DATABASE}.t_modify_primary_key_access MODIFY PRIMARY KEY a
    SETTINGS allow_experimental_modify_sorting_key = 1"

${CLICKHOUSE_CLIENT} --query "SELECT primary_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_primary_key_access'"

${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP USER $user;
    DROP TABLE t_modify_primary_key_access;
"
