#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: on a replicated database the DDL runs with no user, so the access check asserted here is skipped

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `GRANT ALTER` on the alias and on its target is enough to alter the target through the alias:
# it does not need the database-level privileges of the `ALTER` group.

username="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -m --query "
    DROP USER IF EXISTS ${username};
    DROP TABLE IF EXISTS t_06208_alias;
    DROP TABLE IF EXISTS t_06208;

    CREATE TABLE t_06208 (id UInt8) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE t_06208_alias ENGINE = Alias('t_06208');
    CREATE USER ${username} NOT IDENTIFIED;
    GRANT ALTER ON t_06208_alias TO ${username};
    GRANT ALTER ON t_06208 TO ${username};
"

${CLICKHOUSE_CLIENT} --user="${username}" --query "ALTER TABLE t_06208_alias ADD COLUMN c UInt8 DEFAULT 1"
${CLICKHOUSE_CLIENT} --user="${username}" --query "ALTER TABLE t_06208_alias DELETE WHERE id = 0 SETTINGS mutations_sync = 2"
${CLICKHOUSE_CLIENT} --query "SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_06208' ORDER BY name"

# Without a grant on the target it is still denied.
${CLICKHOUSE_CLIENT} --query "REVOKE ALTER ON t_06208 FROM ${username}"
${CLICKHOUSE_CLIENT} --user="${username}" --query "ALTER TABLE t_06208_alias ADD COLUMN d UInt8 DEFAULT 1" 2>&1 | grep -o "ACCESS_DENIED" | uniq

${CLICKHOUSE_CLIENT} -m --query "
    DROP USER ${username};
    DROP TABLE t_06208_alias;
    DROP TABLE t_06208;
"
