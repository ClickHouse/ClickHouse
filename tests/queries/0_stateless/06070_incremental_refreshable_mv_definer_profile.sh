#!/usr/bin/env bash
# Tags: atomic-database, no-replicated-database
# The refresh of an incremental refreshable materialized view with `SQL SECURITY DEFINER` runs under the definer,
# so the definition is validated with the settings profile of the definer: the overflow mode `break` from it
# is rejected by `CREATE`, not only by the first refresh.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PROFILE="${CLICKHOUSE_DATABASE}_definer_profile"
USER_NAME="${CLICKHOUSE_DATABASE}_definer"

${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${USER_NAME};
    DROP SETTINGS PROFILE IF EXISTS ${PROFILE};
    CREATE SETTINGS PROFILE ${PROFILE} SETTINGS result_overflow_mode = 'break';
    CREATE USER ${USER_NAME} IDENTIFIED WITH no_password SETTINGS PROFILE ${PROFILE};
    CREATE TABLE src (k UInt64) ENGINE = MergeTree ORDER BY k
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE tgt (k UInt64) ENGINE = MergeTree ORDER BY k;
"

${CLICKHOUSE_CLIENT} --query "
    CREATE MATERIALIZED VIEW mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
        DEFINER = ${USER_NAME} SQL SECURITY DEFINER
        AS SELECT k FROM src" 2>&1 | grep -o -F -m1 "'break' is not supported in the query of an incremental refresh"

# The mode is \`throw\` again after the profile is changed.
${CLICKHOUSE_CLIENT} --query "
    ALTER SETTINGS PROFILE ${PROFILE} SETTINGS result_overflow_mode = 'throw';
    CREATE MATERIALIZED VIEW mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
        DEFINER = ${USER_NAME} SQL SECURITY DEFINER
        AS SELECT k FROM src;
    SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 'mv';
    DROP TABLE mv;
    DROP TABLE tgt;
    DROP TABLE src;
    DROP USER ${USER_NAME};
    DROP SETTINGS PROFILE ${PROFILE};
"
