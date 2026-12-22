#!/usr/bin/env bash
# A user who may drop the database but not its table is refused before any table is touched:
# the error is ACCESS_DENIED (not the table's size), and the table stays mergeable.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

DB="db_06331_${CLICKHOUSE_TEST_UNIQUE_NAME}"
USER_NAME="user_06331_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -mq "
        DROP DATABASE IF EXISTS ${DB} SYNC;
        DROP USER IF EXISTS ${USER_NAME};
    "
}
cleanup
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -mq "
    CREATE DATABASE ${DB} ENGINE = Atomic;
    CREATE TABLE ${DB}.t (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE USER ${USER_NAME} IDENTIFIED WITH no_password;
    GRANT DROP DATABASE ON ${DB}.* TO ${USER_NAME};
"

for query in \
    "DROP DATABASE ${DB} SETTINGS max_table_size_to_drop = 1" \
    "TRUNCATE DATABASE ${DB} SETTINGS max_table_size_to_drop = 1" \
    "DETACH DATABASE ${DB}"
do
    ${CLICKHOUSE_CLIENT} -mq "
        INSERT INTO ${DB}.t VALUES (1);
        INSERT INTO ${DB}.t VALUES (2);
    "
    ${CLICKHOUSE_CLIENT} --user "${USER_NAME}" -q "${query}" 2>&1 \
        | grep -o -m1 -e ACCESS_DENIED -e TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT -e 'Size ([^)]*)'
    ${CLICKHOUSE_CLIENT} -mq "
        OPTIMIZE TABLE ${DB}.t FINAL SETTINGS optimize_throw_if_noop = 1;
        SELECT count(), sum(rows) FROM system.parts WHERE database = '${DB}' AND table = 't' AND active;
        TRUNCATE TABLE ${DB}.t;
    "
done
