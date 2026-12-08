#!/usr/bin/env bash
# Tags: no-random-detach, no-replicated-database
# no-random-detach: test uses DETACH/ATTACH itself
# no-replicated-database: like the rest of the reattach suite

# 1. A lightweight update of a column a TTL expression depends on is rejected on its target before the predicate is
#    analyzed (`MergeTreeData::supportsLightweightUpdateOfColumns`), so the hook must not reattach the predicate's source.
# 2. A `CREATE ... AS SELECT` rejected for the engine-specific grants of its destination (`StorageFactory::getCreateAccess`,
#    e.g. `READ, WRITE ON REMOTE` for a `QueryRunner` with a `cluster` setting) must not reattach its source.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./02461_reattach_tables.lib
. "$CURDIR"/02461_reattach_tables.lib

USER_NAME="user_06070_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${USER_NAME}"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE src (id UInt64) ENGINE = Log"
${CLICKHOUSE_CLIENT} -q "INSERT INTO src VALUES (1)"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst (id UInt64, ts DateTime) ENGINE = MergeTree ORDER BY id TTL ts + INTERVAL 1 DAY SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1"
${CLICKHOUSE_CLIENT} -q "INSERT INTO dst VALUES (1, now())"

echo "--- lightweight update of a TTL dependency"
check_fails_kind_without_detach "UPDATE dst SET ts = now() WHERE id IN (SELECT id FROM src) SETTINGS enable_lightweight_update = 1" "src" "CANNOT_UPDATE_COLUMN"
check_fails_kind_without_detach "ALTER TABLE dst UPDATE ts = now() WHERE id IN (SELECT id FROM src) SETTINGS enable_lightweight_update = 1, alter_update_mode = 'lightweight_force'" "src" "SUPPORT_IS_DISABLED"
# The control: an update of a column no TTL expression depends on reattaches the source.
${CLICKHOUSE_CLIENT} -q "ALTER TABLE dst ADD COLUMN v UInt64"
check_if_detached "UPDATE dst SET v = 1 WHERE id IN (SELECT id FROM src) SETTINGS enable_lightweight_update = 1" "src"

echo "--- engine-specific create access"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${USER_NAME} IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} -q "GRANT TABLE ENGINE ON QueryRunner, TABLE ENGINE ON Log TO ${USER_NAME}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.src TO ${USER_NAME}"
${CLICKHOUSE_CLIENT} -q "GRANT CREATE TABLE, INSERT ON ${CLICKHOUSE_DATABASE}.runner TO ${USER_NAME}"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE src_q (query String) ENGINE = Log"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.src_q TO ${USER_NAME}"
REATTACH_OUTPUT=$(${MY_CLICKHOUSE_CLIENT} --user "${USER_NAME}" --reattach_tables_before_query_execution=1 --query "
    CREATE TABLE runner (query String) ENGINE = QueryRunner SETTINGS cluster = 'test_shard_localhost'
    AS SELECT query FROM src_q" 2>&1)
if ! echo "$REATTACH_OUTPUT" | grep -q "ACCESS_DENIED"; then
    echo "FAIL (unexpected result: $REATTACH_OUTPUT)"
elif echo "$REATTACH_OUTPUT" | grep -q "DETACH TABLE $CLICKHOUSE_DATABASE.src_q"; then
    echo "FAIL (the source was detached)"
else
    echo "OK"
fi

${CLICKHOUSE_CLIENT} -q "DROP USER ${USER_NAME}"
${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS runner"
${CLICKHOUSE_CLIENT} -q "DROP TABLE src_q"
${CLICKHOUSE_CLIENT} -q "DROP TABLE dst"
${CLICKHOUSE_CLIENT} -q "DROP TABLE src"
