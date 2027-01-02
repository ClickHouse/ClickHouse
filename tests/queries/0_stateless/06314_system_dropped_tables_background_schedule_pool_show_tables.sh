#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# system.dropped_tables and system.background_schedule_pool list only the tables the user may SHOW.

vis="${CLICKHOUSE_DATABASE}_vis"
hid="${CLICKHOUSE_DATABASE}_hid"
user_a="user_a_${CLICKHOUSE_DATABASE}"
user_b="user_b_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP USER IF EXISTS ${user_a}, ${user_b};
        DROP DATABASE IF EXISTS ${vis};
        DROP DATABASE IF EXISTS ${hid};
    "
}

trap cleanup EXIT
cleanup

# Atomic: a table dropped from an Ordinary database is removed at once and never waits in the drop queue.
${CLICKHOUSE_CLIENT} --query "
    CREATE DATABASE ${vis} ENGINE = Atomic;
    CREATE DATABASE ${hid} ENGINE = Atomic;

    CREATE TABLE ${vis}.t (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${hid}.secret (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${hid}.allowed (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ${vis}.t VALUES (1);
    INSERT INTO ${hid}.secret VALUES (1);
    INSERT INTO ${hid}.allowed VALUES (1);

    CREATE TABLE ${vis}.dropped (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${hid}.secret_dropped (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${hid}.allowed_dropped (x UInt64) ENGINE = MergeTree ORDER BY x;
    SET database_atomic_wait_for_drop_and_detach_synchronously = 0;
    DROP TABLE ${vis}.dropped;
    DROP TABLE ${hid}.secret_dropped;
    DROP TABLE ${hid}.allowed_dropped;

    CREATE USER ${user_a};
    GRANT SELECT ON ${vis}.* TO ${user_a};
    GRANT SELECT ON ${hid}.allowed TO ${user_a};
    GRANT SELECT ON ${hid}.allowed_dropped TO ${user_a};
    GRANT SELECT ON system.dropped_tables TO ${user_a};
    GRANT SELECT ON system.background_schedule_pool TO ${user_a};

    CREATE USER ${user_b};
    GRANT SHOW TABLES ON *.* TO ${user_b};
    REVOKE SHOW TABLES ON ${hid}.* FROM ${user_b};
    GRANT SELECT ON system.dropped_tables TO ${user_b};
    GRANT SELECT ON system.background_schedule_pool TO ${user_b};
"

names()
{
    sed -e "s/${vis}/{vis}/g" -e "s/${hid}/{hid}/g"
}

list_tables()
{
    ${CLICKHOUSE_CLIENT} --user "$1" --query "
        SELECT database, table FROM system.dropped_tables WHERE database IN ('${vis}', '${hid}') ORDER BY ALL;
        SELECT DISTINCT database, table FROM system.background_schedule_pool
        WHERE (database, table) IN (('${vis}', 't'), ('${hid}', 'secret'), ('${hid}', 'allowed')) ORDER BY ALL;
    " | names
}

echo "-- user_a"
list_tables "${user_a}"
# The query's condition never sees the rows of the tables the user may not SHOW.
${CLICKHOUSE_CLIENT} --user "${user_a}" --query "
    SELECT count() FROM system.dropped_tables WHERE throwIf(database = '${hid}' AND table = 'secret_dropped');
    SELECT count() FROM system.background_schedule_pool WHERE throwIf(database = '${hid}' AND table = 'secret');
"
# The rows keep their position in the drop queue, and the server tasks (they have no table) stay listed.
${CLICKHOUSE_CLIENT} --user "${user_a}" --query "
    SELECT max(index) - min(index) >= 2 FROM system.dropped_tables WHERE database IN ('${vis}', '${hid}');
    SELECT count() > 0 FROM system.background_schedule_pool WHERE database = '' AND table = '';
"

echo "-- user_b"
list_tables "${user_b}"

echo "-- default"
${CLICKHOUSE_CLIENT} --query "
    SELECT count() > 0 FROM system.dropped_tables WHERE database = '${hid}' AND table = 'secret_dropped';
    SELECT count() > 0 FROM system.background_schedule_pool WHERE database = '${hid}' AND table = 'secret';
"
