#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# system.distribution_queue contains the local files queued for the shards of a Distributed table
# (docs/reference/system-tables/distribution_queue.mdx). Which of those tables a user sees follows the
# SHOW TABLES privilege: "A user has the SHOW privilege if it has any other privilege concerning the
# specified table, dictionary or database" (docs/reference/statements/grant.mdx, section SHOW, with the
# privilege levels listed there). A grant on one table therefore reveals only that table, while a grant
# on a whole database reveals every Distributed table in it. An Overlay database is read only and
# represents the tables of its sources by StorageAlias objects (the engine documentation in
# src/Databases/DatabaseOverlay.cpp), so it holds no distribution queue of its own.

vis="${CLICKHOUSE_DATABASE}_vis"
ext="${CLICKHOUSE_DATABASE}_ext"
user="u_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP DATABASE IF EXISTS ${ext};
        DROP DATABASE IF EXISTS ${vis};
        DROP TABLE IF EXISTS dist_granted;
        DROP TABLE IF EXISTS dist_denied;
        DROP TABLE IF EXISTS null_t;
        DROP USER IF EXISTS ${user}
    "
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${vis};

    CREATE TABLE null_t (key Int) ENGINE = Null;
    CREATE TABLE ${vis}.null_t (key Int) ENGINE = Null;
    CREATE TABLE dist_granted AS null_t ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), null_t, key);
    CREATE TABLE dist_denied AS null_t ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), null_t, key);
    CREATE TABLE ${vis}.dist_by_database AS ${vis}.null_t ENGINE = Distributed(test_cluster_two_shards, '${vis}', null_t, key);

    -- blocked sends keep the files in the queue, so each table below has rows
    SYSTEM STOP DISTRIBUTED SENDS dist_granted;
    SYSTEM STOP DISTRIBUTED SENDS dist_denied;
    SYSTEM STOP DISTRIBUTED SENDS ${vis}.dist_by_database;

    -- prefer_localhost_replica = 0 sends the local shard through the queue too; the randomizer sets it
    INSERT INTO dist_granted SELECT * FROM numbers(2) SETTINGS prefer_localhost_replica = 0, distributed_foreground_insert = 0;
    INSERT INTO dist_denied SELECT * FROM numbers(2) SETTINGS prefer_localhost_replica = 0, distributed_foreground_insert = 0;
    INSERT INTO ${vis}.dist_by_database SELECT * FROM numbers(2) SETTINGS prefer_localhost_replica = 0, distributed_foreground_insert = 0;

    SET enable_database_overlay = 1;
    CREATE DATABASE ${ext} ENGINE = Overlay(currentDatabase());

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT SELECT ON system.distribution_queue TO ${user};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.dist_granted TO ${user};
    GRANT SELECT ON ${vis}.* TO ${user};
"

queues="SELECT arraySort(groupUniqArray(concat(replaceOne(database, '${CLICKHOUSE_DATABASE}', 'db'), '.', table)))
    FROM system.distribution_queue WHERE database IN ('${CLICKHOUSE_DATABASE}', '${vis}', '${ext}')"

echo 'all three databases, as the owner of the tables'
$CLICKHOUSE_CLIENT -q "${queues}"

echo 'one table granted in db, the whole database granted in db_vis'
$CLICKHOUSE_CLIENT --user "${user}" -q "${queues}"

echo 'the Overlay database exposes both Distributed tables'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = '${ext}' AND startsWith(name, 'dist')"

echo 'but it owns no queue'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.distribution_queue WHERE database = '${ext}'"
