#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# zookeeper: `ON CLUSTER`.
# no-replicated-database: `ON CLUSTER` is not supported in a `Replicated` database.

# Functions of the expressions stored in a table definition are checked against the user who declares them.
# `demangle` requires the `INTROSPECTION` privilege.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT CREATE TABLE, CREATE VIEW, DROP TABLE, DROP VIEW, ALTER, SELECT, INSERT ON $db.* TO $user;
    GRANT CLUSTER, REMOTE ON *.* TO $user;
    CREATE TABLE $db.src (s String) ENGINE = MergeTree ORDER BY demangle(s);
    CREATE TABLE $db.dst (s String, d DateTime) ENGINE = MergeTree ORDER BY s;
"

function run()
{
    echo "$1"
    $CLICKHOUSE_CLIENT --user "$user" --allow_introspection_functions 1 -q "$2" 2>&1 | grep -o -m1 'ACCESS_DENIED' || echo 'OK'
}

run "ORDER BY" "CREATE TABLE $db.t (s String) ENGINE = MergeTree ORDER BY demangle(s)"
run "PARTITION BY" "CREATE TABLE $db.t (s String) ENGINE = MergeTree ORDER BY s PARTITION BY demangle(s)"
run "TTL" "CREATE TABLE $db.t (s String, d DateTime) ENGINE = MergeTree ORDER BY s TTL d + toIntervalDay(length(demangle(s)))"
run "CONSTRAINT" "CREATE TABLE $db.t (s String, CONSTRAINT c CHECK demangle(s) != '') ENGINE = MergeTree ORDER BY s"
run "Text index preprocessor" "CREATE TABLE $db.t (s String, INDEX i s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = demangle(s))) ENGINE = MergeTree ORDER BY s"
run "Distributed sharding key" "CREATE TABLE $db.t (s String) ENGINE = Distributed(test_shard_localhost, $db, dst, cityHash64(demangle(s)))"
run "Materialized view inner table" "CREATE MATERIALIZED VIEW $db.mv ENGINE = MergeTree ORDER BY demangle(s) AS SELECT s FROM $db.dst"
run "AS src" "CREATE TABLE $db.t AS $db.src"
run "ON CLUSTER" "CREATE TABLE $db.t ON CLUSTER test_shard_localhost (s String) ENGINE = MergeTree ORDER BY demangle(s)"
run "ALTER ON CLUSTER ADD INDEX" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD INDEX i demangle(s) TYPE minmax"
run "ALTER ON CLUSTER MODIFY TTL" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost MODIFY TTL d + toIntervalDay(length(demangle(s)))"
run "ALTER ON CLUSTER ADD COLUMN" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD COLUMN x String DEFAULT demangle(s)"

run "Unprivileged functions" "CREATE TABLE $db.t (s String) ENGINE = MergeTree ORDER BY cityHash64(s) PARTITION BY length(s)"
run "Unprivileged ALTER ON CLUSTER" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD INDEX i length(s) TYPE minmax"

$CLICKHOUSE_CLIENT -q "GRANT INTROSPECTION ON *.* TO $user"
run "With the privilege" "CREATE TABLE $db.t2 (s String) ENGINE = MergeTree ORDER BY demangle(s)"

$CLICKHOUSE_CLIENT -q "DROP USER $user"
