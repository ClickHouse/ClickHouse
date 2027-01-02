#!/usr/bin/env bash
# Tags: zookeeper, no-parallel
# no-parallel: creates and drops a global SQL-managed cluster

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -eu

# The name of a cluster in a query may be spelled with macros: with the macro `replica` equal to `r1`,
# `cluster('c_{replica}', ...)` finds the SQL-managed cluster `c_r1`. A `Replicated` database whose literal name
# is `c_{replica}` is another name and can be created, but it must not take over these lookups:
# its creator needs no `SQL CLUSTER ADMIN` privilege.

replica_macro="$($CLICKHOUSE_CLIENT -q "SELECT getMacro('replica')")"
prefix="c06067_${CLICKHOUSE_DATABASE}"
cluster="${prefix}_${replica_macro}"
spelled="${prefix}_{replica}"
user="u06067_${CLICKHOUSE_DATABASE}"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${prefix}"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP DATABASE IF EXISTS \`${spelled}\` SYNC;
        DROP CLUSTER IF EXISTS ${cluster};
        DROP USER IF EXISTS ${user};
    "
}

trap cleanup EXIT
cleanup

replica="REPLICA (host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP})"
$CLICKHOUSE_CLIENT -q "CREATE CLUSTER ${cluster} (SHARD (${replica}), SHARD (${replica}))"

echo "-- both spellings find the SQL cluster with two shards"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM cluster('${cluster}', system.one)"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM cluster('${spelled}', system.one)"

echo "-- a user without SQL CLUSTER ADMIN creates a Replicated database named like the spelling with the macro"
$CLICKHOUSE_CLIENT -q "CREATE USER ${user}; GRANT CREATE DATABASE ON *.* TO ${user}; GRANT TABLE ENGINE ON * TO ${user}"
$CLICKHOUSE_CLIENT --user "${user}" -q "CREATE DATABASE \`${spelled}\` ENGINE = Replicated('${zk_path}', 's1', 'r1')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.databases WHERE name = '${spelled}'"

echo "-- both spellings still find the SQL cluster"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM cluster('${cluster}', system.one)"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM cluster('${spelled}', system.one)"
