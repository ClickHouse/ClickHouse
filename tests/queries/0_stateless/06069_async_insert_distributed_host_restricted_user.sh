#!/usr/bin/env bash
# Tags: distributed, no-fasttest
# Tag no-fasttest: the interserver `<secret>` requires SSL, which the fast test build does not have.

# Over a cluster with an interserver `<secret>`, the shard authenticates an insert as `initial_user` from
# `initial_address`, checked against the hosts allowed for the user. The flush of an asynchronous insert
# must forward the address of the client that queued it, or a user restricted by `HOST` is rejected.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

U="writer_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -m -q "
    DROP USER IF EXISTS ${U};
    CREATE TABLE target (key UInt64) ENGINE = MergeTree ORDER BY key;
    -- The sharding key routes every row to the second shard, 127.0.0.2, which is not a local address,
    -- so the insert always goes over the interserver connection.
    CREATE TABLE dist (key UInt64) ENGINE = Distributed(test_cluster_interserver_secret, currentDatabase(), target, 1);
    CREATE USER ${U} IDENTIFIED WITH no_password HOST LOCAL;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${U};
"

ins() { ${CLICKHOUSE_CLIENT} --user "${U}" --async_insert "$1" --wait_for_async_insert 1 \
        --distributed_foreground_insert "$2" --prefer_localhost_replica 0 -q "INSERT INTO dist VALUES ($3)"; }

ins 0 1 1   # synchronous
ins 1 1 2   # asynchronous, foreground send
ins 1 0 3   # asynchronous, background send (the default)
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH DISTRIBUTED dist"
${CLICKHOUSE_CLIENT} -q "SELECT key FROM target ORDER BY key"

${CLICKHOUSE_CLIENT} -m -q "
    DROP TABLE dist;
    DROP USER ${U};
"
