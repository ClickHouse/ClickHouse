#!/usr/bin/env bash
# Tags: distributed, no-fasttest
# Tag no-fasttest: the interserver `<secret>` requires SSL, which the fast test build does not have.

# Over a cluster with an interserver `<secret>`, the shard authenticates an insert as `initial_user` from
# `initial_address`, checked against the hosts allowed for the user. The flush of an asynchronous insert
# must forward the initial address of the query that queued it, or a user restricted by `HOST` is rejected.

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
    CREATE TABLE dist2 (key UInt64) ENGINE = Distributed(test_cluster_interserver_secret, currentDatabase(), target, 1);
    -- A job of a QueryRunner has no current address, only the initial address of the submitting query.
    CREATE TABLE runner (query String) ENGINE = QueryRunner SETTINGS mode = 'synchronous';
    CREATE USER ${U} IDENTIFIED WITH no_password HOST LOCAL;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${U};
"

ins() { ${CLICKHOUSE_CLIENT} --user "${U}" --async_insert "$1" --wait_for_async_insert 1 \
        --distributed_foreground_insert "$2" --prefer_localhost_replica 0 -q "INSERT INTO dist VALUES ($3)"; }

ins 0 1 1   # synchronous
ins 1 1 2   # asynchronous, foreground send
ins 1 0 3   # asynchronous, background send (the default)
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH DISTRIBUTED dist"

# asynchronous, from a QueryRunner job
${CLICKHOUSE_CLIENT} --user "${U}" -q "INSERT INTO runner VALUES ('INSERT INTO ${CLICKHOUSE_DATABASE}.dist SETTINGS async_insert = 1, wait_for_async_insert = 1, distributed_foreground_insert = 1, prefer_localhost_replica = 0 VALUES (4)')"

# asynchronous, from two client addresses queued at the same time: one flush per address, each forwarding its own
for H in 127.0.0.1 ::1; do
    if [ "$H" = "::1" ]; then KEY=6; else KEY=5; fi
    ${CLICKHOUSE_CLIENT_BINARY} --host "$H" --port "${CLICKHOUSE_PORT_TCP}" --database "${CLICKHOUSE_DATABASE}" --user "${U}" \
        --async_insert 1 --wait_for_async_insert 0 --async_insert_use_adaptive_busy_timeout 0 \
        --async_insert_busy_timeout_min_ms 600000 --async_insert_busy_timeout_max_ms 600000 \
        --async_insert_max_query_number 1000 --async_insert_max_data_size 10000000 \
        --distributed_foreground_insert 1 --prefer_localhost_replica 0 -q "INSERT INTO dist2 VALUES (${KEY})"
done
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE dist2"
# With asynchronous inserts on by default, the shard queues the forwarded inserts with the same busy timeout.
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE target"

${CLICKHOUSE_CLIENT} -q "SELECT key FROM target ORDER BY key"

${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} -q "
    SELECT count(DISTINCT initial_address) FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND query_kind = 'AsyncInsertFlush'
        AND user = '${U}' AND has(databases, currentDatabase()) AND has(tables, currentDatabase() || '.dist2')"

${CLICKHOUSE_CLIENT} -m -q "
    DROP TABLE dist;
    DROP TABLE dist2;
    DROP TABLE runner;
    DROP USER ${U};
"
