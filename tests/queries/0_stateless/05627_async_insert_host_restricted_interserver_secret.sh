#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the interserver secret requires SSL

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
user="u_05627_${CLICKHOUSE_DATABASE}"

# A shard of a `Distributed` over an interserver secret re-authenticates the initial user against the initial address.
# The user may connect only from the loopback, so the insert must reach the shard with the client's address.
${CLICKHOUSE_CLIENT} --multiquery <<EOF
DROP USER IF EXISTS ${user};
CREATE USER ${user} HOST IP '127.0.0.1', IP '::1' SETTINGS prefer_localhost_replica = 0, distributed_foreground_insert = 1;
CREATE TABLE ${db}.dst (s String) ENGINE = MergeTree ORDER BY s;
CREATE TABLE ${db}.dist (s String) ENGINE = Distributed(test_cluster_interserver_secret, ${db}, dst, 0);
-- A flush runs with the settings of the buffer profile, which write a local shard directly; the view of a definer with
-- the settings above sends the rows to the shard.
CREATE TABLE ${db}.src (s String) ENGINE = Null;
CREATE MATERIALIZED VIEW ${db}.to_dist TO ${db}.dist DEFINER = ${user} SQL SECURITY DEFINER AS SELECT s FROM ${db}.src;
CREATE TABLE ${db}.buf (s String) ENGINE = Buffer(${db}, src, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
GRANT INSERT ON ${db}.* TO ${user};
GRANT SELECT ON ${db}.src TO ${user};
EOF

# An asynchronous insert is flushed in a context of its own, which must keep the client's address.
${CLICKHOUSE_CLIENT} --user "${user}" --query "
    INSERT INTO ${db}.dist
    SETTINGS async_insert = 1, wait_for_async_insert = 1, prefer_localhost_replica = 0, distributed_foreground_insert = 1
    VALUES ('direct')"

# The same through a `Buffer`, whose rows are flushed later under the identity captured from that context.
${CLICKHOUSE_CLIENT} --user "${user}" --query "
    INSERT INTO ${db}.buf SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES ('buffered')"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${db}.buf"

${CLICKHOUSE_CLIENT} --query "SELECT s FROM ${db}.dst ORDER BY s"

# A shard's denial through a materialized view drops the batch, as any denied flush does.
mv_user="u_05627_mv_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} --multiquery <<EOF
DROP USER IF EXISTS ${mv_user};
CREATE USER ${mv_user} SETTINGS prefer_localhost_replica = 0, distributed_foreground_insert = 1;
CREATE TABLE ${db}.mv_src (s String) ENGINE = Null;
CREATE TABLE ${db}.mv_dst (s String) ENGINE = MergeTree ORDER BY s;
CREATE TABLE ${db}.mv_dist (s String) ENGINE = Distributed(test_cluster_interserver_secret, ${db}, mv_dst, 0);
CREATE MATERIALIZED VIEW ${db}.mv TO ${db}.mv_dist DEFINER = ${mv_user} SQL SECURITY DEFINER AS SELECT s FROM ${db}.mv_src;
CREATE TABLE ${db}.mv_buf (s String) ENGINE = Buffer(${db}, mv_src, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
GRANT INSERT ON ${db}.mv_buf TO ${mv_user};
GRANT INSERT, SELECT ON ${db}.mv_src TO ${mv_user};
GRANT INSERT ON ${db}.mv_dist TO ${mv_user};
EOF
${CLICKHOUSE_CLIENT} --user "${mv_user}" --query "INSERT INTO ${db}.mv_buf SETTINGS async_insert = 0 VALUES ('via_view')"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${db}.mv_buf" 2>/dev/null
echo -n "denied by the shard, dropped: "
${CLICKHOUSE_CLIENT} --query "SELECT (SELECT total_rows FROM system.tables WHERE database = '${db}' AND name = 'mv_buf') + (SELECT count() FROM ${db}.mv_dst)"
${CLICKHOUSE_CLIENT} --query "DROP TABLE ${db}.mv"
${CLICKHOUSE_CLIENT} --query "DROP TABLE ${db}.to_dist"

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}"
${CLICKHOUSE_CLIENT} --query "DROP USER ${mv_user}"
