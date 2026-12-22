#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-ordinary-database
# no-replicated-database: this test explicitly creates a Replicated database.

# A coordinated refreshable materialized view stores its Keeper path in its definition at CREATE when the path
# template contains {database} or {table}, so RENAME does not move it, and a CREATE onto the replica znode of
# another view is refused.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# SET FAKE TIME parses the time in the session timezone, so print `next_refresh_time` in the same one.
CLICKHOUSE_CLIENT="`echo "$CLICKHOUSE_CLIENT" | sed 's/--session_timezone[= ][^ ]*//g'`"
CLICKHOUSE_CLIENT="`echo "$CLICKHOUSE_CLIENT --session_timezone Etc/UTC"`"

db="${CLICKHOUSE_DATABASE}_rmv"
root="/test/${CLICKHOUSE_DATABASE}/rmv"

${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none <<EOF
CREATE DATABASE ${db} ENGINE = Replicated('/test/{database}/rmv_keeper_path', 'shard1', 'replica1');
CREATE TABLE ${db}.tgt (i UInt64) ENGINE = ReplicatedMergeTree ORDER BY tuple();
EOF

create_view()
{
    ${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "
        CREATE MATERIALIZED VIEW ${db}.$1
        REFRESH EVERY 1 YEAR SETTINGS refresh_coordination_jitter_ms = 0, keeper_path = '${root}/{database}/{table}', replica_name = '{replica}_{table}'
        APPEND TO ${db}.tgt EMPTY AS SELECT 1 AS i"
}

show_refresh()
{
    ${CLICKHOUSE_CLIENT} -q "
        SELECT replaceAll(extract(create_table_query, 'REFRESH .* APPEND'), '${CLICKHOUSE_DATABASE}', '<db>')
        FROM system.tables WHERE database = '${db}' AND name = '$1' FORMAT TSVRaw"
}

show_znodes()
{
    ${CLICKHOUSE_CLIENT} -q "SELECT arrayStringConcat(groupArray(name), ' ') FROM (SELECT name FROM system.zookeeper WHERE path = '${root}/${db}' ORDER BY name)"
}

echo "-- the stored definition has the expanded path and replica name"
create_view v1
show_refresh v1

echo "-- a view without keeper_path stores none"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "CREATE MATERIALIZED VIEW ${db}.plain REFRESH EVERY 1 YEAR APPEND TO ${db}.tgt EMPTY AS SELECT 1 AS i"
show_refresh plain

echo "-- after RENAME, a new view with the old name is refused"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "RENAME TABLE ${db}.v1 TO ${db}.v1_old"
create_view v1 2>&1 | grep -o -m1 'REPLICA_ALREADY_EXISTS'
show_znodes

echo "-- another replica name cannot join the coordination of the renamed view"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "
    CREATE MATERIALIZED VIEW ${db}.v4
    REFRESH EVERY 1 YEAR SETTINGS refresh_coordination_jitter_ms = 0, keeper_path = '${root}/${db}/v1', replica_name = 'other'
    APPEND TO ${db}.tgt EMPTY AS SELECT 1 AS i" 2>&1 | grep -o -m1 'REPLICA_ALREADY_EXISTS'
${CLICKHOUSE_CLIENT} -q "SELECT arrayStringConcat(groupArray(replaceAll(name, getMacro('replica'), '<replica>')), ' ') FROM (SELECT name FROM system.zookeeper WHERE path = '${root}/${db}/v1/replicas' ORDER BY name)"

echo "-- MODIFY REFRESH keeps keeper_path and replica_name, and cannot change them"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "ALTER TABLE ${db}.v1_old MODIFY REFRESH EVERY 2 YEAR SETTINGS refresh_coordination_jitter_ms = 0, refresh_retries = 1 APPEND"
show_refresh v1_old
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "ALTER TABLE ${db}.v1_old MODIFY REFRESH EVERY 2 YEAR SETTINGS keeper_path = '/other' APPEND" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "ALTER TABLE ${db}.v1_old MODIFY REFRESH EVERY 2 YEAR SETTINGS replica_name = 'other' APPEND" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'

echo "-- after DETACH and ATTACH, the view stays at its znode"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "DETACH TABLE ${db}.v1_old PERMANENTLY"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "ATTACH TABLE ${db}.v1_old"
show_znodes

echo "-- the replica znode holds the UUID of the view"
${CLICKHOUSE_CLIENT} -q "
    SELECT replaceAll(name, getMacro('replica'), '<replica>'), value = (SELECT toString(uuid) FROM system.tables WHERE database = '${db}' AND name = 'v1_old')
    FROM system.zookeeper WHERE path = '${root}/${db}/v1/replicas'"

echo "-- the due refresh of the renamed view completes"
next_refresh_time=$(${CLICKHOUSE_CLIENT} -q "SELECT next_refresh_time FROM system.view_refreshes WHERE database = '${db}' AND view = 'v1_old'")
${CLICKHOUSE_CLIENT} -q "SYSTEM TEST VIEW ${db}.v1_old SET FAKE TIME '${next_refresh_time}'"
${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT VIEW ${db}.v1_old"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM ${db}.tgt"

echo "-- a failed CREATE removes the znodes it created"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "
    CREATE MATERIALIZED VIEW ${db}.v3 REFRESH EVERY 1 YEAR SETTINGS keeper_path = '${root}/{database}/{table}'
    ENGINE = ReplicatedMergeTree ORDER BY i SETTINGS index_granularity = 0 EMPTY AS SELECT 1 AS i" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
show_znodes

echo "-- after DROP SYNC, the name can be used again"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "DROP TABLE ${db}.v1_old SYNC"
create_view v1
show_znodes

echo "-- a repeated assignment takes the last value, and the stored definition keeps only that one"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "
    CREATE MATERIALIZED VIEW ${db}.dup
    REFRESH EVERY 1 YEAR SETTINGS keeper_path = '/unused', keeper_path = '${root}/{database}/{table}', replica_name = 'r_{table}', replica_name = '{replica}_{table}'
    APPEND TO ${db}.tgt EMPTY AS SELECT 1 AS i"
show_refresh dup
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "RENAME TABLE ${db}.dup TO ${db}.dup_old"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "DETACH TABLE ${db}.dup_old PERMANENTLY"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "ATTACH TABLE ${db}.dup_old"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "
    CREATE MATERIALIZED VIEW ${db}.dup2
    REFRESH EVERY 1 YEAR SETTINGS keeper_path = '/unused', keeper_path = '${root}/${db}/dup2'
    APPEND TO ${db}.tgt EMPTY AS SELECT 1 AS i"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "ALTER TABLE ${db}.dup2 MODIFY REFRESH EVERY 2 YEAR APPEND"
show_refresh dup2
show_znodes

${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "DROP DATABASE ${db} SYNC"
