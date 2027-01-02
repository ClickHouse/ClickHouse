#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -u

local_settings=(
    --prefer_localhost_replica=1
    --fallback_to_stale_replicas_for_distributed_queries=0
    --max_replica_delay_for_distributed_queries=1)

remote_settings=(
    --prefer_localhost_replica=0
    --fallback_to_stale_replicas_for_distributed_queries=0
    --max_replica_delay_for_distributed_queries=1)

expect_stale_error()
{
    local label="$1"
    shift

    local output
    if output=$(${CLICKHOUSE_CLIENT} "$@" 2>&1); then
        echo "FAIL: ${label} should have raised ALL_REPLICAS_ARE_STALE" >&2
        exit 1
    fi

    if ! grep -q -E "ALL_REPLICAS_ARE_STALE|Code: 369" <<< "$output"; then
        echo "FAIL: ${label} raised an unexpected error:" >&2
        echo "$output" >&2
        exit 1
    fi
}

expect_success()
{
    local label="$1"
    shift

    local output
    if ! output=$(${CLICKHOUSE_CLIENT} --send_logs_level=error "$@" 2>&1); then
        echo "FAIL: ${label} should have succeeded:" >&2
        echo "$output" >&2
        exit 1
    fi
    echo "${label}: ${output}"
}

# Waits until a replica falls behind the other one by at least 2 seconds.
wait_stale()
{
    local table="$1"
    local delay_ready=0
    for _ in {1..30}; do
        delay_ready=$(${CLICKHOUSE_CLIENT} --query="SELECT count() FROM system.replicas WHERE database = currentDatabase() AND table = '${table}' AND absolute_delay >= 2" 2>/dev/null || true)
        if [[ "$delay_ready" == "1" ]]; then
            return
        fi

        sleep 1
    done

    echo "FAIL: ${table} did not become stale" >&2
    ${CLICKHOUSE_CLIENT} --query="SELECT database, table, absolute_delay, queue_size FROM system.replicas WHERE database = currentDatabase() AND table = '${table}'" >&2 || true
    exit 1
}

inner_table=""
owner_user="owner_${CLICKHOUSE_DATABASE}"
reader_user="reader_${CLICKHOUSE_DATABASE}"

# Resume only the replicas paused by this test: other tests running on the same server can keep theirs paused.
# The tables are dropped together with the database of the test.
cleanup()
{
    # A user cannot be dropped while it is the definer of a view.
    ${CLICKHOUSE_CLIENT} --query="DROP VIEW IF EXISTS definer_view_private_source, definer_view_replicated2" >/dev/null 2>&1 || true
    ${CLICKHOUSE_CLIENT} --query="DROP USER IF EXISTS ${owner_user}, ${reader_user}" >/dev/null 2>&1 || true
    ${CLICKHOUSE_CLIENT} --query="SYSTEM START REPLICATION QUEUES replicated2" >/dev/null 2>&1 || true
    if [[ -n "${inner_table}" ]]; then
        ${CLICKHOUSE_CLIENT} --query="SYSTEM START REPLICATION QUEUES \`${inner_table}\`" >/dev/null 2>&1 || true
    fi
}

trap cleanup EXIT

${CLICKHOUSE_CLIENT} -n --query="
    CREATE TABLE replicated1 (n UInt64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/04256_stale_delay_test', 'r1')
        ORDER BY n;

    CREATE TABLE replicated2 (n UInt64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/04256_stale_delay_test', 'r2')
        ORDER BY n;

    CREATE VIEW view_replicated2 AS SELECT * FROM replicated2;

    CREATE TABLE distributed_replicated2 AS replicated2
        ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'replicated2');

    CREATE TABLE distributed_view_replicated2 AS replicated2
        ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'view_replicated2');

    SYSTEM STOP REPLICATION QUEUES replicated2;
    INSERT INTO replicated1 VALUES (1), (2), (3);
    SYSTEM SYNC REPLICA replicated2 PULL;"

wait_stale replicated2

# ── Local path (prefer_localhost_replica=1) ──────────────────────────────────
# The executing node is itself a replica; delay check happens in
# SelectStreamFactory::createForShardImpl.

expect_stale_error "[local] distributed_replicated2" "${local_settings[@]}" --query="SELECT * FROM distributed_replicated2"
expect_stale_error "[local] distributed_view_replicated2" "${local_settings[@]}" --query="SELECT count() FROM distributed_view_replicated2"

# ── Remote path (prefer_localhost_replica=0) ─────────────────────────────────
# The coordinator asks the replica for its table status via TablesStatusRequest;
# delay check happens in TCPHandler::processTablesStatusRequest.

expect_stale_error "[remote] distributed_replicated2" "${remote_settings[@]}" --query="SELECT * FROM distributed_replicated2"
expect_stale_error "[remote] distributed_view_replicated2" "${remote_settings[@]}" --query="SELECT count() FROM distributed_view_replicated2"

# ── Lazy path (stale local view, another replica, fallback to stale allowed) ──
# The shard is read lazily by ReadFromRemote::addLazyPipe, which must accept a view over a
# replicated table. The other replica is this server as well, so it is stale too and the
# query falls back to the stale local replica.

${CLICKHOUSE_CLIENT} --query="
    CREATE TABLE distributed_two_replicas_view_replicated2 AS replicated2
        ENGINE = Distributed('test_cluster_one_shard_two_replicas', currentDatabase(), 'view_replicated2')"

expect_success "[lazy] distributed_two_replicas_view_replicated2" \
    --prefer_localhost_replica=1 \
    --fallback_to_stale_replicas_for_distributed_queries=1 \
    --max_replica_delay_for_distributed_queries=1 \
    --query="SELECT count() FROM distributed_two_replicas_view_replicated2"

# ── View calling a parameterized view ────────────────────────────────────────
# The call is qualified: an unqualified one is resolved in the current database, which is not
# the database of the test on the remote path.

${CLICKHOUSE_CLIENT} -n --query="
    CREATE VIEW parameterized_view_replicated2 AS SELECT n FROM replicated2 WHERE n >= {x:UInt64};

    CREATE VIEW view_parameterized_view_replicated2 AS SELECT n FROM ${CLICKHOUSE_DATABASE}.parameterized_view_replicated2(x = 0);

    CREATE TABLE distributed_view_parameterized_view_replicated2 AS replicated2
        ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'view_parameterized_view_replicated2');"

expect_stale_error "[local] distributed_view_parameterized_view_replicated2" "${local_settings[@]}" --query="SELECT count() FROM distributed_view_parameterized_view_replicated2"
expect_stale_error "[remote] distributed_view_parameterized_view_replicated2" "${remote_settings[@]}" --query="SELECT count() FROM distributed_view_parameterized_view_replicated2"

# ── Parameterized view whose argument chooses the source database ────────────
# The table that the parameterized view reads is known only with the arguments of its call.

${CLICKHOUSE_CLIENT} -n --query="
    CREATE VIEW parameterized_database_view AS SELECT n FROM {db:Identifier}.replicated2;

    CREATE VIEW view_parameterized_database_view AS SELECT n FROM ${CLICKHOUSE_DATABASE}.parameterized_database_view(db = '${CLICKHOUSE_DATABASE}');

    CREATE TABLE distributed_view_parameterized_database_view AS replicated2
        ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'view_parameterized_database_view');"

expect_stale_error "[local] distributed_view_parameterized_database_view" "${local_settings[@]}" --query="SELECT count() FROM distributed_view_parameterized_database_view"
expect_stale_error "[remote] distributed_view_parameterized_database_view" "${remote_settings[@]}" --query="SELECT count() FROM distributed_view_parameterized_database_view"

# The same with the database given by an alias of the calling view.

${CLICKHOUSE_CLIENT} -n --query="
    CREATE VIEW view_parameterized_database_view_alias AS WITH '${CLICKHOUSE_DATABASE}' AS d SELECT n FROM ${CLICKHOUSE_DATABASE}.parameterized_database_view(db = d);

    CREATE TABLE distributed_view_parameterized_database_view_alias AS replicated2
        ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'view_parameterized_database_view_alias');"

expect_stale_error "[local] distributed_view_parameterized_database_view_alias" "${local_settings[@]}" --query="SELECT count() FROM distributed_view_parameterized_database_view_alias"
expect_stale_error "[remote] distributed_view_parameterized_database_view_alias" "${remote_settings[@]}" --query="SELECT count() FROM distributed_view_parameterized_database_view_alias"

# ── Common table expression shadowing the stale table ────────────────────────
# The view reads only its common table expression, not the table of the same name. Changing the
# comment of the view reloads it from its stored definition.

${CLICKHOUSE_CLIENT} -n --query="
    CREATE VIEW view_cte_shadowing_replicated2 AS WITH replicated2 AS (SELECT toUInt64(42) AS n) SELECT n FROM replicated2;
    ALTER TABLE view_cte_shadowing_replicated2 MODIFY COMMENT 'reload';

    CREATE TABLE distributed_view_cte_shadowing_replicated2 AS replicated2
        ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'view_cte_shadowing_replicated2');"

expect_success "[local] distributed_view_cte_shadowing_replicated2" "${local_settings[@]}" --query="SELECT n FROM distributed_view_cte_shadowing_replicated2"
expect_success "[remote] distributed_view_cte_shadowing_replicated2" "${remote_settings[@]}" --query="SELECT n FROM distributed_view_cte_shadowing_replicated2"

# ── Materialized view with a stale inner table and a non-replicated source ───
# Reading a materialized view reads its target, so the stale inner table must be detected
# even though it is not among the referential dependencies of the view.

${CLICKHOUSE_CLIENT} -n --query="
    CREATE TABLE mv_source (n UInt64) ENGINE = MergeTree ORDER BY n;

    -- The other replica of the inner table, created the same way, so that both have the same settings.
    CREATE MATERIALIZED VIEW mv_with_inner_replica1
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/04256_stale_delay_test_mv_inner', 'r1')
        ORDER BY n
        AS SELECT n FROM mv_source;

    CREATE MATERIALIZED VIEW mv_with_inner
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/04256_stale_delay_test_mv_inner', 'r2')
        ORDER BY n
        AS SELECT n FROM mv_source;

    CREATE TABLE distributed_mv_with_inner AS mv_source
        ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'mv_with_inner');"

inner_table=$(${CLICKHOUSE_CLIENT} --query="SELECT concat('.inner_id.', toString(uuid)) FROM system.tables WHERE database = currentDatabase() AND name = 'mv_with_inner'")

${CLICKHOUSE_CLIENT} -n --query="
    SYSTEM STOP REPLICATION QUEUES \`${inner_table}\`;
    INSERT INTO mv_with_inner_replica1 VALUES (1), (2), (3);
    SYSTEM SYNC REPLICA \`${inner_table}\` PULL;"

wait_stale "${inner_table}"

expect_stale_error "[local] distributed_mv_with_inner" "${local_settings[@]}" --query="SELECT count() FROM distributed_mv_with_inner"
expect_stale_error "[remote] distributed_mv_with_inner" "${remote_settings[@]}" --query="SELECT count() FROM distributed_mv_with_inner"

# ── Materialized view TO a healthy target, populated from a stale source ─────
# The source only populates the target, reading the view does not read it.

${CLICKHOUSE_CLIENT} -n --query="
    CREATE TABLE mv_target (n UInt64) ENGINE = MergeTree ORDER BY n;
    INSERT INTO mv_target VALUES (1), (2);

    CREATE MATERIALIZED VIEW mv_to_target TO mv_target AS SELECT n FROM replicated2;

    CREATE TABLE distributed_mv_to_target AS mv_target
        ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'mv_to_target');"

expect_success "[local] distributed_mv_to_target" "${local_settings[@]}" --query="SELECT count() FROM distributed_mv_to_target"
expect_success "[remote] distributed_mv_to_target" "${remote_settings[@]}" --query="SELECT count() FROM distributed_mv_to_target"

# ── Scalar subquery returning an array ───────────────────────────────────────
# Such a scalar is normally replaced with a lookup of its result, which does not keep the subquery.

${CLICKHOUSE_CLIENT} -n --query="
    CREATE VIEW view_array_scalar_replicated2 AS SELECT (SELECT groupArray(n) FROM replicated2) AS a;

    CREATE TABLE distributed_view_array_scalar_replicated2 (a Array(UInt64))
        ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'view_array_scalar_replicated2');"

expect_stale_error "[local] distributed_view_array_scalar_replicated2" "${local_settings[@]}" --query="SELECT count() FROM distributed_view_array_scalar_replicated2"
expect_stale_error "[remote] distributed_view_array_scalar_replicated2" "${remote_settings[@]}" --query="SELECT count() FROM distributed_view_array_scalar_replicated2"

# ── SQL SECURITY INVOKER view inside a SQL SECURITY DEFINER view ─────────────
# The inner view runs as the definer of the outer one, so the reader needs grants only on the outer view.

${CLICKHOUSE_CLIENT} -n --query="
    CREATE USER ${owner_user} IDENTIFIED WITH no_password;
    CREATE USER ${reader_user} IDENTIFIED WITH no_password;

    CREATE TABLE private_source (n UInt64) ENGINE = MergeTree ORDER BY n;
    INSERT INTO private_source VALUES (42);

    CREATE VIEW invoker_view_private_source SQL SECURITY INVOKER AS SELECT n FROM private_source;
    CREATE VIEW definer_view_private_source DEFINER = ${owner_user} SQL SECURITY DEFINER AS SELECT n FROM invoker_view_private_source;
    CREATE TABLE distributed_definer_view_private_source (n UInt64)
        ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'definer_view_private_source');

    CREATE VIEW invoker_view_replicated2 SQL SECURITY INVOKER AS SELECT n FROM replicated2;
    CREATE VIEW definer_view_replicated2 DEFINER = ${owner_user} SQL SECURITY DEFINER AS SELECT n FROM invoker_view_replicated2;
    CREATE TABLE distributed_definer_view_replicated2 (n UInt64)
        ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'definer_view_replicated2');

    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.private_source TO ${owner_user};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.invoker_view_private_source TO ${owner_user};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.replicated2 TO ${owner_user};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.invoker_view_replicated2 TO ${owner_user};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.definer_view_private_source TO ${reader_user};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.distributed_definer_view_private_source TO ${reader_user};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.definer_view_replicated2 TO ${reader_user};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.distributed_definer_view_replicated2 TO ${reader_user};"

expect_success "[local] distributed_definer_view_private_source" "${local_settings[@]}" --user="${reader_user}" --query="SELECT n FROM distributed_definer_view_private_source"
expect_success "[remote] distributed_definer_view_private_source" "${remote_settings[@]}" --user="${reader_user}" --query="SELECT n FROM distributed_definer_view_private_source"
expect_stale_error "[local] distributed_definer_view_replicated2" "${local_settings[@]}" --user="${reader_user}" --query="SELECT count() FROM distributed_definer_view_replicated2"
expect_stale_error "[remote] distributed_definer_view_replicated2" "${remote_settings[@]}" --user="${reader_user}" --query="SELECT count() FROM distributed_definer_view_replicated2"

# ── View whose query needs a setting of the reading query ────────────────────
# The status request of the remote path does not carry the settings of the query, so the query of
# the view cannot be analyzed there. The view must still be readable.

${CLICKHOUSE_CLIENT} --enable_funnel_functions=1 -n --query="
    CREATE TABLE funnel_source (n UInt64) ENGINE = MergeTree ORDER BY n;
    INSERT INTO funnel_source VALUES (1);

    CREATE VIEW view_needs_setting AS SELECT sequenceNextNode('forward', 'head')(toDateTime(n), toString(n), n = 1) AS next FROM funnel_source;

    CREATE TABLE distributed_view_needs_setting (next Nullable(String))
        ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'view_needs_setting');"

expect_success "[local] distributed_view_needs_setting" "${local_settings[@]}" --enable_funnel_functions=1 --query="SELECT count() FROM distributed_view_needs_setting"
expect_success "[remote] distributed_view_needs_setting" "${remote_settings[@]}" --enable_funnel_functions=1 --query="SELECT count() FROM distributed_view_needs_setting"

# ── Views sharing ancestors ──────────────────────────────────────────────────
# Each view reads the two previous ones, so the number of paths to replicated2 grows
# exponentially. Each table must be visited once, otherwise the check never finishes.

${CLICKHOUSE_CLIENT} -n --query="
    CREATE VIEW shared_view_0 AS SELECT n FROM replicated2;
    CREATE VIEW shared_view_1 AS SELECT n FROM replicated2;"

for i in {2..30}; do
    ${CLICKHOUSE_CLIENT} --query="CREATE VIEW shared_view_${i} AS SELECT n FROM shared_view_$((i - 1)) UNION ALL SELECT n FROM shared_view_$((i - 2))"
done

${CLICKHOUSE_CLIENT} --query="
    CREATE TABLE distributed_shared_view AS replicated2
        ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'shared_view_30')"

expect_stale_error "[local] distributed_shared_view" "${local_settings[@]}" --query="SELECT count() FROM distributed_shared_view"
expect_stale_error "[remote] distributed_shared_view" "${remote_settings[@]}" --query="SELECT count() FROM distributed_shared_view"
