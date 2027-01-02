#!/usr/bin/env bash
# Tags: distributed, no-replicated-database
# Tests that optimize_trivial_view_pushdown_to_distributed respects sql_security_type:
#   1. SQL SECURITY INVOKER: user with SELECT on the view but not on the underlying
#      distributed table must get "Not enough privileges" (privilege check fix).
#   2. SQL SECURITY INVOKER: the access check must be pruned to the columns the outer
#      query actually reads from the view, not every column the view body mentions;
#      matches readImpl, which forwards the outer column list into its inner
#      interpreter and lets the analyzer drop unreferenced columns.
#   3. SQL SECURITY INVOKER: an ALIAS column of the distributed table also requires the
#      grants on the columns its expression reads, with and without the pushdown.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user04257_${CLICKHOUSE_DATABASE}_$RANDOM"
user_alias="user04257_alias_${CLICKHOUSE_DATABASE}_$RANDOM"
db="${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS ${db}.t04257_local;
    DROP TABLE IF EXISTS ${db}.t04257_dist;
    DROP VIEW  IF EXISTS ${db}.v04257_invoker;
    DROP VIEW  IF EXISTS ${db}.v04257_invoker_subset;
    DROP USER  IF EXISTS ${user};

    CREATE TABLE ${db}.t04257_local (id UInt32, secret UInt8 DEFAULT 0)
        ENGINE = MergeTree ORDER BY id;

    CREATE TABLE ${db}.t04257_dist AS ${db}.t04257_local
        ENGINE = Distributed(test_shard_localhost, currentDatabase(), t04257_local);

    INSERT INTO ${db}.t04257_dist (id) VALUES (1), (2), (3);
    SYSTEM FLUSH DISTRIBUTED ${db}.t04257_dist;

    CREATE VIEW ${db}.v04257_invoker SQL SECURITY INVOKER
        AS SELECT id FROM ${db}.t04257_dist;

    CREATE VIEW ${db}.v04257_invoker_subset SQL SECURITY INVOKER
        AS SELECT id, secret FROM ${db}.t04257_dist;

    CREATE USER ${user};
    GRANT SELECT ON ${db}.v04257_invoker        TO ${user};
    GRANT SELECT ON ${db}.v04257_invoker_subset TO ${user};
"

# -------------------------------------------------------------------
# Scenario 1: SQL SECURITY INVOKER — privilege check must fire.
# The user has SELECT on the view but not on t04257_dist, so the
# pushdown path must raise an access-denied exception.
# -------------------------------------------------------------------
echo "=== INVOKER: privilege check ==="
# serialize_query_plan = 0 is set explicitly because the "distributed plan"
# CI shard enables it in the default profile, which triggers a pre-existing
# coordinator-side access check on the substituted shard-local table that is
# unrelated to this optimization.
${CLICKHOUSE_CLIENT} \
    --user "${user}" \
    --query "
        SET enable_parallel_replicas = 0;
        SET prefer_localhost_replica = 0;
        SET serialize_query_plan = 0;
        SET optimize_trivial_view_pushdown_to_distributed = 1;
        SELECT id FROM ${db}.v04257_invoker ORDER BY id;
    " 2>&1 | grep -o "Not enough privileges" | head -1

# -------------------------------------------------------------------
# Scenario 2: SQL SECURITY INVOKER — the access check must be bounded
# to columns the outer query actually reads. View body projects
# `id, secret`; outer reads only `id`; the user holds SELECT(id) but
# not SELECT(secret). Without column pruning, the access check would
# over-require SELECT(secret) and reject the user.
# -------------------------------------------------------------------
${CLICKHOUSE_CLIENT} --query "
    GRANT SELECT(id) ON ${db}.t04257_dist TO ${user};
"

echo "=== INVOKER: access check pruned to outer-referenced columns ==="
${CLICKHOUSE_CLIENT} \
    --user "${user}" \
    --query "
        SET enable_parallel_replicas = 0;
        SET prefer_localhost_replica = 0;
        SET serialize_query_plan = 0;
        SET optimize_trivial_view_pushdown_to_distributed = 1;
        SELECT id FROM ${db}.v04257_invoker_subset ORDER BY id;
    "

# -------------------------------------------------------------------
# Scenario 3: SQL SECURITY NONE — the view runs with the global context
# and is sealed, so it is read through `ReadFromSealedView` and never
# pushed down. A user with SELECT on the view but not on the underlying
# Distributed table must still succeed.
# -------------------------------------------------------------------

# Revoke the per-column grant added in Scenario 2; the user must have
# no direct access to t04257_dist for this scenario to be meaningful.
${CLICKHOUSE_CLIENT} --query "
    REVOKE SELECT ON ${db}.t04257_dist FROM ${user};

    DROP VIEW  IF EXISTS ${db}.v04257_none;
    CREATE VIEW ${db}.v04257_none SQL SECURITY NONE
        AS SELECT id FROM ${db}.t04257_dist;
    GRANT SELECT ON ${db}.v04257_none TO ${user};
"

echo "=== NONE: direct table access denied ==="
${CLICKHOUSE_CLIENT} \
    --user "${user}" \
    --query "
        SET enable_parallel_replicas = 0;
        SET prefer_localhost_replica = 0;
        SELECT id FROM ${db}.t04257_dist ORDER BY id;
    " 2>&1 | grep -o "Not enough privileges" | head -1

echo "=== NONE: view access succeeds ==="
${CLICKHOUSE_CLIENT} \
    --user "${user}" \
    --query "
        SET enable_parallel_replicas = 0;
        SET prefer_localhost_replica = 0;
        SET serialize_query_plan = 0;
        SET optimize_trivial_view_pushdown_to_distributed = 1;
        SELECT id FROM ${db}.v04257_none ORDER BY id;
    "

echo "=== NONE: the view is sealed instead of pushed down ==="
${CLICKHOUSE_CLIENT} \
    --query "
        SET enable_parallel_replicas = 0;
        SET prefer_localhost_replica = 0;
        SET optimize_trivial_view_pushdown_to_distributed = 1;
        SELECT countIf(explain LIKE '%ReadFromSealedView%') AS sealed, countIf(explain LIKE '%ReadFromRemote%') AS remote_reads
        FROM (EXPLAIN SELECT id FROM ${db}.v04257_none);
    "

# -------------------------------------------------------------------
# Scenario 4: SQL SECURITY INVOKER over an ALIAS column of the
# distributed table. The user holds SELECT on the whole local table,
# so the shards cannot deny, and only the coordinator's checks on the
# distributed table can: reading the ALIAS column needs SELECT(str).
# -------------------------------------------------------------------
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${db}.t04257_alias_local (id UInt32, str String, sub_str String ALIAS substring(str, 1, 3))
        ENGINE = MergeTree ORDER BY id;
    INSERT INTO ${db}.t04257_alias_local (id, str) VALUES (1, '0123456');
    CREATE TABLE ${db}.t04257_alias_dist AS ${db}.t04257_alias_local
        ENGINE = Distributed(test_shard_localhost, currentDatabase(), t04257_alias_local);
    CREATE VIEW ${db}.v04257_alias SQL SECURITY INVOKER
        AS SELECT sub_str FROM ${db}.t04257_alias_dist;

    CREATE USER ${user_alias};
    GRANT SELECT ON ${db}.v04257_alias TO ${user_alias};
    GRANT SELECT(sub_str) ON ${db}.t04257_alias_dist TO ${user_alias};
    GRANT SELECT ON ${db}.t04257_alias_local TO ${user_alias};
"

read_alias_view()
{
    ${CLICKHOUSE_CLIENT} \
        --user "${user_alias}" \
        --query "
            SET enable_parallel_replicas = 0;
            SET prefer_localhost_replica = 0;
            SET serialize_query_plan = 0;
            SET optimize_trivial_view_pushdown_to_distributed = $1;
            SELECT sub_str FROM ${db}.v04257_alias;
        " 2>&1 | grep -o "Not enough privileges\|^[0-9]*$" | head -1
}

echo "=== INVOKER: ALIAS column without the grant on its source column ==="
read_alias_view 1
read_alias_view 0

${CLICKHOUSE_CLIENT} --query "
    GRANT SELECT(str) ON ${db}.t04257_alias_dist TO ${user_alias};
"

echo "=== INVOKER: ALIAS column with the grant on its source column ==="
read_alias_view 1
read_alias_view 0

${CLICKHOUSE_CLIENT} --query "
    DROP VIEW  IF EXISTS ${db}.v04257_invoker;
    DROP VIEW  IF EXISTS ${db}.v04257_invoker_subset;
    DROP VIEW  IF EXISTS ${db}.v04257_none;
    DROP VIEW  IF EXISTS ${db}.v04257_alias;
    DROP TABLE IF EXISTS ${db}.t04257_dist;
    DROP TABLE IF EXISTS ${db}.t04257_local;
    DROP TABLE IF EXISTS ${db}.t04257_alias_dist;
    DROP TABLE IF EXISTS ${db}.t04257_alias_local;
    DROP USER  IF EXISTS ${user};
    DROP USER  IF EXISTS ${user_alias};
"
