#!/usr/bin/env bash
# Tags: no-parallel, no-parallel-replicas
# no-parallel: the user name is fixed by the configuration of the clusters.
# no-parallel-replicas: the test sets the parallel-replica settings itself.

# A cluster connection without an inter-server secret authenticates again as the configured user, and the new
# session enables the default roles of that user. If the caller is the same user but has changed its roles with
# `SET ROLE`, the reader has other grants and row policies than the caller, so a modification hash that relies
# on "the reader is the caller" must fail closed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The user of `test_cluster_one_shard_remote_as_user` and `test_cluster_one_shard_local_as_user`.
# The user is configured in the clusters, so it and its role are kept between runs instead of being dropped: a pooled
# connection of `Distributed` keeps the session of the user with the roles it enabled at login, and the remote probe
# through it would fail after the user or the role is re-created.
USER_NAME="test_cluster_reader"
ROLE_NAME="r_05899"

${CLICKHOUSE_CLIENT} -q "
    DROP TABLE IF EXISTS d_05899;
    DROP TABLE IF EXISTS t_05899;
    DROP TABLE IF EXISTS t_full_05899;

    CREATE TABLE t_05899 (x UInt64, secret UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t_05899 VALUES (1, 0);
    CREATE TABLE d_05899 (x UInt64) ENGINE = Distributed(test_cluster_one_shard_remote_as_user, currentDatabase(), t_05899);
    CREATE TABLE t_full_05899 (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t_full_05899 VALUES (1);

    CREATE USER IF NOT EXISTS ${USER_NAME};
    ALTER USER ${USER_NAME} IDENTIFIED WITH no_password DEFAULT ROLE ALL;
    REVOKE ALL ON *.* FROM ${USER_NAME};
    CREATE ROLE IF NOT EXISTS ${ROLE_NAME};
    REVOKE ALL ON *.* FROM ${ROLE_NAME};
    -- Without the role the user reads the wrapper and only one column of its source.
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.d_05899 TO ${USER_NAME};
    GRANT SELECT(x) ON ${CLICKHOUSE_DATABASE}.t_05899 TO ${USER_NAME};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_full_05899 TO ${USER_NAME};
    -- The role, enabled by default, adds the rest of the source.
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_05899 TO ${ROLE_NAME};
    GRANT ${ROLE_NAME} TO ${USER_NAME};
"

function check()
{
    local label=$1 set_role=$2 table=$3 settings=$4
    ${CLICKHOUSE_CLIENT} --user "$USER_NAME" -q "
        ${set_role};
        SELECT '$label', modification_hash IS NULL FROM system.tables
        WHERE database = '${CLICKHOUSE_DATABASE}' AND name = '$table'
        SETTINGS ${settings}"
}

# The remote probe of a `Distributed` table runs as the same user with its default roles. After `SET ROLE NONE`
# the caller cannot read `secret`, but the probe would still report the hash of the whole source.
check 'Distributed, default roles' 'SET ROLE DEFAULT' d_05899 'prefer_localhost_replica = 1'
check 'Distributed, no roles' 'SET ROLE NONE' d_05899 'prefer_localhost_replica = 1'

# A `MergeTree` table read with parallel replicas over TCP: the replica is this server, connected as the same user.
# Any TCP read fails closed, because the reader loads the current profile of the user in a new session.
PARALLEL_REPLICAS="allow_experimental_parallel_reading_from_replicas = 1, parallel_replicas_mode = 'read_tasks', automatic_parallel_replicas_mode = 0,
    parallel_replicas_local_plan = 1, max_execution_time_leaf = 0, cluster_for_parallel_replicas = 'test_cluster_one_shard_local_as_user'"
check 'parallel replicas over TCP, default roles' 'SET ROLE DEFAULT' t_full_05899 "${PARALLEL_REPLICAS}, parallel_replicas_prefer_local_replica = 0"
check 'parallel replicas over TCP, no roles' 'SET ROLE NONE' t_full_05899 "${PARALLEL_REPLICAS}, parallel_replicas_prefer_local_replica = 0"
# The in-process local plan reads under the caller's own context, whatever its roles are.
check 'local plan, no roles' 'SET ROLE NONE' t_full_05899 "${PARALLEL_REPLICAS}, parallel_replicas_prefer_local_replica = 1"

${CLICKHOUSE_CLIENT} -q "
    DROP TABLE d_05899;
    DROP TABLE t_05899;
    DROP TABLE t_full_05899;
    REVOKE ALL ON *.* FROM ${USER_NAME};
    REVOKE ALL ON *.* FROM ${ROLE_NAME};
"
