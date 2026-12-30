#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: the user name is fixed by the configuration of the clusters.

# The grants of the authentication method a user logged in with (`IDENTIFIED WITH ... GRANTS ...`) limit the
# session, but the remote probe of a `Distributed` table authenticates again - with the cluster's configured
# credential or with the inter-server secret - and does not get that limit. Its `modification_hash` in
# `system.tables` must fail closed for such a session, or a credential restricted to some columns of the
# source would observe changes of the columns it cannot read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The user of `test_cluster_one_shard_remote_as_user`.
# The user is configured in the clusters, so it is kept between runs instead of being dropped: a pooled connection of
# `Distributed` keeps the session of a dropped user, and the remote probe through it would fail after the user is
# re-created.
USER_NAME="test_cluster_reader"

${CLICKHOUSE_CLIENT} -q "
    DROP TABLE IF EXISTS d_06524;
    DROP TABLE IF EXISTS t_06524;

    CREATE TABLE t_06524 (x UInt64, secret UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t_06524 VALUES (1, 0);
    CREATE TABLE d_06524 (x UInt64) ENGINE = Distributed(test_cluster_one_shard_remote_as_user, currentDatabase(), t_06524);
    -- The user can read the wrapper and every column of the source, but the credential limits it to one column.
    CREATE USER IF NOT EXISTS ${USER_NAME};
    REVOKE ALL ON *.* FROM ${USER_NAME};
    ALTER USER ${USER_NAME} IDENTIFIED WITH no_password
        GRANTS (SELECT ON ${CLICKHOUSE_DATABASE}.d_06524, SELECT(x) ON ${CLICKHOUSE_DATABASE}.t_06524, SELECT ON system.tables);
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.d_06524 TO ${USER_NAME};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_06524 TO ${USER_NAME};
"

# Without authentication grants the same user gets a hash (see `05899_modification_hash_cluster_reader_roles`).
# That case is not repeated here, so that this test does not depend on a pooled connection.
function check()
{
    ${CLICKHOUSE_CLIENT} --user "$USER_NAME" -q "
        SELECT '$1', modification_hash IS NULL FROM system.tables
        WHERE database = '${CLICKHOUSE_DATABASE}' AND name = 'd_06524'
        SETTINGS prefer_localhost_replica = 1"
}

check 'with authentication grants'

${CLICKHOUSE_CLIENT} -q "
    DROP TABLE d_06524;
    DROP TABLE t_06524;
    ALTER USER ${USER_NAME} IDENTIFIED WITH no_password;
    REVOKE ALL ON *.* FROM ${USER_NAME};
"
