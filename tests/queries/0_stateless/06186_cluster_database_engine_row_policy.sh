#!/usr/bin/env bash
# Tags: no-fasttest
# A `Cluster` database must apply the row policies of the current user when a shard is read over the network,
# exactly like a `Distributed` table over the same cluster, also for policies of roles and over an inter-server secret.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}"
USER="user_${CLICKHOUSE_DATABASE}"
USER_ROLES="user_roles_${CLICKHOUSE_DATABASE}"
ROLE_A="role_a_${CLICKHOUSE_DATABASE}"
ROLE_B="role_b_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -m -q "
    DROP ROW POLICY IF EXISTS p_mine ON ${DB}.t;
    DROP ROW POLICY IF EXISTS p_a ON ${DB}.r;
    DROP ROW POLICY IF EXISTS p_b ON ${DB}.r;
    DROP DATABASE IF EXISTS ${DB}_cl;
    DROP DATABASE IF EXISTS ${DB}_cl_shards;
    DROP DATABASE IF EXISTS ${DB}_cl_secret;
    DROP TABLE IF EXISTS t_dist;
    DROP TABLE IF EXISTS t;
    DROP TABLE IF EXISTS r;
    DROP USER IF EXISTS ${USER}, ${USER_ROLES};
    DROP ROLE IF EXISTS ${ROLE_A}, ${ROLE_B};
    "
}

cleanup

$CLICKHOUSE_CLIENT --enable_database_cluster=1 -m -q "
CREATE TABLE t (id UInt32, tenant String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, 'other'), (2, 'mine'), (3, 'mine');
CREATE TABLE t_dist AS t ENGINE = Distributed(test_shard_localhost, ${DB}, t);
CREATE TABLE r (id UInt32, tenant String) ENGINE = MergeTree ORDER BY id;
INSERT INTO r VALUES (1, 'a'), (2, 'b'), (3, 'c');

CREATE DATABASE ${DB}_cl ENGINE = Cluster(test_shard_localhost, '${DB}');
CREATE DATABASE ${DB}_cl_shards ENGINE = Cluster(test_cluster_two_shards, '${DB}');
CREATE DATABASE ${DB}_cl_secret ENGINE = Cluster(test_cluster_interserver_secret, '${DB}');

CREATE USER ${USER} IDENTIFIED WITH no_password;
GRANT SELECT ON ${DB}.* TO ${USER};
GRANT SELECT ON ${DB}_cl.* TO ${USER};
GRANT SELECT ON ${DB}_cl_shards.* TO ${USER};
GRANT SELECT ON ${DB}_cl_secret.* TO ${USER};
CREATE ROW POLICY p_mine ON ${DB}.t FOR SELECT USING tenant = 'mine' TO ${USER};

CREATE ROLE ${ROLE_A};
CREATE ROLE ${ROLE_B};
GRANT SELECT ON ${DB}.* TO ${ROLE_A}, ${ROLE_B};
GRANT SELECT ON ${DB}_cl.* TO ${ROLE_A}, ${ROLE_B};
CREATE ROW POLICY p_a ON ${DB}.r FOR SELECT USING tenant = 'a' TO ${ROLE_A};
CREATE ROW POLICY p_b ON ${DB}.r FOR SELECT USING tenant = 'b' TO ${ROLE_B};
CREATE USER ${USER_ROLES} IDENTIFIED WITH no_password;
GRANT ${ROLE_A}, ${ROLE_B} TO ${USER_ROLES};
ALTER USER ${USER_ROLES} DEFAULT ROLE ALL;
"

SETTINGS="SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0"

echo '-- local replica'
$CLICKHOUSE_CLIENT --user "${USER}" -q "SELECT id FROM ${DB}_cl.t ORDER BY id SETTINGS prefer_localhost_replica = 1"

echo '-- Distributed, remote replica'
$CLICKHOUSE_CLIENT --user "${USER}" -q "SELECT id FROM t_dist ORDER BY id ${SETTINGS}"

echo '-- remote replica'
$CLICKHOUSE_CLIENT --user "${USER}" -q "SELECT id FROM ${DB}_cl.t ORDER BY id ${SETTINGS}"

echo '-- two shards'
$CLICKHOUSE_CLIENT --user "${USER}" -q "SELECT id FROM ${DB}_cl_shards.t ORDER BY id ${SETTINGS}"

echo '-- two shards with an inter-server secret'
$CLICKHOUSE_CLIENT --user "${USER}" -q "SELECT id FROM ${DB}_cl_secret.t ORDER BY id ${SETTINGS}" 2>&1

echo '-- policies of the default roles'
$CLICKHOUSE_CLIENT --user "${USER_ROLES}" -q "SELECT tenant FROM ${DB}_cl.r ORDER BY tenant ${SETTINGS}"

echo '-- policies of the role set with SET ROLE'
$CLICKHOUSE_CLIENT --user "${USER_ROLES}" -m -q "
SET ROLE ${ROLE_A};
SELECT tenant FROM ${DB}_cl.r ORDER BY tenant ${SETTINGS};
"

cleanup
