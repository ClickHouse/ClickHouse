#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_database_cluster=1"

# A read through a `Cluster` database must apply the row policy of the current user on the remote
# server, like a `Distributed` table does. `prefer_localhost_replica = 0` sends the query over the network.
# `serialize_query_plan = 1` skips row policies on remote server: https://github.com/ClickHouse/ClickHouse/issues/112891

NO_SECRET_DB="${CLICKHOUSE_DATABASE}_no_secret"
WITH_SECRET_DB="${CLICKHOUSE_DATABASE}_with_secret"
TEST_USER="user_06187_${CLICKHOUSE_DATABASE}"
POLICY="policy_06187_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${CLICKHOUSE_DATABASE}.t (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO ${CLICKHOUSE_DATABASE}.t VALUES (1, 'other'), (2, 'mine'), (3, 'mine');
    CREATE DATABASE ${NO_SECRET_DB} ENGINE = Cluster(test_shard_localhost, '${CLICKHOUSE_DATABASE}');
    CREATE DATABASE ${WITH_SECRET_DB} ENGINE = Cluster(test_cluster_interserver_secret, '${CLICKHOUSE_DATABASE}');
    CREATE USER ${TEST_USER} IDENTIFIED WITH no_password;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO ${TEST_USER};
    GRANT SELECT ON ${NO_SECRET_DB}.* TO ${TEST_USER};
    GRANT SELECT ON ${WITH_SECRET_DB}.* TO ${TEST_USER};
    CREATE ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.t USING tenant = 'mine' TO ${TEST_USER};
"

echo '-- cluster without a secret: the user sees only the allowed rows'
${CLICKHOUSE_CLIENT} --user "${TEST_USER}" --query "SELECT id FROM ${NO_SECRET_DB}.t ORDER BY id SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0"

echo '-- cluster with a secret: the user sees only the allowed rows'
${CLICKHOUSE_CLIENT} --user "${TEST_USER}" --query "SELECT DISTINCT id FROM ${WITH_SECRET_DB}.t ORDER BY id SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0"

${CLICKHOUSE_CLIENT} --query "
    DROP DATABASE ${NO_SECRET_DB};
    DROP DATABASE ${WITH_SECRET_DB};
    DROP ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.t;
    DROP USER ${TEST_USER};
"
