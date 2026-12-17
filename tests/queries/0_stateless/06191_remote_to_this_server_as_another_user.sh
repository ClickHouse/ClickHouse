#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `remote('127.0.0.2', ...)` makes the server connect to itself, bypassing the allowed hosts of the user it authenticates
# as, so the server refuses to send a query to itself as a user other than the user of the query.

svc="svc_${CLICKHOUSE_DATABASE}"
bob="bob_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS ${svc}, ${bob};
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t VALUES (1);
    CREATE USER ${svc} IDENTIFIED WITH no_password;
    CREATE USER ${bob} IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT, CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO ${svc};
    GRANT REMOTE ON *.*, CREATE TEMPORARY TABLE ON *.* TO ${svc}, ${bob};
    GRANT SELECT, SHOW COLUMNS ON system.one TO ${svc}, ${bob};
"

# Prints `REFUSED` only for the refusal of a query to this server itself: any other error prints nothing.
function refused()
{
    grep -o -m1 -E '^[0-9]+$|Refusing to send a query to this server itself' | sed 's/^Refusing.*/REFUSED/'
}

function run()
{
    local user=$1
    local query=$2
    $CLICKHOUSE_CLIENT --user "$user" --query "$query" 2>&1 | refused
}

as_svc="remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', ${CLICKHOUSE_DATABASE}, t, '${svc}', '')"

echo "remote() to this server as another user"
run "$bob" "SELECT x FROM ${as_svc}"
run "$bob" "DESCRIBE ${as_svc}"
run "$bob" "INSERT INTO FUNCTION ${as_svc} VALUES (2)"
run "$bob" "SELECT x FROM remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', view(SELECT * FROM ${as_svc}), '${bob}', '')"

echo "remote() to this server as the same user"
run "$svc" "SELECT x FROM ${as_svc}"
run "$svc" "INSERT INTO FUNCTION ${as_svc} VALUES (3)"
run "$svc" "SELECT count() FROM remote('127.0.0.{2,3}:${CLICKHOUSE_PORT_TCP}', ${CLICKHOUSE_DATABASE}, t, '${svc}', '')"

echo "Remote table engine"
# The definition is accepted: the refusal happens when a query is sent over it.
$CLICKHOUSE_CLIENT --query "CREATE TABLE r_default (x UInt64) ENGINE = Remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', ${CLICKHOUSE_DATABASE}, t, '${svc}', '')"
run "default" "SELECT x FROM r_default SETTINGS serialize_query_plan = 0"
run "$svc" "CREATE TABLE r_svc (x UInt64) ENGINE = Remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', ${CLICKHOUSE_DATABASE}, t, '${svc}', '')"
$CLICKHOUSE_CLIENT --query "GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.r_svc TO ${bob}"
# With `serialize_query_plan`, the initiator builds the plan and checks the access to the target table `t` before
# any connection is made, so the query would be refused by that check instead of the refusal of a query to itself.
run "$bob" "SELECT x FROM r_svc SETTINGS serialize_query_plan = 0"
run "$bob" "INSERT INTO r_svc SETTINGS distributed_foreground_insert = 0 VALUES (4)"
run "$bob" "INSERT INTO r_svc SETTINGS distributed_foreground_insert = 1 VALUES (4)"
run "$svc" "INSERT INTO r_svc SETTINGS distributed_foreground_insert = 1 VALUES (5)"
run "$svc" "SELECT count() FROM r_svc"

$CLICKHOUSE_CLIENT --query "SELECT x FROM t ORDER BY x"

# The cluster of a `Replicated` database includes this server. Without `collection_name` it connects as `default`,
# and a named collection created with SQL is written by a user: neither comes from the server configuration.
echo "cluster of a Replicated database"
rdb="rdb_${CLICKHOUSE_DATABASE}"
rdb_nc="rdb_nc_${CLICKHOUSE_DATABASE}"
nc="nc_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "
    DROP DATABASE IF EXISTS ${rdb} SYNC;
    DROP DATABASE IF EXISTS ${rdb_nc} SYNC;
    DROP NAMED COLLECTION IF EXISTS ${nc};
    CREATE NAMED COLLECTION ${nc} AS cluster_username = '${svc}', cluster_password = '';
    CREATE DATABASE ${rdb} ENGINE = Replicated('/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${rdb}', 's1', 'r1');
    CREATE DATABASE ${rdb_nc} ENGINE = Replicated('/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${rdb_nc}', 's1', 'r1')
        SETTINGS collection_name = '${nc}';
"
over_tcp="SETTINGS prefer_localhost_replica = 0"
run "$bob" "SELECT count() FROM cluster('${rdb}', system.one) ${over_tcp}"
run "default" "SELECT count() FROM cluster('${rdb}', system.one) ${over_tcp}"
run "$bob" "SELECT count() FROM cluster('${rdb_nc}', system.one) ${over_tcp}"
run "$svc" "SELECT count() FROM cluster('${rdb_nc}', system.one) ${over_tcp}"

$CLICKHOUSE_CLIENT --query "
    DROP DATABASE ${rdb} SYNC;
    DROP DATABASE ${rdb_nc} SYNC;
    DROP NAMED COLLECTION ${nc};
"

# A named collection from the server configuration that sets the user, when the query overrides none of the credentials.
echo "named collection from the server configuration"
nc_conf="remote_this_server_as_default"
db_conf="db_conf_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "
    DROP DATABASE IF EXISTS ${db_conf};
    CREATE TABLE d_src (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO d_src VALUES (1, 10);
    CREATE TABLE r_conf (dummy UInt8) ENGINE = Remote(${nc_conf}, table = 'one');
    CREATE DATABASE ${db_conf} ENGINE = Remote(${nc_conf});
    CREATE DICTIONARY d_conf (k UInt64, v UInt64) PRIMARY KEY k
        SOURCE(CLICKHOUSE(NAME ${nc_conf} DB '${CLICKHOUSE_DATABASE}' TABLE 'd_src')) LAYOUT(FLAT()) LIFETIME(0);
    GRANT NAMED COLLECTION ON ${nc_conf} TO ${bob};
    GRANT NAMED COLLECTION, SHOW NAMED COLLECTIONS SECRETS ON remote1 TO ${bob};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.r_conf TO ${bob};
    GRANT SELECT ON ${db_conf}.* TO ${bob};
    GRANT dictGet ON ${CLICKHOUSE_DATABASE}.d_conf TO ${bob};
"
run "$bob" "SELECT count() FROM remote(${nc_conf}, table = 'one')"
run "default" "SELECT count() FROM remote(${nc_conf}, table = 'one', user = '${svc}')"
run "$bob" "SELECT count() FROM remote(remote1, database = 'system', table = 'one')"
run "$bob" "SELECT count() FROM r_conf"
run "$bob" "SELECT count() FROM ${db_conf}.one"
run "$bob" "SELECT dictGet('${CLICKHOUSE_DATABASE}.d_conf', 'v', toUInt64(1))"
$CLICKHOUSE_CLIENT --query "DROP DICTIONARY d_conf; DROP DATABASE ${db_conf}; DROP TABLE r_conf"

$CLICKHOUSE_CLIENT --query "DROP TABLE r_default; DROP TABLE r_svc; DROP USER ${svc}, ${bob}"
