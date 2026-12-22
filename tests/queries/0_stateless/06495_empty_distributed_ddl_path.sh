#!/usr/bin/env bash
# An empty `distributed_ddl.path` or `distributed_ddl.replicas_path` is rejected with INVALID_CONFIG_PARAMETER
# instead of aborting the server. The exit code is 318 % 256 = 62.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TESTDIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_empty_distributed_ddl_path"
trap 'rm -rf "$TESTDIR"' EXIT
rm -rf "$TESTDIR"
mkdir -p "$TESTDIR"

echo "<clickhouse><profiles><default/></profiles><users><default><password></password><profile>default</profile><quota>default</quota></default></users><quotas><default/></quotas></clickhouse>" > "$TESTDIR/users.xml"

function check_server()
{
    # The DDL worker is created only when Keeper is configured, it does not need to be reachable.
    rm -rf "$TESTDIR/server"
    mkdir -p "$TESTDIR/server"
    cat > "$TESTDIR/server.xml" <<EOF
<clickhouse>
    <logger><console>1</console></logger>
    <path>$TESTDIR/server/</path>
    <tmp_path>$TESTDIR/server/tmp/</tmp_path>
    <user_files_path>$TESTDIR/server/user_files/</user_files_path>
    <listen_host>127.0.0.1</listen_host>
    <tcp_port>0</tcp_port>
    <user_directories><users_xml><path>$TESTDIR/users.xml</path></users_xml></user_directories>
    <zookeeper>
        <node><host>127.0.0.1</host><port>1</port></node>
        <session_timeout_ms>1000</session_timeout_ms>
        <connection_timeout_ms>100</connection_timeout_ms>
        <operation_timeout_ms>1000</operation_timeout_ms>
    </zookeeper>
    <distributed_ddl><$1></$1></distributed_ddl>
</clickhouse>
EOF
    timeout 60 ${CLICKHOUSE_SERVER_BINARY} --config-file "$TESTDIR/server.xml" > "$TESTDIR/server.out" 2>&1
    local rc=$?
    echo "$1: exit $rc, rejected $(grep -c -m1 -F "distributed_ddl.$1 should not be empty" "$TESTDIR/server.out")"
}

check_server path
check_server replicas_path
