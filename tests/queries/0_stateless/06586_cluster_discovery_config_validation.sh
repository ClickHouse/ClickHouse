#!/usr/bin/env bash
# A `<remote_servers>` entry that has a `<discovery>` subtree is validated while the server reads its
# configuration, so an invalid combination stops the startup instead of producing a broken cluster.
# The rules are in docs/guides/oss/deployment-and-scaling/cluster-discovery.mdx: `<path>` and
# `<multicluster_root_path>` cannot be used together, `<multicluster_root_path>` works only together
# with `<observer/>`, one of the two has to be there, and `<secret>` is the alternative to
# `<password>` and not an addition to it. `<secure>1</secure>` on a cluster that registers itself
# also needs a `tcp_port_secure`, because that is the port the other nodes have to dial.
#
# Every case starts a server of its own with a crafted configuration and reports two things: whether
# the configuration stopped the startup, and the error code that the rejection produced. The server
# rejects the configuration while it reads it, so it never binds a port and never contacts Keeper.
# A server that accepts the configuration and keeps running is reported as `startup_not_stopped`, so
# a log-and-continue regression cannot be mistaken for a rejection. The code names are resolved at
# the end.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_cluster_discovery"
trap 'rm -rf "${work:?}"' EXIT
rm -rf "${work:?}"
mkdir -p "$work"
rows=""

# $1: the name of the case, $2: the body of `<remote_servers>`
check_config()
{
    rm -rf "${work:?}/data" "$work/err.log"
    cat > "$work/config.xml" <<EOF
<clickhouse>
    <logger><level>error</level><errorlog>$work/err.log</errorlog><console>0</console></logger>
    <listen_host>127.0.0.1</listen_host>
    <tcp_port>0</tcp_port>
    <path>$work/data/</path>
    <tmp_path>$work/data/tmp/</tmp_path>
    <user_files_path>$work/data/user_files/</user_files_path>
    <!-- Clusters are only put into discovery mode when a Keeper is configured. Nothing connects to it:
         the configuration is rejected before the first request. -->
    <zookeeper><node><host>127.0.0.1</host><port>1</port></node></zookeeper>
    <remote_servers>$2</remote_servers>
    <users><default><password></password><profile>default</profile><quota>default</quota><networks><ip>127.0.0.1</ip></networks></default></users>
    <profiles><default/></profiles>
    <quotas><default/></quotas>
</clickhouse>
EOF
    # A rejected configuration makes the server exit before it serves anything. `timeout` bounds the
    # other outcome: a server that accepts the configuration and keeps running until it is killed.
    timeout 60 ${CLICKHOUSE_SERVER_BINARY} --config-file="$work/config.xml" > "$work/out.log" 2>&1
    case $? in
        # The startup went through and the server only stopped because it ran into the timeout, or it
        # stopped on its own with a success status: either way the configuration did not reject it.
        124|0) startup=startup_not_stopped ;;
        *) startup=startup_stopped ;;
    esac
    # The configuration loader wraps the error of the cluster, so take the inner code.
    code=$(grep -m1 -oE 'Exception: Code: [0-9]+' "$work/err.log" | grep -oE '[0-9]+$')
    rows="${rows:+$rows, }('$1', '$startup', ${code:-0})"
}

# `<path>` and `<multicluster_root_path>` in one `<discovery>` subtree. The two clusters in front of it
# are valid and have to be accepted: a cluster that registers itself with `<secret>` and
# `<secure>1</secure>`, and an observer that watches a multicluster root. A rejection of either of them
# would report a different code than the one of the third cluster.
check_config path_and_multicluster "
<cd_secure><discovery><path>/cd/one</path><secret>s</secret><secure>1</secure><observer>1</observer></discovery></cd_secure>
<cd_observer><discovery><multicluster_root_path>/cd/root</multicluster_root_path><observer>1</observer></discovery></cd_observer>
<cd_both><discovery><path>/cd/two</path><multicluster_root_path>/cd/root</multicluster_root_path><observer>1</observer></discovery></cd_both>"

# `<password>` and `<secret>` are two ways to authenticate the same connection.
check_config password_and_secret "
<cd_auth><discovery><path>/cd/one</path><password>p</password><secret>s</secret></discovery></cd_auth>"

# A multicluster root is read-only, so the node has to be an observer of it.
check_config multicluster_without_observer "
<cd_mc><discovery><multicluster_root_path>/cd/root</multicluster_root_path></discovery></cd_mc>"

# A `<discovery>` subtree without `<path>` and without `<multicluster_root_path>` names no Keeper node.
check_config without_any_path "
<cd_empty><discovery><secure>0</secure></discovery></cd_empty>"

# A node that registers itself as `<secure>1</secure>` has to advertise a secure port.
check_config secure_without_tcp_port_secure "
<cd_tls><discovery><path>/cd/one</path><secret>s</secret><secure>1</secure></discovery></cd_tls>"

$CLICKHOUSE_CLIENT -q "SELECT c.1, c.2, errorCodeToName(toInt32(c.3)) FROM (SELECT arrayJoin([$rows]) AS c)"
