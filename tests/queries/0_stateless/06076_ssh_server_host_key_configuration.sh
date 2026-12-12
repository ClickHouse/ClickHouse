#!/usr/bin/env bash
# Tags: no-fasttest, linux
# Tag no-fasttest: the fasttest build has no libssh, so the SSH endpoint is compiled out and reports
#   SUPPORT_IS_DISABLED instead of looking at the host key at all (tests/config/install.sh links
#   config.d/ssh.xml only outside fasttest).
# Tag linux: the SSH endpoint exists only under `#if USE_SSH && defined(OS_LINUX)`
#   (programs/server/Server.cpp:4946); on Darwin and FreeBSD tcp_ssh_port reports SUPPORT_IS_DISABLED
#   before any host key is looked at, so the host-key branches below are not reachable there.
#
# The SSH endpoint takes its host key from the <ssh_server> section of the server configuration, and
# host_rsa_key, host_ecdsa_key and host_ed25519_key are alternatives: see the section "Server
# configuration" of docs/concepts/features/connect-to-clickhouse/protocols/ssh.mdx, which shows
# host_rsa_key active with the other two commented out, and says that "The host key is an integral
# part of a SSH protocol". So naming none of the three is a configuration error, while naming any one
# of them initializes the endpoint and that key is then loaded.
#
# No SQL statement can change that section, so each case starts a server of its own with
# `clickhouse server --config-file=`, the way 06042_encryption_codecs_config_validation.sh does, and
# writes down whether the server refused to start and which error code it reported. The cases run one
# after another rather than at the same time: instrumented servers starting together spend about five
# times longer merging their coverage profile pool than they need to start.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work="$(cd "$CLICKHOUSE_TMP" && pwd)/${CLICKHOUSE_DATABASE}_06076"
rm -rf "$work"
mkdir -p "$work"
trap 'rm -rf "$work"' EXIT

# A readable file that holds no key at all, so loading it as a host key has to fail.
echo "this file is not a host key" > "$work/not_a_key"

# $1: the name of the case. $2: the body of its <ssh_server> element.
# Starts a server with that configuration and writes down whether it refused to start and which error
# code it reported. The rest of the configuration is minimal: tcp_ssh_port is the only port, so the
# SSH endpoint is the only one the server creates, it is 0, so the endpoint takes a free port from the
# operating system and shares none with anything else, and listen_host names a single address, which
# makes a listener that cannot be created fatal instead of a warning.
function startup_is_rejected()
{
    local dir="$work/$1"
    mkdir -p "$dir"
    cat > "$dir/config.xml" <<EOF
<clickhouse>
    <path>$dir/</path>
    <logger><level>error</level><console>1</console></logger>
    <listen_host>127.0.0.1</listen_host>
    <tcp_ssh_port>0</tcp_ssh_port>
    <ssh_server>$2
    </ssh_server>
    <profiles><default></default></profiles>
    <users><default><profile>default</profile><no_password/></default></users>
    <quotas><default></default></quotas>
</clickhouse>
EOF
    timeout 60 "$CLICKHOUSE_BINARY" server --config-file="$dir/config.xml" > "$dir/output" 2>&1
    local code=$?
    local bad_arguments=0
    local ssh_exception=0
    grep -q -F "(BAD_ARGUMENTS)" "$dir/output" && bad_arguments=1
    grep -q -F "(SSH_EXCEPTION)" "$dir/output" && ssh_exception=1
    echo "$1"
    echo "refused to start: $(( code != 0 )), timed out: $(( code == 124 ))"
    echo "BAD_ARGUMENTS $bad_arguments, SSH_EXCEPTION $ssh_exception"
    # Neither code is expected only when the server got past the host key; then show what happened.
    if [ "$bad_arguments" = 0 ] && [ "$ssh_exception" = 0 ]; then
        cat "$dir/output"
    fi
}

# The section is there but names no host key, so the endpoint cannot be initialized at all. This is
# the configuration error, and no key of any kind is looked at.
startup_is_rejected no_key ''

# One key of a single kind, naming the file that is not a key. The element initializes the endpoint on
# its own, so the configuration error is gone and what fails instead is the loading of that key. Only
# these two kinds are tried: tests/config/config.d/ssh.xml names host_rsa_key, so the server of the
# stateless suite runs the rsa element of this section already, and these two are the ones it leaves out.
startup_is_rejected ecdsa_key_only "
        <host_ecdsa_key>$work/not_a_key</host_ecdsa_key>"
startup_is_rejected ed25519_key_only "
        <host_ed25519_key>$work/not_a_key</host_ed25519_key>"
