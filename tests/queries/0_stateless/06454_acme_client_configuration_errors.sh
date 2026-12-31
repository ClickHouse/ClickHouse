#!/usr/bin/env bash
# The ACME client takes its configuration from the <acme> section of the server configuration, and
# <domains> is the list of names a certificate is issued for. See
# docs/concepts/features/security/tls/configuring-tls-acme-client.mdx: after the email and the terms
# of service "the only thing we need is a list of domains", and the parameter table describes
# `domains` as the "List of domain names for which TLS certificates should be issued. Each domain is
# specified as a <domain> entry", with no default. A section that names no domain at all therefore
# asks for a certificate for nothing, which is a configuration error: the server must refuse to start
# with NO_ELEMENTS_IN_CONFIG instead of running an ACME client with an empty list of domains.
#
# No SQL statement reaches ACME::Client::initialize. Its only callers are Server::main itself,
# programs/server/Server.cpp:3649 and :4075, each passing the server's own configuration, and
# SYSTEM RELOAD CONFIG does not call it. So each case starts a server of its own with
# `clickhouse server --config-file=`, the way 06042_encryption_codecs_config_validation.sh and
# 06076_ssh_server_host_key_configuration.sh do. The cases run one after another: each one lives for
# a fraction of a second, and instrumented servers starting together spend longer merging their
# coverage profile pool than they need to start.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work="$(cd "$CLICKHOUSE_TMP" && pwd)/${CLICKHOUSE_DATABASE}_06454"
rm -rf "$work"
mkdir -p "$work"
trap 'rm -rf "$work"' EXIT

# $1: the name of the case. $2: what its <acme> element holds besides the terms of service.
# Starts a server with that configuration and writes down whether the server refused to start and
# which of the two error codes it reported. The rest of the configuration is minimal:
# terms_of_service_agreed is true, because a section that does not accept the terms is rejected
# before the list of domains is read at all; <http_port> is present, because the ACME client reads
# it with no default, and it is 0, so the port comes from the operating system and is shared with
# nothing; listen_host names a single address.
#
# The <zookeeper> section matters for what the cases prove. Right after the list of domains the ACME
# client asks for the Keeper connection, and a configuration with no <zookeeper> section at all is
# refused with the very same NO_ELEMENTS_IN_CONFIG code; a test without the section would therefore
# keep its expected output even if the list of domains were no longer checked. With the section
# present that second refusal becomes KEEPER_EXCEPTION, which the cases tell apart from the first
# one, so the empty list is the only thing NO_ELEMENTS_IN_CONFIG can mean here. The single node is
# 127.0.0.1:1, the dead address 05896_keeper_client_config_nodes.sh also uses, so the connection is
# refused at once and nothing waits for a timeout.
function acme_startup()
{
    local dir="$work/$1"
    mkdir -p "$dir"
    cat > "$dir/config.xml" <<EOF
<clickhouse>
    <path>$dir/</path>
    <logger><level>error</level><console>1</console></logger>
    <listen_host>127.0.0.1</listen_host>
    <http_port>0</http_port>
    <zookeeper>
        <node><host>127.0.0.1</host><port>1</port></node>
        <session_timeout_ms>1000</session_timeout_ms>
        <operation_timeout_ms>1000</operation_timeout_ms>
    </zookeeper>
    <acme>
        <terms_of_service_agreed>true</terms_of_service_agreed>$2
    </acme>
    <profiles><default></default></profiles>
    <users><default><profile>default</profile><no_password/></default></users>
    <quotas><default></default></quotas>
</clickhouse>
EOF
    timeout 60 "$CLICKHOUSE_BINARY" server --config-file="$dir/config.xml" > "$dir/output" 2>&1
    local code=$?
    local no_elements=0 keeper=0
    grep -q -F "(NO_ELEMENTS_IN_CONFIG)" "$dir/output" && no_elements=1
    grep -q -F "(KEEPER_EXCEPTION)" "$dir/output" && keeper=1
    echo "$1"
    echo "refused to start: $(( code != 0 )), timed out: $(( code == 124 ))"
    echo "NO_ELEMENTS_IN_CONFIG $no_elements, KEEPER_EXCEPTION $keeper"
    # Neither code appears only when the server did something this test does not know about; then
    # show what that was.
    if [ "$no_elements$keeper" = "00" ]; then
        cat "$dir/output"
    fi
}

# The section accepts the terms of service and stops there: there is no <domains> element, so the
# list of domains is empty because nothing names one. Everything else in the section has a default,
# so this is the shortest <acme> section a configuration can hold, and it has to be rejected. The
# server never gets to the Keeper connection, so the dead node is not reached either.
acme_startup no_domains_element ''

# The <domains> element is present but holds no <domain> entry. The element alone names no name
# either, so an empty list is what the ACME client gets here as well, and the outcome is the same.
# Were the element itself enough, this case would start while the one above does not.
acme_startup empty_domains_element '
        <domains></domains>'

# The same configuration with one name in the list. It is accepted: the client gets past the list of
# domains and is stopped only by the dead Keeper node, with the other code. So nothing else in these
# configurations is refused with NO_ELEMENTS_IN_CONFIG, and the two cases above report that code
# because of their empty list of domains and for no other reason.
acme_startup one_domain_element '
        <domains><domain>acme.test.invalid</domain></domains>'
