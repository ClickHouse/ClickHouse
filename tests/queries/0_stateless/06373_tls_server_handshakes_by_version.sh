#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the secure ports (`https_port`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Incoming TLS handshakes are counted by the negotiated protocol version. The events are server-wide
# and other tests can bump them concurrently, so only growth is asserted, never an exact value.

function read_event()
{
    # `system.events` only lists events with a non-zero value, `sum` over an empty set gives 0.
    $CLICKHOUSE_CLIENT -q "SELECT sum(value) FROM system.events WHERE event = '$1'"
}

function check()
{
    local event=$1
    shift
    local before after
    before=$(read_event "$event")
    ${CLICKHOUSE_CURL} -sSk "$@" "${CLICKHOUSE_URL_HTTPS}" -d 'SELECT 1'
    after=$(read_event "$event")
    if [[ "$after" -gt "$before" ]]
    then
        echo "$event increased"
    else
        echo "$event did NOT increase, still $before"
    fi
}

check TLSServerHandshakesTLSv1_2 --tlsv1.2 --tls-max 1.2
check TLSServerHandshakesTLSv1_3 --tlsv1.3
