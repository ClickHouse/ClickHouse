#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `host` and `host_regexp` conditions of an HTTP handler rule limit the rule to requests addressed to
# particular host names (the `Host` header), so that one port can serve different handlers for different
# host names. The rules are in tests/config/config.d/http_host_handlers.xml: most of them serve the URL
# `/http_handlers_host`, and the last of those has no host condition and answers "any host".

URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/http_handlers_host"

# Prints the host name and the response to a request with this `Host` header.
function request()
{
    local host=$1
    shift
    echo -n "${host} -> "
    ${CLICKHOUSE_CURL} -sS -w '\n' -H "Host: ${host}" "$@" "${URL}"
}

echo "--- a single host name"
request 'single.host-rule.test'
echo "--- the port, the letter case and the trailing dot are ignored"
request 'single.host-rule.test:8443'
request 'SINGLE.Host-Rule.Test'
request 'single.host-rule.test.'
request 'Single.Host-Rule.Test.:80'
echo "--- the whole host name is compared"
request 'xsingle.host-rule.test'
request 'single.host-rule.testx'
request 'single.host-rule.test.other.test'
request 'www.single.host-rule.test'
request 'single.host-rule'

echo "--- a list of host names"
request 'first.host-rule.test'
request 'second.host-rule.test'
request 'SECOND.host-rule.test:8123'
request '[::1234]'
request '[::1234]:8123'
request '[::1235]'
request 'third.host-rule.test'

echo "--- a regular expression"
request 'a.wildcard.host-rule.test'
request 'A.B.WILDCARD.Host-Rule.Test.:8443'
request 'wildcard.host-rule.test'
request 'a.wildcard.host-rule.test.other.test'

echo "--- the host name together with another condition"
request 'post.host-rule.test' -d ''
request 'post.host-rule.test'
request 'other.host-rule.test' -d ''

echo "--- the host name the client connected to, and no host name at all"
echo -n "default -> "
${CLICKHOUSE_CURL} -sS -w '\n' "${URL}"
echo -n "none -> "
${CLICKHOUSE_CURL} -sS -w '\n' --http1.0 -H 'Host:' "${URL}"

echo "--- a regular expression that accepts an empty string does not match a request without a host name"
URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/http_handlers_host_name"
request 'other.host-rule.test'
request ':8123'
echo -n "default -> "
${CLICKHOUSE_CURL} -sS -w '\n' "${URL}"
echo -n "none -> "
${CLICKHOUSE_CURL} -sS -w '\n' --http1.0 -H 'Host:' "${URL}"

echo "--- other URLs are not affected"
echo -n "single.host-rule.test /ping -> "
${CLICKHOUSE_CURL} -sS -H 'Host: single.host-rule.test' "${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/ping"
