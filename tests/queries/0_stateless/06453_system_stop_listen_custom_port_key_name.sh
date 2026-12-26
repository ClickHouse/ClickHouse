#!/usr/bin/env bash
# Tags: no-fasttest, no-openssl-fips, linux
# Tag no-fasttest: the server needs the SSH endpoint, and tests/config/install.sh links
#   config.d/ssh.xml only outside fasttest.
# Tag no-openssl-fips: install.sh skips config.d/ssh.xml on OpenSSL FIPS builds as well, so
#   tcp_ssh_port has no listener there.
# Tag linux: the SSH endpoint is compiled under `#if USE_SSH && defined(OS_LINUX)`
#   (programs/server/Server.cpp), so tcp_ssh_port has no listener on Darwin or FreeBSD.
#
# `SYSTEM STOP LISTEN CUSTOM '<name>'` names a protocol of the `<protocols>` section of the server
# configuration, not a listener of a built-in protocol.
#
# Expected behaviour source: docs/reference/statements/system.mdx, "SYSTEM STOP LISTEN": "If
# `CUSTOM 'protocol'` modifier is specified, the custom protocol with the specified name defined in
# the protocols section of the server configuration will be stopped."
#
# `ServerType::shouldStop` (src/Common/ServerType.cpp) is asked about every live listener in turn and
# first maps the config key of its port to a protocol type: `https_port` to HTTPS, `tcp_ssh_port` to
# TCP_SSH, `tcp_with_proxy_port` to TCP_WITH_PROXY, and so on. A `CUSTOM` request is then matched
# against that type, so it selects a listener only if the listener itself came from `<protocols>`:
# naming the config key of a built-in port as the custom protocol must select nothing, and the
# listener of that very port has to keep serving.
#
# The existing tests of `SYSTEM START/STOP LISTEN` (03564, 04070, 04243, 06060) all use
# clickhouse-local, which creates listeners for `tcp_port` and `http_port` only and rejects the
# `CUSTOM` form outright (`validateLocalServerListenType`, programs/local/LocalServer.cpp), so the
# mapping above is never asked about a server that also has the secure, SSH and PROXY listeners.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The three listeners whose config keys the requests below name are checked the same way before and
# after the requests, so the output says both that they were there to be stopped and that they were
# not stopped. `SYSTEM STOP LISTEN` closes the listening socket of every selected listener, which
# turns each probe from its answer into an empty one.
#
# The HTTPS endpoint answers a query, so its probe is the decoded answer of a fresh TLS connection
# (`--insecure`: the test server has a self-signed certificate). The SSH and the PROXY endpoints
# speak protocols no client of the test suite can drive, so for those the probe is whether the
# listening socket still accepts a connection; the connection is closed again without sending
# anything.
probe() {
    echo "$1 https $(${CLICKHOUSE_CURL} --insecure "https://127.0.0.1:${CLICKHOUSE_PORT_HTTPS}/?query=SELECT+1" 2>/dev/null)"
    echo "$1 ssh $(timeout 10 bash -c "exec 3<>/dev/tcp/127.0.0.1/${CLICKHOUSE_PORT_SSH} && echo accepted" 2>/dev/null)"
    echo "$1 proxy $(timeout 10 bash -c "exec 3<>/dev/tcp/127.0.0.1/${CLICKHOUSE_PORT_TCP_WITH_PROXY} && echo accepted" 2>/dev/null)"
}

probe before

# Three requests, each naming the config key of a built-in port as the custom protocol. No
# `<protocols>` section is configured for the test server, so each one is accepted and selects no
# listener at all. The `SELECT` that follows them in the same session shows that the native
# connection which sent them is still served: `SYSTEM STOP LISTEN` ends the connections of a
# selected listener, so an answer here means the plain TCP listener was not among them.
#
# `--send_logs_level=none`: `SYSTEM STOP LISTEN` hands the listeners to
# `UsersWithoutPasswordWarning::setListeners` (src/Server/UsersWithoutPasswordWarning.cpp), which
# re-checks in the thread of this very query, so the server log entry of a changed "N users can
# connect without a password" warning is sent to this client and lands in the stderr of the test.
# The harness runs the client with `--send_logs_level=warning`, and N changes whenever a test
# running in parallel adds or removes a user, so the entry appears at random. No statement of this
# test expects a server log entry.
${CLICKHOUSE_CLIENT} --send_logs_level=none --query "
    SYSTEM STOP LISTEN CUSTOM 'https_port';
    SYSTEM STOP LISTEN CUSTOM 'tcp_ssh_port';
    SYSTEM STOP LISTEN CUSTOM 'tcp_with_proxy_port';
    SELECT 'tcp', 1 FORMAT TSV;
"

# And the HTTP endpoint of the harness still accepts a new connection, which a stopped listener
# would refuse. The scheme is `$CLICKHOUSE_PORT_HTTP_PROTO`, never assumed: under
# `clickhouse-test --secure` the harness sets it to `https` and points `$CLICKHOUSE_PORT_HTTP` at
# the TLS port (tests/clickhouse-test), so `http://` would reach a TLS listener. `--insecure`
# covers the self-signed certificate of that case and does nothing over plain HTTP.
echo "http $(${CLICKHOUSE_CURL} --insecure "${CLICKHOUSE_PORT_HTTP_PROTO}://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+1" 2>/dev/null)"

# `CUSTOM` without a protocol name is not a query at all: the parser requires a string literal after
# the keyword (`ParserSystemQuery.cpp`), so the statement is rejected before anything is stopped.
echo "nameless $(${CLICKHOUSE_CLIENT} --query "SYSTEM STOP LISTEN CUSTOM" 2>&1 | grep -o -m1 'SYNTAX_ERROR')"

probe after
