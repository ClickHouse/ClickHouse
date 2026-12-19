import http.client
import os
import socket
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import warnings

import pytest

from helpers.client import Client, CommandRequest
from helpers.cluster import ClickHouseCluster
from helpers.proxy1 import Proxy1
from helpers.test_tools import assert_eq_with_retry

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

ALLOWED_TLS13_SUITE = "TLS_AES_256_GCM_SHA384"
EXCLUDED_TLS13_SUITE = "TLS_CHACHA20_POLY1305_SHA256"

# Runs without the runner's OpenSSL configuration, whose FIPS provider cannot do TLSv1 and TLSv1.1.
SECLEVEL0_CLIENT = r"""
import socket, ssl, sys, warnings
warnings.filterwarnings("ignore", category=DeprecationWarning)
host, port, version = sys.argv[1], int(sys.argv[2]), getattr(ssl.TLSVersion, sys.argv[3])
context = ssl.create_default_context()
context.check_hostname = False
context.verify_mode = ssl.CERT_NONE
context.set_ciphers("DEFAULT@SECLEVEL=0")
context.minimum_version = version
context.maximum_version = version
try:
    with socket.create_connection((host, port), timeout=30) as connection:
        with context.wrap_socket(connection) as tls:
            tls.sendall(b"GET /?query=SELECT%201 HTTP/1.0\r\nHost: localhost\r\n\r\n")
            response = b""
            while chunk := tls.recv(65536):
                response += chunk
    print(response.split(b"\r\n\r\n", 1)[1].decode(), end="")
except Exception as e:
    print(e, end="")
"""

cluster = ClickHouseCluster(__file__)
server = cluster.add_instance(
    "server",
    base_config_dir="configs",
    main_configs=[
        "configs/server.crt",
        "configs/server.key",
        "configs/client_ca.crt",
        "configs/client.crt",
        "configs/client.key",
    ],
)
# `openSSL.server` keeps its key and certificate in one `privateKeyFile`, without `certificateFile`.
server_combined_pem = cluster.add_instance(
    "server_combined_pem",
    base_config_dir="configs",
    main_configs=[
        "configs/server_combined.pem",
        "configs/openssl_combined_pem.xml",
        "configs/client_ca.crt",
        "configs/client.crt",
        "configs/client.key",
        "configs/server_ca.crt",
        "configs/server.crt",
    ],
)

CONFIG_DIR = "/etc/clickhouse-server/config.d"


@pytest.fixture(scope="module", autouse=True)
def setup_nodes():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def execute_query_https(host, port, query, version=None, client_certificate=False):
    url = f"https://{host}:{port}/?query={urllib.parse.quote(query)}"

    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    if version:
        ctx.minimum_version = version
        ctx.maximum_version = version
    if client_certificate:
        ctx.load_cert_chain(
            f"{SCRIPT_DIR}/configs/client.crt", f"{SCRIPT_DIR}/configs/client.key"
        )

    request = urllib.request.Request(url)
    response = urllib.request.urlopen(request, context=ctx).read()
    return response.decode("utf-8")


def execute_query_https_unsupported(host, port, query, version=None):
    try:
        execute_query_https(host, port, query, version)
    except Exception as e:
        e_text = str(e)
        if "NO_PROTOCOLS_AVAILABLE" in e_text:
            return True
        if "TLSV1_ALERT_PROTOCOL_VERSION" in e_text:
            return True
        raise
    return False


def query_https_at_seclevel0(port, version):
    """Run `SELECT 1` with the client's OpenSSL security level lowered to 0; return the response or the error."""
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            SECLEVEL0_CLIENT,
            server.ip_address,
            str(port),
            version,
        ],
        env=dict(os.environ, OPENSSL_CONF="/dev/null"),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def query_native_tls_at_seclevel0(port, config):
    """Run `SELECT 1` with `clickhouse-client` and a client config from `configs/`; return the result or the error."""
    client = Client(
        server.ip_address,
        port,
        command=cluster.client_bin_path,
        secure=True,
        config=f"{SCRIPT_DIR}/configs/{config}",
    )
    # Without the runner's OpenSSL configuration, as `SECLEVEL0_CLIENT`.
    stdout, stderr = CommandRequest(
        client.command, stdin="SELECT 1", timeout=60, env={"OPENSSL_CONF": "/dev/null"}
    ).get_answer_and_error()
    return stdout or stderr


def execute_query_http(host, port, query, headers=None):
    url = f"http://{host}:{port}/?query={urllib.parse.quote(query)}"

    request = urllib.request.Request(url, headers=headers or {})
    response = urllib.request.urlopen(request).read()
    return response.decode("utf-8")


def netcat(hostname, port, content):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.connect((hostname, port))
    s.sendall(content)
    s.shutdown(socket.SHUT_WR)
    data = []
    while 1:
        d = s.recv(1024)
        if len(d) == 0:
            break
        data.append(d)
    s.close()
    return b"".join(data)


def offer_single_tls13_suite(port, suite):
    """Hand one endpoint exactly one TLS 1.3 cipher suite and report whether it was accepted.

    Reads the negotiated suite rather than the exit status, because s_client also reports a
    verification failure for the self-signed server certificate.
    """
    result = server.exec_in_container(
        [
            "bash",
            "-c",
            f"openssl s_client -connect 127.0.0.1:{port} -tls1_3 "
            f"-ciphersuites {suite} -brief </dev/null 2>&1 || true",
        ]
    )
    return f"Ciphersuite: {suite}" in result


def resume_tls_session(port, version, second_port=None):
    """Run `SELECT 1` over two TLS connections, to `port` and then to `second_port` (default: `port`),
    the second offering the session of the first.

    Returns whether each connection resumed a session, and the two results.
    """
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    context.minimum_version = version
    context.maximum_version = version

    def request(port, session):
        with socket.create_connection(
            (server.ip_address, port), timeout=30
        ) as connection:
            with context.wrap_socket(connection, session=session) as tls:
                # HTTP/1.0: the server closes the connection after the response, which ends the loop below.
                tls.sendall(
                    b"GET /?query=SELECT%201 HTTP/1.0\r\nHost: localhost\r\n\r\n"
                )
                response = b""
                while chunk := tls.recv(65536):
                    response += chunk
                # Taken after the response: a TLS 1.3 server sends the session ticket after the handshake.
                return (
                    tls.session,
                    tls.session_reused,
                    response.split(b"\r\n\r\n", 1)[1],
                )

    session, first_reused, first = request(port, None)
    _, second_reused, second = request(second_port or port, session)
    return first_reused, first, second_reused, second


def test_connections():
    client = Client(server.ip_address, 9000, command=cluster.client_bin_path)
    assert client.query("SELECT 1") == "1\n"

    client = Client(
        server.ip_address,
        9440,
        command=cluster.client_bin_path,
        secure=True,
        config=f"{SCRIPT_DIR}/configs/client.xml",
    )
    assert client.query("SELECT 1") == "1\n"

    client = Client(server.ip_address, 9001, command=cluster.client_bin_path)
    assert client.query("SELECT 1") == "1\n"

    assert execute_query_http(server.ip_address, 8123, "SELECT 1") == "1\n"

    assert execute_query_https(server.ip_address, 8443, "SELECT 1") == "1\n"

    assert execute_query_https(server.ip_address, 8444, "SELECT 1") == "1\n"

    warnings.filterwarnings("ignore", category=DeprecationWarning)

    assert execute_query_https_unsupported(
        server.ip_address, 8445, "SELECT 1", version=ssl.TLSVersion.SSLv3
    )
    assert execute_query_https_unsupported(
        server.ip_address, 8445, "SELECT 1", version=ssl.TLSVersion.TLSv1
    )
    assert execute_query_https_unsupported(
        server.ip_address, 8445, "SELECT 1", version=ssl.TLSVersion.TLSv1_1
    )
    assert (
        execute_query_https(
            server.ip_address, 8445, "SELECT 1", version=ssl.TLSVersion.TLSv1_2
        )
        == "1\n"
    )
    assert (
        execute_query_https(
            server.ip_address, 8445, "SELECT 1", version=ssl.TLSVersion.TLSv1_3
        )
        == "1\n"
    )

    assert execute_query_https_unsupported(
        server.ip_address, 8446, "SELECT 1", version=ssl.TLSVersion.SSLv3
    )
    assert execute_query_https_unsupported(
        server.ip_address, 8446, "SELECT 1", version=ssl.TLSVersion.TLSv1
    )
    assert execute_query_https_unsupported(
        server.ip_address, 8446, "SELECT 1", version=ssl.TLSVersion.TLSv1_1
    )
    assert execute_query_https_unsupported(
        server.ip_address, 8446, "SELECT 1", version=ssl.TLSVersion.TLSv1_2
    )
    assert (
        execute_query_https(
            server.ip_address, 8446, "SELECT 1", version=ssl.TLSVersion.TLSv1_3
        )
        == "1\n"
    )

    assert (
        execute_query_https(
            server.ip_address, 8447, "SELECT 1", version=ssl.TLSVersion.TLSv1_2
        )
        == "1\n"
    )
    assert execute_query_https_unsupported(
        server.ip_address, 8447, "SELECT 1", version=ssl.TLSVersion.TLSv1_3
    )

    assert (
        execute_query_https(
            server.ip_address, 8443, "SELECT 1", version=ssl.TLSVersion.TLSv1_2
        )
        == "1\n"
    )
    assert execute_query_https_unsupported(
        server.ip_address, 8443, "SELECT 1", version=ssl.TLSVersion.TLSv1_3
    )


def test_tls13_cipher_suites_per_endpoint():
    # 8445 keeps no cipherSuites, so it shows the excluded suite is available in this image;
    # without that the refusal on 8446 would not be attributable to the setting.
    assert offer_single_tls13_suite(8445, EXCLUDED_TLS13_SUITE)
    assert offer_single_tls13_suite(8446, ALLOWED_TLS13_SUITE)
    assert not offer_single_tls13_suite(8446, EXCLUDED_TLS13_SUITE)


def test_minimum_tls_version():
    # 8448-8452, 9442 and 9443 lower the OpenSSL security level to 0, which alone allows TLSv1 and TLSv1.1.
    # The client offers TLSv1.1 and the endpoint that requires only TLSv1.1 accepts it.
    result = query_https_at_seclevel0(8449, "TLSv1_1")
    assert result == "1\n", result

    # The server's alert, not a refusal by the client itself (`NO_PROTOCOLS_AVAILABLE`).
    for version in ("TLSv1", "TLSv1_1"):
        result = query_https_at_seclevel0(8448, version)
        assert "TLSV1_ALERT_PROTOCOL_VERSION" in result, result
    for version in ("TLSv1_2", "TLSv1_3"):
        result = query_https_at_seclevel0(8448, version)
        assert result == "1\n", result

    # `requireTLSv1_1` and `requireTLSv1` set a minimum: newer versions still connect.
    result = query_https_at_seclevel0(8450, "TLSv1")
    assert "TLSV1_ALERT_PROTOCOL_VERSION" in result, result
    for version in ("TLSv1_1", "TLSv1_2", "TLSv1_3"):
        result = query_https_at_seclevel0(8450, version)
        assert result == "1\n", result
    for version in ("TLSv1", "TLSv1_1", "TLSv1_2", "TLSv1_3"):
        result = query_https_at_seclevel0(8451, version)
        assert result == "1\n", result
    # `requireTLSv1_2` sets the default minimum.
    for version in ("TLSv1", "TLSv1_1"):
        result = query_https_at_seclevel0(8452, version)
        assert "TLSV1_ALERT_PROTOCOL_VERSION" in result, result
    for version in ("TLSv1_2", "TLSv1_3"):
        result = query_https_at_seclevel0(8452, version)
        assert result == "1\n", result

    # The server's default client context, also at security level 0.
    error = server.query_and_get_error(
        "SELECT * FROM url('https://127.0.0.1:8449/?query=SELECT%201', RawBLOB) "
        "SETTINGS http_max_tries = 1"
    )
    assert "alert protocol version" in error, error

    # The client's `requireTLSv1_x` set a minimum, not an exact version; 9440 accepts only TLSv1.2.
    result = query_native_tls_at_seclevel0(9443, "client_tls1_1.xml")
    assert result == "1\n", result
    result = query_native_tls_at_seclevel0(9442, "client_tls1_1.xml")
    assert "alert protocol version" in result, result
    result = query_native_tls_at_seclevel0(9442, "client_tls1.xml")
    assert result == "1\n", result
    for config in ("client_tls1.xml", "client_tls1_1.xml", "client_tls1_2.xml"):
        result = query_native_tls_at_seclevel0(9440, config)
        assert result == "1\n", (config, result)
    result = query_native_tls_at_seclevel0(9443, "client_tls1_2.xml")
    assert "alert protocol version" in result, result

    # Every client minimum also allows TLSv1.3: 9444 and 8446 accept only TLSv1.3.
    for config in ("client_tls1.xml", "client_tls1_1.xml", "client_tls1_2.xml"):
        result = query_native_tls_at_seclevel0(9444, config)
        assert result == "1\n", (config, result)
    result = server.query(
        "SELECT * FROM url('https://127.0.0.1:8446/?query=SELECT%201', TSV, 'x UInt8') "
        "SETTINGS http_max_tries = 1"
    )
    assert result == "1\n", result


@pytest.mark.parametrize(
    "port, version",
    [
        # The default server context.
        (8443, ssl.TLSVersion.TLSv1_2),
        # An endpoint with its own certificate that requests the client certificate (the default `verificationMode`,
        # `relaxed`). https://github.com/ClickHouse/ClickHouse/issues/139519
        (8445, ssl.TLSVersion.TLSv1_2),
        (8445, ssl.TLSVersion.TLSv1_3),
    ],
)
def test_tls_session_resumption(port, version):
    assert resume_tls_session(port, version) == (False, b"1\n", True, b"1\n")


@pytest.mark.parametrize(
    "port, second_port",
    [
        # From the default server context to an endpoint with its own certificate, and back.
        (8443, 8445),
        (8445, 8443),
        # Between two endpoints with their own certificates.
        (8445, 8447),
    ],
)
def test_tls_session_not_resumed_on_another_endpoint(port, second_port):
    assert resume_tls_session(port, ssl.TLSVersion.TLSv1_2, second_port) == (
        False,
        b"1\n",
        False,
        b"1\n",
    )


# tests when using PROXYv1 with enabled auth_use_forwarded_address that forwarded address is used for authentication and query's source address
def test_proxy_1():

    # default user
    proxy = Proxy1("TCP4 123.231.132.213 255.255.255.255 12345 65535")
    proxy_client = Client(
        "localhost",
        proxy.start((server.ip_address, 9100)),
        command=cluster.client_bin_path,
    )
    query_id = proxy_client.query("SELECT currentQueryID()")[:-1]
    cluster.instances["server"].query("SYSTEM FLUSH LOGS")
    client = Client(server.ip_address, 9000, command=cluster.client_bin_path)
    source_addr = proxy.get_source_addr()
    assert (
        client.query(
            f"SELECT forwarded_for, address, port, initial_address, initial_port, connection_address, connection_port FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryStart'"
        )
        == f"123.231.132.213:12345\t::ffff:123.231.132.213\t12345\t::ffff:123.231.132.213\t12345\t::ffff:{source_addr[0]}\t{source_addr[1]}\n"
    )

    # user123 only allowed from 123.123.123.123
    proxy = Proxy1("TCP4 123.123.123.123 255.255.255.255 12345 65535")
    proxy_client = Client(
        "localhost",
        proxy.start((server.ip_address, 9100)),
        command=cluster.client_bin_path,
    )
    query_id = proxy_client.query("SELECT currentQueryID()", user="user123")[:-1]
    cluster.instances["server"].query("SYSTEM FLUSH LOGS")
    client = Client(server.ip_address, 9000, command=cluster.client_bin_path)
    source_addr = proxy.get_source_addr()
    assert (
        client.query(
            f"SELECT forwarded_for, address, port, initial_address, initial_port, connection_address, connection_port FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryStart'"
        )
        == f"123.123.123.123:12345\t::ffff:123.123.123.123\t12345\t::ffff:123.123.123.123\t12345\t::ffff:{source_addr[0]}\t{source_addr[1]}\n"
    )

    # user123 is not allowed from other than 123.123.123.123
    proxy = Proxy1("TCP4 127.0.0.1 255.255.255.255 12345 65535")
    proxy_client = Client(
        "localhost",
        proxy.start((server.ip_address, 9100)),
        command=cluster.client_bin_path,
    )
    try:
        proxy_client.query("SELECT currentQueryID()", user="user123")
    except Exception as e:
        assert str(e).find("Exception: user123: Authentication failed") >= 0
    else:
        assert False, "Expected 'Exception: user123: Authentication failed'"


def test_proxy_1_rejects_invalid_forwarded_address():
    proxy = Proxy1("TCP4 attacker.example 255.255.255.255 12345 65535")
    proxy_client = Client(
        "localhost",
        proxy.start((server.ip_address, 9100)),
        command=cluster.client_bin_path,
    )

    with pytest.raises(Exception, match="Invalid forwarded client address"):
        proxy_client.query("SELECT 1")

    proxy.wait()


# tests PROXYv1 over HTTP
def test_http_proxy_1():
    proxy = Proxy1()
    port = proxy.start((server.ip_address, 8223))

    assert execute_query_http("localhost", port, "SELECT 1") == "1\n"


def test_http_proxy_1_replaces_forwarded_for_header():
    proxy = Proxy1("TCP4 123.231.132.213 255.255.255.255 12345 65535")
    port = proxy.start((server.ip_address, 8223))

    query_id = str(uuid.uuid4())
    connection = http.client.HTTPConnection("localhost", port)
    connection.putrequest("POST", f"/?query_id={query_id}")
    connection.putheader("X-Forwarded-For", "1.1.1.1")
    connection.putheader("X-Forwarded-For", "2.2.2.2")
    connection.putheader("Content-Length", "8")
    connection.endheaders(b"SELECT 1")
    response = connection.getresponse()
    assert response.read() == b"1\n"
    connection.close()

    server.query("SYSTEM FLUSH LOGS")
    assert (
        server.query(
            f"SELECT forwarded_for FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryStart'"
        )
        == "123.231.132.213:12345\n"
    )


def test_http_forwarded_address_validation():
    assert (
        execute_query_http(
            server.ip_address,
            8123,
            "SELECT 1",
            headers={"X-Forwarded-For": "203.0.113.1"},
        )
        == "1\n"
    )

    with pytest.raises(urllib.error.HTTPError) as exc_info:
        execute_query_http(
            server.ip_address,
            8123,
            "SELECT 1",
            headers={"X-Forwarded-For": "attacker.example:9000"},
        )

    assert exc_info.value.code == 400
    assert (
        "Invalid address in `X-Forwarded-For` HTTP header"
        in exc_info.value.read().decode("utf-8")
    )


def test_protocol_metrics():
    """Servers declared under `<protocols>` must report the same asynchronous metrics as the
    equivalent built-in ports. See https://github.com/ClickHouse/ClickHouse/issues/80759
    """
    expected = [
        "HTTPSecureThreads",  # <https>: tls over http
        "HTTPThreads",  # <http>
        "PostgreSQLThreads",  # <postgres_verify_strict>
        "TCPSecureThreads",  # <tcp_secure>: tls over tcp
        "TCPThreads",  # <tcp>
        "TCPWithProxyThreads",  # <tcp_proxy>: proxy1 over tcp
    ]

    # Asynchronous metrics are refreshed on a timer, so the first update may not have
    # happened yet when the test starts.
    assert_eq_with_retry(
        server,
        "SELECT metric FROM system.asynchronous_metrics "
        "WHERE metric LIKE '%Threads' AND metric NOT LIKE 'Keeper%' ORDER BY metric",
        "\n".join(expected) + "\n",
        retry_count=30,
        sleep_time=1,
    )

    # Rejected-connection counters are emitted alongside the thread counters.
    assert_eq_with_retry(
        server,
        "SELECT count() FROM system.asynchronous_metrics WHERE metric IN "
        "('TCPRejectedConnections', 'TCPSecureRejectedConnections', "
        "'TCPWithProxyRejectedConnections', 'HTTPRejectedConnections', "
        "'HTTPSecureRejectedConnections')",
        "5\n",
        retry_count=30,
        sleep_time=1,
    )


def test_protocol_metrics_sum_listeners_of_one_protocol():
    """Listeners of the same protocol are summed rather than the last one overwriting the
    others: the `tcp` (9000) and `tcp_endpoint` (9001) listeners both report into `TCPThreads`.
    """
    # Each running query holds one handler thread on its listener for its whole duration.
    long_query = "SELECT sleepEachRow(1) FROM numbers(30) SETTINGS max_block_size = 1"
    requests = [
        Client(
            server.ip_address, port, command=cluster.client_bin_path
        ).get_query_request(long_query)
        for port in (9000, 9000, 9001, 9001)
    ]
    try:
        # If one listener overwrote the other, the metric would show at most one listener's
        # two queries plus the checking query itself. Summing both listeners gives at least four.
        assert_eq_with_retry(
            server,
            "SELECT value >= 4 FROM system.asynchronous_metrics WHERE metric = 'TCPThreads'",
            "1\n",
            retry_count=25,
            sleep_time=1,
        )
    finally:
        server.query("KILL QUERY WHERE query LIKE 'SELECT sleepEachRow(1)%' SYNC")
        for request in requests:
            request.get_answer_and_error()


def postgres_tls_handshake(port, client_certificate, instance=server):
    """Request TLS on the PostgreSQL protocol and report whether the handshake completed."""
    certificate = (
        f"-cert {CONFIG_DIR}/client.crt -key {CONFIG_DIR}/client.key"
        if client_certificate
        else ""
    )
    result = instance.exec_in_container(
        [
            "bash",
            "-c",
            f"openssl s_client -starttls postgres -connect 127.0.0.1:{port} -tls1_2 "
            f"-brief {certificate} </dev/null 2>&1 || true",
        ]
    )
    return "CONNECTION ESTABLISHED" in result


def test_layer_without_key_pair_verifies_clients():
    """A `tls` layer and a `postgres` module without their own key pair serve the certificate of
    `openSSL.server` (`verificationMode` `none`), but verify clients as they are configured themselves.
    """
    log_anchor = max(1, server.count_log_lines())
    with pytest.raises((urllib.error.URLError, ssl.SSLError, ConnectionError)):
        execute_query_https(server.ip_address, 8460, "SELECT 1")
    server.wait_for_log_line(
        "peer did not return a certificate", look_behind_lines=f"+{log_anchor}"
    )

    assert (
        execute_query_https(
            server.ip_address, 8460, "SELECT 1", client_certificate=True
        )
        == "1\n"
    )

    # The other settings come from `openSSL.server`, which disables TLS 1.3.
    assert execute_query_https_unsupported(
        server.ip_address, 8460, "SELECT 1", version=ssl.TLSVersion.TLSv1_3
    )

    assert not postgres_tls_handshake(5460, client_certificate=False)
    assert postgres_tls_handshake(5460, client_certificate=True)


def test_layer_without_key_pair_combined_pem_https():
    """A `tls` layer without its own key pair verifies clients when `openSSL.server` keeps its key and
    certificate in one `privateKeyFile`.
    """
    log_anchor = max(1, server_combined_pem.count_log_lines())
    with pytest.raises((urllib.error.URLError, ssl.SSLError, ConnectionError)):
        execute_query_https(server_combined_pem.ip_address, 8460, "SELECT 1")
    server_combined_pem.wait_for_log_line(
        "peer did not return a certificate", look_behind_lines=f"+{log_anchor}"
    )

    assert (
        execute_query_https(
            server_combined_pem.ip_address, 8460, "SELECT 1", client_certificate=True
        )
        == "1\n"
    )


def test_layer_without_key_pair_combined_pem_postgres():
    """The same for a `postgres` module."""
    assert not postgres_tls_handshake(
        5460, client_certificate=False, instance=server_combined_pem
    )
    assert postgres_tls_handshake(
        5460, client_certificate=True, instance=server_combined_pem
    )


def https_accepts_client_certificate(instance, port):
    try:
        return (
            execute_query_https(
                instance.ip_address, port, "SELECT 1", client_certificate=True
            )
            == "1\n"
        )
    except (urllib.error.URLError, ssl.SSLError, ConnectionError):
        return False


def replace_server_ca(source):
    server_combined_pem.exec_in_container(
        [
            "bash",
            "-c",
            f"cp {CONFIG_DIR}/{source} {CONFIG_DIR}/server_ca.crt.tmp && "
            f"mv {CONFIG_DIR}/server_ca.crt.tmp {CONFIG_DIR}/server_ca.crt",
        ]
    )
    server_combined_pem.query("SYSTEM RELOAD CONFIG")


def test_layer_without_key_pair_combined_pem_follows_ca_rotation():
    """A layer without its own key pair and `caConfig`, with the combined `privateKeyFile` of
    `openSSL.server`, trusts the CA certificates of `openSSL.server` and follows their reload.
    """
    with pytest.raises((urllib.error.URLError, ssl.SSLError, ConnectionError)):
        execute_query_https(server_combined_pem.ip_address, 8462, "SELECT 1")
    assert https_accepts_client_certificate(server_combined_pem, 8462)
    assert not postgres_tls_handshake(
        5462, client_certificate=False, instance=server_combined_pem
    )
    assert postgres_tls_handshake(
        5462, client_certificate=True, instance=server_combined_pem
    )

    try:
        # The CA that issued the client certificate is no longer trusted.
        replace_server_ca("server.crt")

        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if not https_accepts_client_certificate(
                server_combined_pem, 8462
            ) and not postgres_tls_handshake(
                5462, client_certificate=True, instance=server_combined_pem
            ):
                break
            time.sleep(0.5)
        assert not https_accepts_client_certificate(server_combined_pem, 8462)
        assert not postgres_tls_handshake(
            5462, client_certificate=True, instance=server_combined_pem
        )
    finally:
        replace_server_ca("client_ca.crt")
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if https_accepts_client_certificate(
                server_combined_pem, 8462
            ) and postgres_tls_handshake(
                5462, client_certificate=True, instance=server_combined_pem
            ):
                break
            time.sleep(0.5)
    assert https_accepts_client_certificate(server_combined_pem, 8462)
    assert postgres_tls_handshake(
        5462, client_certificate=True, instance=server_combined_pem
    )
