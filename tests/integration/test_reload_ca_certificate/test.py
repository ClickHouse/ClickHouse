"""
Hot reload of the trusted CA certificates (`openSSL.*.caConfig`), and certificate revocation lists (`crlFile`).

The certificates in certs/ are produced by certs/generate_certs.sh:
two unrelated root CAs (ca1, ca2) and one leaf certificate issued by each of them (cert1, cert2).
Every instance starts with ca.crt = ca1 as the trusted CA and node.crt/node.key = cert1 as its own certificate,
and the tests overwrite these files in the container to rotate them without restarting anything.
`node_with_crl` uses the crl_* certificates and crl.pem instead, see generate_certs.sh.
"""

import time
import uuid

import pytest

import helpers.keeper_utils as ku
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

CONFIG_DIR = "/etc/clickhouse-server/config.d"
CERT_FILES = [
    "certs/ca.crt",
    "certs/ca1.crt",
    "certs/ca2.crt",
    "certs/node.crt",
    "certs/node.key",
    "certs/cert1.crt",
    "certs/cert1.key",
    "certs/cert2.crt",
    "certs/cert2.key",
]

# Serves HTTPS and acts as a TLS client towards itself.
node = cluster.add_instance("node", main_configs=["configs/ssl.xml"] + CERT_FILES + ["certs/crl_initial.pem"])

# Does not set `loadDefaultCAFile`, and OpenSSL's default CA file is ca2 for this instance.
node_with_default_cas = cluster.add_instance(
    "node_with_default_cas",
    main_configs=["configs/ssl_with_default_cas.xml"] + CERT_FILES,
    env_variables={"SSL_CERT_FILE": f"{CONFIG_DIR}/ca2.crt"},
)

CRL_FILES = [
    "certs/crl_root.crt",
    "certs/crl_server.crt",
    "certs/crl_server.key",
    "certs/crl.pem",
    "certs/crl_initial.pem",
    "certs/crl_more.pem",
]
CRL_CLIENT_CERTS = ["crl_good", "crl_revoked", "crl_bad_int"]

# Checks client and server certificates against crl.pem, also on a TLS layer that has a key pair of its own (port 8444).
node_with_crl = cluster.add_instance(
    "node_with_crl",
    main_configs=["configs/ssl_with_crl.xml", "configs/keeper_with_crl.xml"]
    + CRL_FILES
    + [f"certs/{cert}.{ext}" for cert in CRL_CLIENT_CERTS for ext in ("crt", "key")],
)

# Three nodes with embedded Keeper talking Raft over TLS. `loadDefaultCAFile` is not set for them: Keeper assumes `false` for
# the Raft connections then, unlike everything else, and their CA certificates have to be reloaded all the same.
keeper_nodes = [
    cluster.add_instance(f"node{i}", main_configs=[f"configs/keeper{i}.xml", "configs/ssl_with_default_cas.xml"] + CERT_FILES) for i in (1, 2, 3)
]


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def set_trusted_cas(instance, *cas):
    """Overwrite ca.crt (the configured `caConfig`) with the given CA certificates."""
    sources = " ".join(f"{CONFIG_DIR}/{ca}.crt" for ca in cas)
    instance.exec_in_container(["bash", "-c", f"cat {sources} > {CONFIG_DIR}/ca.crt.tmp && mv {CONFIG_DIR}/ca.crt.tmp {CONFIG_DIR}/ca.crt"])


def set_crl(bundle):
    """Overwrite crl.pem (the configured `crlFile`) of `node_with_crl` with the given CRL bundle."""
    node_with_crl.exec_in_container(
        ["bash", "-c", f"cp {CONFIG_DIR}/{bundle}.pem {CONFIG_DIR}/crl.pem.tmp && mv {CONFIG_DIR}/crl.pem.tmp {CONFIG_DIR}/crl.pem"]
    )


def set_own_certificate(instance, cert):
    """Overwrite node.crt/node.key (the configured `certificateFile`/`privateKeyFile`) with the given leaf certificate."""
    instance.exec_in_container(
        [
            "bash",
            "-c",
            f"cp {CONFIG_DIR}/{cert}.crt {CONFIG_DIR}/node.crt.tmp && mv {CONFIG_DIR}/node.crt.tmp {CONFIG_DIR}/node.crt && "
            f"cp {CONFIG_DIR}/{cert}.key {CONFIG_DIR}/node.key.tmp && mv {CONFIG_DIR}/node.key.tmp {CONFIG_DIR}/node.key",
        ]
    )


@pytest.fixture(autouse=True)
def restore_certificates(started_cluster):
    yield
    for instance in [node, node_with_default_cas] + keeper_nodes:
        set_trusted_cas(instance, "ca1")
        set_own_certificate(instance, "cert1")
        instance.query("SYSTEM RELOAD CONFIG")
    set_crl("crl_initial")
    node_with_crl.query("SYSTEM RELOAD CONFIG")
    for instance in keeper_nodes:
        kill_raft_connections(instance)
    ku.wait_nodes(cluster, keeper_nodes)


def curl_with_client_certificate(instance, cert, cacert="ca1", port=8443, extra_args=""):
    """Query an HTTPS port of `instance` presenting the given client certificate. Returns the output of curl, with CURL_FAILED if it failed."""
    return instance.exec_in_container(
        [
            "bash",
            "-c",
            f"curl --silent --show-error {extra_args} --cacert {CONFIG_DIR}/{cacert}.crt --cert {CONFIG_DIR}/{cert}.crt --key {CONFIG_DIR}/{cert}.key "
            f"'https://localhost:{port}/?query=SELECT%201' 2>&1 || echo CURL_FAILED",
        ]
    )


def https_request_with_client_certificate(cert, instance=node):
    """Query the HTTPS port of `instance` presenting the given client certificate. Returns the response, or None if the TLS handshake failed."""
    result = curl_with_client_certificate(instance, cert)
    return None if "CURL_FAILED" in result else result


def crl_request(cert, port=8443, tls12=False):
    """Query `node_with_crl` presenting the given client certificate. With TLS 1.2 the server's alert is part of the handshake,
    so it reliably shows up in the output."""
    return curl_with_client_certificate(node_with_crl, cert, "crl_root", port, "--tls-max 1.2" if tls12 else "")


def assert_eventually(predicate, description, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.5)
    assert predicate(), description


def test_server_reloads_ca(started_cluster):
    """The CAs used to verify client certificates follow the content of `caConfig` without a restart or an explicit reload."""
    assert https_request_with_client_certificate("cert1") == "1\n"
    assert https_request_with_client_certificate("cert2") is None

    # Trust both CAs: the file change alone triggers the reload.
    set_trusted_cas(node, "ca1", "ca2")
    assert_eventually(lambda: https_request_with_client_certificate("cert2") == "1\n", "cert2 is accepted after ca2 was added")
    assert https_request_with_client_certificate("cert1") == "1\n"

    # Drop the old CA: certificates issued by it are not accepted anymore.
    set_trusted_cas(node, "ca2")
    assert_eventually(lambda: https_request_with_client_certificate("cert1") is None, "cert1 is rejected after ca1 was removed")
    assert https_request_with_client_certificate("cert2") == "1\n"

    assert node.contains_in_log("Reloaded CA certificates")


def test_client_reloads_ca(started_cluster):
    """The CAs used to verify server certificates of outgoing connections follow the content of `caConfig`."""
    # `node` connects to its own HTTPS port, which serves cert1. `Connection: close` rules out reusing a pooled connection.
    query = "SELECT * FROM url('https://localhost:8443/?query=SELECT%201', 'TSV', 'x UInt8', headers('Connection'='close'))"

    set_trusted_cas(node, "ca2")
    node.query("SYSTEM RELOAD CONFIG")
    error = node.query_and_get_error(query)
    assert "certificate verify failed" in error, error

    set_trusted_cas(node, "ca1")
    node.query("SYSTEM RELOAD CONFIG")
    assert node.query(query) == "1\n"


def test_default_cas_are_kept(started_cluster):
    """With `loadDefaultCAFile` left at its default, both the CAs from `caConfig` and the default ones are trusted, before and after a reload."""
    # cert1 is trusted through `caConfig` (ca.crt = ca1), cert2 through the default CA file (SSL_CERT_FILE = ca2).
    assert https_request_with_client_certificate("cert1", node_with_default_cas) == "1\n"
    assert https_request_with_client_certificate("cert2", node_with_default_cas) == "1\n"

    reloads = int(node_with_default_cas.count_in_log("Reloaded CA certificates").strip())
    set_trusted_cas(node_with_default_cas, "ca1")  # same content, new modification time
    node_with_default_cas.query("SYSTEM RELOAD CONFIG")
    assert int(node_with_default_cas.count_in_log("Reloaded CA certificates").strip()) > reloads

    assert https_request_with_client_certificate("cert1", node_with_default_cas) == "1\n"
    assert https_request_with_client_certificate("cert2", node_with_default_cas) == "1\n"


def test_system_certificates_follows_reload(started_cluster):
    """`system.certificates` shows the CA certificates that are currently used, also after `caConfig` is changed to another file."""
    query = "SELECT path, subject LIKE '%Test Root CA {}%' FROM system.certificates WHERE NOT default"
    assert node.query(query.format(1)) == f"{CONFIG_DIR}/ca.crt\t1\n"

    node.replace_in_config(f"{CONFIG_DIR}/ssl.xml", f"{CONFIG_DIR}/ca.crt", f"{CONFIG_DIR}/ca2.crt")
    try:
        node.query("SYSTEM RELOAD CONFIG")
        assert node.query(query.format(2)) == f"{CONFIG_DIR}/ca2.crt\t1\n"
    finally:
        node.replace_in_config(f"{CONFIG_DIR}/ssl.xml", f"{CONFIG_DIR}/ca2.crt", f"{CONFIG_DIR}/ca.crt")
        node.query("SYSTEM RELOAD CONFIG")


def test_ca_directory(started_cluster):
    """`caConfig` can be a directory with certificates named by their subject hash. Replacing a certificate in it is noticed too."""
    ca_dir = f"{CONFIG_DIR}/ca_dir"
    node.exec_in_container(["bash", "-c", f"mkdir -p {ca_dir} && cp {CONFIG_DIR}/ca1.crt {ca_dir}/$(openssl x509 -noout -subject_hash -in {CONFIG_DIR}/ca1.crt).0"])
    node.replace_in_config(f"{CONFIG_DIR}/ssl.xml", f"{CONFIG_DIR}/ca.crt", ca_dir)
    try:
        node.query("SYSTEM RELOAD CONFIG")
        assert https_request_with_client_certificate("cert1") == "1\n"
        assert https_request_with_client_certificate("cert2") is None

        # Overwrite the only file in place: the set of file names in the directory does not change.
        node.exec_in_container(["bash", "-c", f"cat {CONFIG_DIR}/ca2.crt > {ca_dir}/$(openssl x509 -noout -subject_hash -in {CONFIG_DIR}/ca1.crt).0"])
        node.query("SYSTEM RELOAD CONFIG")
        assert https_request_with_client_certificate("cert1") is None
    finally:
        node.replace_in_config(f"{CONFIG_DIR}/ssl.xml", ca_dir, f"{CONFIG_DIR}/ca.crt")
        node.exec_in_container(["rm", "-rf", ca_dir])
        node.query("SYSTEM RELOAD CONFIG")


def test_crl_revokes_certificates(started_cluster):
    """With `crlFile`, a revoked client certificate and a certificate issued by a revoked intermediate CA are refused."""
    assert crl_request("crl_good") == "1\n"
    # The TLS layer on 8444 has no `caConfig` and `crlFile` of its own: it uses the ones of `openSSL.server`.
    for port in (8443, 8444):
        assert crl_request("crl_good", port, tls12=True) == "1\n"
        result = crl_request("crl_revoked", port, tls12=True)
        assert "certificate revoked" in result, result

    # The CRL of crl_int2 is empty, crl_int2 itself is revoked by crl_root.
    result = crl_request("crl_bad_int", tls12=True)
    assert "certificate revoked" in result, result


def test_crl_reload(started_cluster):
    """Changes of the CRL file are noticed without an explicit reload, also by the TLS layer on 8444, and without `crlFile`
    revoked certificates are accepted."""
    # Connect to the TLS layer first: its context is created at the first connection and must see the change later.
    assert crl_request("crl_good", 8444, tls12=True) == "1\n"

    set_crl("crl_more")
    assert_eventually(lambda: "certificate revoked" in crl_request("crl_good", tls12=True), "crl_good is refused after it was revoked")
    assert_eventually(
        lambda: "certificate revoked" in crl_request("crl_good", 8444, tls12=True),
        "crl_good is refused on the TLS layer that uses the CRL of openSSL.server",
    )

    config = f"{CONFIG_DIR}/ssl_with_crl.xml"
    crl_file = f"<crlFile>{CONFIG_DIR}/crl.pem</crlFile>"
    node_with_crl.replace_in_config(config, crl_file, "<crlFile></crlFile>")
    try:
        node_with_crl.query("SYSTEM RELOAD CONFIG")
        assert crl_request("crl_revoked") == "1\n"
        assert crl_request("crl_good") == "1\n"
    finally:
        node_with_crl.replace_in_config(config, "<crlFile></crlFile>", crl_file)
        node_with_crl.query("SYSTEM RELOAD CONFIG")


def test_crl_client(started_cluster):
    """The server certificates of outgoing connections are checked against `openSSL.client.crlFile`."""
    # `node_with_crl` connects to its own HTTPS port, which serves crl_server. `Connection: close` rules out reusing a pooled connection.
    query = "SELECT * FROM url('https://localhost:8443/?query=SELECT%201', 'TSV', 'x UInt8', headers('Connection'='close'))"
    assert node_with_crl.query(query) == "1\n"

    set_crl("crl_more")
    node_with_crl.query("SYSTEM RELOAD CONFIG")
    error = node_with_crl.query_and_get_error(query)
    assert "certificate verify failed" in error, error


def session_request(instance, cert, cacert, port, tls, session_file, save):
    """Query `instance` with `openssl s_client` presenting the given client certificate. With `save` the TLS session is written
    to `session_file`, otherwise the session from there, if the server gave one, is offered for resumption. Returns the output."""
    session_args = f"-sess_out {session_file}" if save else f"$([ -f {session_file} ] && echo -sess_in {session_file})"
    return instance.exec_in_container(
        [
            "bash",
            "-c",
            f"printf 'GET /?query=SELECT%%201 HTTP/1.0\\r\\n\\r\\n' | openssl s_client -{tls} -ign_eof -connect localhost:{port} "
            f"-CAfile {CONFIG_DIR}/{cacert}.crt -cert {CONFIG_DIR}/{cert}.crt -cert_chain {CONFIG_DIR}/{cert}.crt -key {CONFIG_DIR}/{cert}.key "
            f"{session_args} 2>&1 || true",
        ]
    )


@pytest.mark.parametrize("tls", ["tls1_2", "tls1_3"])
def test_crl_session_resumption(started_cluster, tls):
    """A TLS session saved before a certificate was revoked does not let the certificate in after the revocation."""
    # Control: without `crlFile` the same client resumes its session.
    session_file = f"/tmp/session_{tls}.pem"
    node.exec_in_container(["rm", "-f", session_file])
    assert "200 OK" in session_request(node, "cert1", "ca1", 8443, tls, session_file, save=True)
    result = session_request(node, "cert1", "ca1", 8443, tls, session_file, save=False)
    assert "Reused," in result and "200 OK" in result, result

    sessions = {port: f"/tmp/crl_session_{tls}_{port}.pem" for port in (8443, 8444)}
    for port, session_file in sessions.items():
        node_with_crl.exec_in_container(["rm", "-f", session_file])
        result = session_request(node_with_crl, "crl_good", "crl_root", port, tls, session_file, save=True)
        assert "200 OK" in result, result

    set_crl("crl_more")
    node_with_crl.query("SYSTEM RELOAD CONFIG")
    for port, session_file in sessions.items():
        result = session_request(node_with_crl, "crl_good", "crl_root", port, tls, session_file, save=False)
        assert "Reused," not in result and "200 OK" not in result, result
        assert "certificate revoked" in result, result


def test_crl_added_at_runtime(started_cluster):
    """A `crlFile` added to a section that started without one is not applied before a restart: that context resumes TLS sessions."""
    config = f"{CONFIG_DIR}/ssl.xml"
    ca_config = f"<caConfig>{CONFIG_DIR}/ca.crt</caConfig>"
    with_crl = f"{ca_config}<crlFile>{CONFIG_DIR}/crl_initial.pem</crlFile>"
    node.replace_in_config(config, ca_config, with_crl)
    try:
        node.query("SYSTEM RELOAD CONFIG")
        # crl_initial.pem has no CRL of ca1, so cert1 would be refused if the file were applied.
        assert https_request_with_client_certificate("cert1") == "1\n"
        assert node.contains_in_log("are applied after a restart")
    finally:
        node.replace_in_config(config, with_crl, ca_config)
        node.query("SYSTEM RELOAD CONFIG")


def test_crl_keeper_raft(started_cluster):
    """The Raft port of Keeper checks client certificates against `crlFile` of `openSSL.server` too."""
    for cert, accepted in (("crl_good", True), ("crl_revoked", False), ("crl_bad_int", False)):
        chain = f"-cert_chain {CONFIG_DIR}/{cert}.crt"
        assert raft_port_accepts_client_certificate(node_with_crl, node_with_crl, cert, chain) == accepted, cert


def kill_raft_connections(instance):
    instance.exec_in_container(
        ["bash", "-c", "ss --kill -tn state established '( dport = :9234 or sport = :9234 )' > /dev/null"], nothrow=True
    )


def raft_port_accepts_client_certificate(instance, target, cert, extra_args=""):
    """Whether the Raft port of `target` completes a TLS handshake with a client that presents `cert`."""
    # With TLS 1.2 the server verifies the client certificate before the handshake completes on the client side,
    # so a rejected certificate reliably shows up as a failed handshake in s_client.
    result = instance.exec_in_container(
        [
            "bash",
            "-c",
            f"openssl s_client -brief -tls1_2 -connect {target.name}:9234 -cert {CONFIG_DIR}/{cert}.crt -key {CONFIG_DIR}/{cert}.key "
            f"{extra_args} </dev/null 2>&1 || true",
        ]
    )
    return "CONNECTION ESTABLISHED" in result


def raft_port_certificate_issuer(instance, target):
    return instance.exec_in_container(
        [
            "bash",
            "-c",
            f"openssl s_client -connect {target.name}:9234 </dev/null 2>/dev/null | openssl x509 -noout -issuer 2>/dev/null || true",
        ]
    ).strip()


def check_keeper_cluster_works(path):
    connections = []
    try:
        for instance in keeper_nodes:
            connections.append(ku.get_fake_zk(cluster, instance.name))
        connections[0].create(path, b"data")
        for connection in connections:
            connection.sync(path)
            assert connection.get(path)[0] == b"data"
    finally:
        for connection in connections:
            connection.stop()
            connection.close()


def reload_and_reconnect_raft():
    for instance in keeper_nodes:
        instance.query("SYSTEM RELOAD CONFIG")
    for instance in keeper_nodes:
        kill_raft_connections(instance)
    ku.wait_nodes(cluster, keeper_nodes)


def test_keeper_raft_reloads_ca(started_cluster):
    """Rotate the CA of the Raft connections between Keeper nodes without restarting them."""
    run = uuid.uuid4().hex
    ku.wait_nodes(cluster, keeper_nodes)
    check_keeper_cluster_works(f"/before_{run}")
    assert "Test Root CA 1" in raft_port_certificate_issuer(keeper_nodes[0], keeper_nodes[1])

    # 1. Trust the new CA in addition to the old one.
    for instance in keeper_nodes:
        set_trusted_cas(instance, "ca1", "ca2")
    reload_and_reconnect_raft()
    check_keeper_cluster_works(f"/both_cas_{run}")

    # 2. Switch the nodes to certificates issued by the new CA.
    for instance in keeper_nodes:
        set_own_certificate(instance, "cert2")
    reload_and_reconnect_raft()
    check_keeper_cluster_works(f"/new_certs_{run}")
    for target in keeper_nodes[1:]:
        assert "Test Root CA 2" in raft_port_certificate_issuer(keeper_nodes[0], target)

    # 3. Stop trusting the old CA.
    for instance in keeper_nodes:
        set_trusted_cas(instance, "ca2")
    reload_and_reconnect_raft()
    check_keeper_cluster_works(f"/new_ca_{run}")

    assert raft_port_accepts_client_certificate(keeper_nodes[0], keeper_nodes[1], "cert2")
    assert not raft_port_accepts_client_certificate(keeper_nodes[0], keeper_nodes[1], "cert1")
