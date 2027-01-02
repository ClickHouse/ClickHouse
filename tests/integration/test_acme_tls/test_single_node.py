import logging
import time
import requests

import pytest

from helpers.cluster import ClickHouseCluster

logging.getLogger().setLevel(logging.INFO)
logging.getLogger().addHandler(logging.StreamHandler())

single_replica_cluster = ClickHouseCluster(__file__)
node = single_replica_cluster.add_instance(
    "node_acme",
    main_configs=[
        "configs/config.xml",
        "configs/client_ca.crt",
        "configs/client.crt",
        "configs/client.key",
    ],
    stay_alive=True,
    with_zookeeper=True,
    with_letsencrypt_pebble=True,

    ipv4_address="10.5.11.11",  # never copy-paste this line
)


@pytest.fixture(scope="module")
def started_single_replica_cluster():
    try:
        single_replica_cluster.start()
        yield single_replica_cluster
    finally:
        single_replica_cluster.shutdown()


def test_acme_authorization(started_single_replica_cluster):
    # Let Pebble know where to find our server
    requests.post(
        'http://10.5.11.3:8055/add-a',
        json={'host': 'single.integration-tests.clickhouse.com', 'addresses': ['10.5.11.11']}
    )

    for _ in range(120):
        time.sleep(1)

        curl_result = node.exec_in_container(
            [
                "bash",
                "-c",
                "curl -k -v 'https://127.0.0.1:3443' 2>&1 | grep issuer: || true",
            ]
        )

        if not curl_result:
            continue

        assert "CN=Pebble Intermediate CA" in curl_result

        zk = started_single_replica_cluster.get_kazoo_client("zoo1")
        zk.start()

        assert zk.exists("/clickhouse/acme")
        assert zk.exists("/clickhouse/acme/10.5.11.2")
        assert zk.exists("/clickhouse/acme/10.5.11.2/account_private_key")
        assert zk.exists("/clickhouse/acme/10.5.11.2/challenges")
        assert zk.exists("/clickhouse/acme/10.5.11.2/domains")
        assert len(zk.get_children("/clickhouse/acme/10.5.11.2/domains")) == 1

        return

    raise Exception("Failed to get expected certificate issuer")


def test_show_certificate(started_single_replica_cluster):
    # Let Pebble know where to find our server
    requests.post(
        'http://10.5.11.3:8055/add-a',
        json={'host': 'single.integration-tests.clickhouse.com', 'addresses': ['10.5.11.11']}
    )

    # With ACME the SSL context of the server never receives a certificate, so `showCertificate`
    # has to report the certificate held by the certificate reloader.
    certificate = ""
    for _ in range(120):
        certificate = node.query("SELECT showCertificate()")
        if "CN=Pebble Intermediate CA" in certificate:
            return

        time.sleep(1)

    raise Exception(f"showCertificate() did not report the ACME certificate: {certificate}")


CONFIG_DIR = "/etc/clickhouse-server/config.d"


def tls_handshake(port, client_certificate, starttls=None):
    """Connect with `openssl s_client` and return its output.

    TLS 1.2: with TLS 1.3 the client reports the connection as established before the server
    has checked the client certificate."""
    options = f"-starttls {starttls}" if starttls else ""
    if client_certificate:
        options += f" -cert {CONFIG_DIR}/client.crt -key {CONFIG_DIR}/client.key"
    return node.exec_in_container(
        [
            "bash",
            "-c",
            f"openssl s_client -connect 127.0.0.1:{port} -tls1_2 {options} -brief </dev/null 2>&1 || true",
        ]
    )


def test_layer_without_key_pair_verifies_clients(started_single_replica_cluster):
    """A `tls` layer and a `postgres` module without their own key pair serve the ACME certificate,
    but verify clients as they are configured themselves.
    A layer that sets none of the verification keys serves the ACME certificate too."""
    requests.post(
        'http://10.5.11.3:8055/add-a',
        json={'host': 'single.integration-tests.clickhouse.com', 'addresses': ['10.5.11.11']}
    )

    for _ in range(120):
        curl_result = node.exec_in_container(
            [
                "bash",
                "-c",
                "curl -k -v 'https://127.0.0.1:3443' 2>&1 | grep issuer: || true",
            ]
        )
        if curl_result:
            break
        time.sleep(1)
    assert "CN=Pebble Intermediate CA" in curl_result

    result = tls_handshake(3461, False)
    assert "CONNECTION ESTABLISHED" in result
    assert "Pebble Intermediate CA" in result

    for port, starttls in ((5460, "postgres"), (3460, None)):
        assert "CONNECTION ESTABLISHED" not in tls_handshake(port, False, starttls)

        result = tls_handshake(port, True, starttls)
        assert "CONNECTION ESTABLISHED" in result
        assert "Pebble Intermediate CA" in result

