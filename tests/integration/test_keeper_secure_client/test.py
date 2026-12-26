#!/usr/bin/env python3

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1",
    main_configs=[
        "configs/enable_secure_keeper.xml",
        "configs/ssl_conf.xml",
        "configs/dhparam.pem",
        "configs/server.crt",
        "configs/server.key",
    ],
)
node2 = cluster.add_instance(
    "node2",
    main_configs=[
        "configs/use_secure_keeper.xml",
        "configs/ssl_conf.xml",
        "configs/server.crt",
        "configs/server.key",
    ],
)
# Same secure Keeper, but this client actually verifies the certificate it is presented.
node3 = cluster.add_instance(
    "node3",
    main_configs=[
        "configs/use_secure_keeper.xml",
        "configs/ssl_conf_verify.xml",
        "configs/server.crt",
        "configs/server.key",
    ],
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()

        yield cluster

    finally:
        cluster.shutdown()


def test_connection(started_cluster):
    # just nothrow
    node2.query_with_retry("SELECT * FROM system.zookeeper WHERE path = '/'")


def test_connection_verifying_certificate(started_cluster):
    # The socket connects to the address <host>node1</host> resolves to, so this only succeeds if
    # the certificate is matched against `node1` rather than against that address.
    node3.query_with_retry("SELECT * FROM system.zookeeper WHERE path = '/'")


def test_keeper_client_four_letter_word(started_cluster):
    # The certificate is verified, so this also checks that it is matched against `node1`.
    data = node1.exec_in_container(
        [
            "bash",
            "-c",
            "clickhouse keeper-client -h node1 -p 10181 --secure "
            "--tls-ca-file /etc/clickhouse-server/config.d/server.crt -q 'flwc ruok'",
        ],
        privileged=True,
    )
    assert data.strip() == "imok"


def test_keeper_client_four_letter_word_secure_node(started_cluster):
    # The node and its <secure>1</secure> come from the server config (use_secure_keeper.xml), not from --secure.
    data = node3.exec_in_container(
        [
            "bash",
            "-c",
            "clickhouse keeper-client -c /etc/clickhouse-server/config.xml "
            "--tls-ca-file /etc/clickhouse-server/config.d/server.crt -q 'flwc ruok'",
        ],
        privileged=True,
    )
    assert data.strip() == "imok"


def test_keeper_client_distrusted_public_keys(started_cluster):
    # keeper-client applies the distrusted keys of the file it reads the connection from.
    key = node3.exec_in_container(
        [
            "bash",
            "-c",
            "openssl x509 -in /etc/clickhouse-server/config.d/server.crt -pubkey -noout"
            " | openssl pkey -pubin -outform der | openssl dgst -sha256 -r | cut -d' ' -f1",
        ]
    ).strip()
    assert len(key) == 64

    def run(distrusted):
        config = (
            "<clickhouse><zookeeper><node><host>node1</host><port>10181</port><secure>1</secure></node></zookeeper>"
            f"<openSSL><distrustedPublicKeys><sha256>{distrusted}</sha256></distrustedPublicKeys></openSSL></clickhouse>"
        )
        return (
            node3.exec_in_container(
                [
                    "bash",
                    "-c",
                    f"echo '{config}' > /tmp/keeper_client_distrusted.xml && "
                    "clickhouse keeper-client -c /tmp/keeper_client_distrusted.xml "
                    "--tls-ca-file /etc/clickhouse-server/config.d/server.crt -q 'flwc ruok' 2>&1; echo rc=$?",
                ],
                privileged=True,
            )
            .strip()
            .splitlines()
        )

    listed = run(key)
    assert listed[-1] != "rc=0" and "imok" not in listed, listed
    assert any("certificate verify failed" in line for line in listed), listed

    assert run("0" * 64)[-2:] == ["imok", "rc=0"]
