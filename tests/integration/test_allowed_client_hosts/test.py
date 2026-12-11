import logging
import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
server = cluster.add_instance("server", user_configs=["configs/users.d/network.xml"])

clientA1 = cluster.add_instance("clientA1", hostname="clientA1.com")
clientA2 = cluster.add_instance("clientA2", hostname="clientA2.com")
clientA3 = cluster.add_instance("clientA3", hostname="clientA3.com")


def check_clickhouse_is_ok(client_node, server_node):
    assert (
        client_node.exec_in_container(
            ["bash", "-c", "/usr/bin/curl -s {}:8123 ".format(server_node.hostname)]
        )
        == "Ok.\n"
    )


def query_from_one_node_to_another(client_node, server_node, query):
    check_clickhouse_is_ok(client_node, server_node)
    res1 = client_node.exec_in_container(["ip", "address", "show"])
    res2 = client_node.exec_in_container(["host", "clientA1.com"])
    res3 = client_node.exec_in_container(["host", "clientA2.com"])
    res4 = client_node.exec_in_container(["host", "clientA3.com"])

    logging.debug(f"IP: {res1}, A1 {res2}, A2 {res3}, A3 {res4}")

    return client_node.exec_in_container(
        [
            "bash",
            "-c",
            "/usr/bin/clickhouse client --host {} --query {!r}".format(
                server_node.hostname, query
            ),
        ]
    )


def query(node, query):
    return query_from_one_node_to_another(node, node, query)


@pytest.fixture(scope="module", autouse=True)
def setup_nodes():
    try:
        cluster.start()
        query(server, "DROP TABLE IF EXISTS test_allowed_client_hosts")
        query(
            server,
            "CREATE TABLE test_allowed_client_hosts (x Int32) ENGINE = MergeTree() ORDER BY tuple()",
        )
        query(server, "INSERT INTO test_allowed_client_hosts VALUES (5)")

        s = query(server, "SELECT fqdn(), hostName()")
        a1 = query(clientA1, "SELECT fqdn(), hostName()")
        a2 = query(clientA2, "SELECT fqdn(), hostName()")
        a3 = query(clientA3, "SELECT fqdn(), hostName()")

        logging.debug(f"s:{s}, a1:{a1}, a2:{a2}, a3:{a3}")

        yield cluster

    finally:
        cluster.shutdown()


def test_allowed_host():
    expected_to_pass = [clientA1, clientA3]

    # Reverse DNS lookup currently isn't working as expected in this test.
    # For example, it gives something like "vitbartestallowedclienthosts_clientB1_1.vitbartestallowedclienthosts_default" instead of "clientB001.ru".
    # Maybe we should setup the test network better.
    # expected_to_pass.extend([clientB1, clientB2, clientB3, clientC1, clientC2, clientD1, clientD3])
    # expected_to_fail.extend([clientC3, clientD2])

    for client_node in expected_to_pass:
        assert (
            query_from_one_node_to_another(
                client_node, server, "SELECT * FROM test_allowed_client_hosts"
            )
            == "5\n"
        )


def test_denied_host():
    expected_to_fail = [clientA2]

    for client_node in expected_to_fail:
        with pytest.raises(Exception, match=r"default: Authentication failed"):
            query_from_one_node_to_another(
                client_node, server, "SELECT * FROM test_allowed_client_hosts"
            )


def test_remote_to_the_server_itself():
    # `remote('127.0.0.2', ...)` makes the server connect to itself, and this connection comes from 127.0.0.1,
    # which is allowed for `default`. It must not let a client from another host act as `default`:
    # the allowed hosts are checked against the address of the client as well.
    query(server, "CREATE USER IF NOT EXISTS remote_user")
    query(
        server,
        "GRANT REMOTE ON *.*, CREATE TEMPORARY TABLE ON *.* TO remote_user",
    )

    def query_as_remote_user(client_node, query):
        return client_node.exec_in_container(
            [
                "bash",
                "-c",
                "/usr/bin/clickhouse client --host {} --user remote_user --query {!r}".format(
                    server.hostname, query
                ),
            ]
        )

    to_itself = "remote('127.0.0.2', default.test_allowed_client_hosts, 'default', '')"
    to_itself_in_two_hops = "remote('127.0.0.2', view(SELECT * FROM remote('127.0.0.3', default.test_allowed_client_hosts, 'default', '')), 'remote_user', '')"

    # clientA2 is allowed for `remote_user`, but not for `default`.
    assert query_as_remote_user(clientA2, "SELECT currentUser()") == "remote_user\n"

    for denied_query in [
        f"SELECT * FROM {to_itself}",
        f"DESCRIBE {to_itself}",
        f"INSERT INTO FUNCTION {to_itself} VALUES (6)",
        f"SELECT * FROM {to_itself_in_two_hops}",
    ]:
        with pytest.raises(Exception, match=r"default: Authentication failed"):
            query_as_remote_user(clientA2, denied_query)

    # clientA1 is allowed for both users.
    assert query_as_remote_user(clientA1, f"SELECT * FROM {to_itself}") == "5\n"
    assert (
        query_as_remote_user(clientA1, f"SELECT * FROM {to_itself_in_two_hops}")
        == "5\n"
    )

    query(server, "DROP USER remote_user")
