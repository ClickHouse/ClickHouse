# pylint: disable=wrong-import-order
# pylint: disable=line-too-long
# pylint: disable=redefined-builtin
# pylint: disable=redefined-outer-name
# pylint: disable=protected-access
# pylint: disable=broad-except

import contextlib
import logging
import os
import sys
import time

import grpc
import psycopg2
import pymysql.connections
import pymysql.err
import pytest
import requests
from kazoo.exceptions import NodeExistsError
from requests.exceptions import ConnectionError
from urllib3.util.retry import Retry

from helpers.client import Client, QueryRuntimeException
from helpers.cluster import ClickHouseCluster

script_dir = os.path.dirname(os.path.realpath(__file__))
grpc_protocol_pb2_dir = os.path.join(script_dir, "grpc_protocol_pb2")
if grpc_protocol_pb2_dir not in sys.path:
    sys.path.append(grpc_protocol_pb2_dir)
import clickhouse_grpc_pb2  # Execute grpc_protocol_pb2/generate.py to generate these modules.
import clickhouse_grpc_pb2_grpc

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=[
        "configs/overrides_from_zk.xml",
        "configs/ssl_conf.xml",
        "configs/dhparam.pem",
        "configs/server.crt",
        "configs/server.key",
    ],
    user_configs=["configs/default_passwd.xml"],
    with_zookeeper=True,
    # Bug in TSAN reproduces in this test https://github.com/grpc/grpc/issues/29550#issuecomment-1188085387
    env_variables={
        "TSAN_OPTIONS": "report_atomic_races=0 " + os.getenv("TSAN_OPTIONS", default="")
    },
)


LOADS_QUERY = "SELECT value FROM system.events WHERE event = 'MainConfigLoads'"


@pytest.fixture(name="cluster", scope="module")
def fixture_cluster():
    try:
        cluster.add_zookeeper_startup_command(configure_from_zk)
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(name="zk", scope="module")
def fixture_zk(cluster):
    return cluster.get_kazoo_client("zoo1")


def get_client(cluster, port):
    return Client(
        host=cluster.get_instance_ip("instance"),
        port=port,
        command=cluster.client_bin_path,
    )


def get_mysql_client(cluster, port):
    start_time = time.monotonic()
    while True:
        try:
            return pymysql.connections.Connection(
                host=cluster.get_instance_ip("instance"),
                user="default",
                password="",
                database="default",
                port=port,
            )
        except pymysql.err.OperationalError:
            if time.monotonic() - start_time > 10:
                raise
            time.sleep(0.1)


def get_pgsql_client(cluster, port):
    start_time = time.monotonic()
    while True:
        try:
            return psycopg2.connect(
                host=cluster.get_instance_ip("instance"),
                user="postgresql",
                password="123",
                database="default",
                port=port,
            )
        except psycopg2.OperationalError:
            if time.monotonic() - start_time > 10:
                raise
            time.sleep(0.1)


@contextlib.contextmanager
def get_grpc_channel(cluster, port):
    host_port = cluster.get_instance_ip("instance") + f":{port}"
    channel = grpc.insecure_channel(host_port)
    grpc.channel_ready_future(channel).result(timeout=10)
    try:
        yield channel
    finally:
        channel.close()


def grpc_query(channel, query_text):
    query_info = clickhouse_grpc_pb2.QueryInfo(query=query_text)
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(channel)
    result = stub.ExecuteQuery(query_info)
    if result and result.HasField("exception"):
        raise Exception(result.exception.display_text)
    return result.output.decode()


def configure_from_zk(zk, querier=None):
    default_config = [
        ("/clickhouse/listen_hosts", b"<listen_host>0.0.0.0</listen_host>"),
        ("/clickhouse/ports/tcp", b"9000"),
        ("/clickhouse/ports/http", b"8123"),
        ("/clickhouse/ports/mysql", b"9004"),
        ("/clickhouse/ports/postgresql", b"9005"),
        ("/clickhouse/ports/grpc", b"9100"),
        ("/clickhouse/http_handlers", b"<defaults/>"),
    ]
    for path, value in default_config:
        if querier is not None:
            loads_before = querier(LOADS_QUERY)
        has_changed = False
        try:
            zk.create(path=path, value=value, makepath=True)
            has_changed = True
        except NodeExistsError:
            if zk.get(path)[0] != value:
                zk.set(path=path, value=value)
                has_changed = True
        if has_changed and querier is not None:
            wait_loaded_config_changed(loads_before, querier)


@contextlib.contextmanager
def sync_loaded_config(querier):
    # Depending on whether we test a change on tcp or http
    # we monitor changes using the other, untouched, protocol
    loads_before = querier(LOADS_QUERY)
    yield
    wait_loaded_config_changed(loads_before, querier)


def wait_loaded_config_changed(loads_before, querier):
    loads_after = None
    start_time = time.monotonic()
    while time.monotonic() - start_time < 60:
        try:
            loads_after = querier(LOADS_QUERY)
            if loads_after != loads_before:
                return
        except (QueryRuntimeException, ConnectionError):
            pass
        time.sleep(0.1)
    assert loads_after is not None and loads_after != loads_before


@contextlib.contextmanager
def default_client(cluster, zk, restore_via_http=False):
    client = get_client(cluster, port=9000)
    try:
        yield client
    finally:
        querier = instance.http_query if restore_via_http else client.query
        configure_from_zk(zk, querier)


def test_change_tcp_port(cluster, zk):
    with default_client(cluster, zk, restore_via_http=True) as client:
        assert client.query("SELECT 1") == "1\n"
        with sync_loaded_config(instance.http_query):
            zk.set("/clickhouse/ports/tcp", b"9090")
        with pytest.raises(QueryRuntimeException, match="Connection refused"):
            client.query("SELECT 1")
        client_on_new_port = get_client(cluster, port=9090)
        assert client_on_new_port.query("SELECT 1") == "1\n"


def test_change_http_port(cluster, zk):
    with default_client(cluster, zk) as client:
        retry_strategy = Retry(total=10, backoff_factor=0.1)
        assert instance.http_query("SELECT 1", retry_strategy=retry_strategy) == "1\n"
        with sync_loaded_config(client.query):
            zk.set("/clickhouse/ports/http", b"9090")
        with pytest.raises(ConnectionError, match="Connection refused"):
            instance.http_query("SELECT 1")
        assert instance.http_query("SELECT 1", port=9090) == "1\n"


def test_change_mysql_port(cluster, zk):
    with default_client(cluster, zk) as client:
        mysql_client = get_mysql_client(cluster, port=9004)
        assert mysql_client.query("SELECT 1") == 1
        with sync_loaded_config(client.query):
            zk.set("/clickhouse/ports/mysql", b"9090")
        with pytest.raises(pymysql.err.OperationalError, match="Lost connection"):
            mysql_client.query("SELECT 1")
        mysql_client_on_new_port = get_mysql_client(cluster, port=9090)
        assert mysql_client_on_new_port.query("SELECT 1") == 1


def test_change_postgresql_port(cluster, zk):
    with default_client(cluster, zk) as client:
        pgsql_client = get_pgsql_client(cluster, port=9005)
        cursor = pgsql_client.cursor()
        cursor.execute("SELECT 1")
        assert cursor.fetchall() == [(1,)]
        with sync_loaded_config(client.query):
            zk.set("/clickhouse/ports/postgresql", b"9090")
        with pytest.raises(psycopg2.OperationalError, match="closed"):
            cursor.execute("SELECT 1")
        pgsql_client_on_new_port = get_pgsql_client(cluster, port=9090)
        cursor = pgsql_client_on_new_port.cursor()
        cursor.execute("SELECT 1")
        assert cursor.fetchall() == [(1,)]


def test_change_grpc_port(cluster, zk):
    with default_client(cluster, zk) as client:
        with get_grpc_channel(cluster, port=9100) as grpc_channel:
            assert grpc_query(grpc_channel, "SELECT 1") == "1\n"
            with sync_loaded_config(client.query):
                zk.set("/clickhouse/ports/grpc", b"9090")
            with pytest.raises(
                grpc._channel._InactiveRpcError, match="StatusCode.UNAVAILABLE"
            ):
                grpc_query(grpc_channel, "SELECT 1")

        with get_grpc_channel(cluster, port=9090) as grpc_channel_on_new_port:
            assert grpc_query(grpc_channel_on_new_port, "SELECT 1") == "1\n"


def test_remove_tcp_port(cluster, zk):
    with default_client(cluster, zk, restore_via_http=True) as client:
        assert client.query("SELECT 1") == "1\n"
        with sync_loaded_config(instance.http_query):
            zk.delete("/clickhouse/ports/tcp")
        with pytest.raises(QueryRuntimeException, match="Connection refused"):
            client.query("SELECT 1")


def test_remove_http_port(cluster, zk):
    with default_client(cluster, zk) as client:
        assert instance.http_query("SELECT 1") == "1\n"
        with sync_loaded_config(client.query):
            zk.delete("/clickhouse/ports/http")
        with pytest.raises(ConnectionError, match="Connection refused"):
            instance.http_query("SELECT 1")


def test_remove_mysql_port(cluster, zk):
    with default_client(cluster, zk) as client:
        mysql_client = get_mysql_client(cluster, port=9004)
        assert mysql_client.query("SELECT 1") == 1
        with sync_loaded_config(client.query):
            zk.delete("/clickhouse/ports/mysql")
        with pytest.raises(pymysql.err.OperationalError, match="Lost connection"):
            mysql_client.query("SELECT 1")


def test_remove_postgresql_port(cluster, zk):
    with default_client(cluster, zk) as client:
        pgsql_client = get_pgsql_client(cluster, port=9005)
        cursor = pgsql_client.cursor()
        cursor.execute("SELECT 1")
        assert cursor.fetchall() == [(1,)]
        with sync_loaded_config(client.query):
            zk.delete("/clickhouse/ports/postgresql")
        with pytest.raises(psycopg2.OperationalError, match="closed"):
            cursor.execute("SELECT 1")


def test_remove_grpc_port(cluster, zk):
    with default_client(cluster, zk) as client:
        with get_grpc_channel(cluster, port=9100) as grpc_channel:
            assert grpc_query(grpc_channel, "SELECT 1") == "1\n"
            with sync_loaded_config(client.query):
                zk.delete("/clickhouse/ports/grpc")
            with pytest.raises(
                grpc._channel._InactiveRpcError, match="StatusCode.UNAVAILABLE"
            ):
                grpc_query(grpc_channel, "SELECT 1")


def test_change_listen_host(cluster, zk):
    localhost_client = Client(
        host="127.0.0.1", port=9000, command="/usr/bin/clickhouse"
    )
    # Clear LLVM_PROFILE_FILE so this manually-launched clickhouse process
    # does not race with the server over the same profraw merge-pool slots.
    localhost_client.command = [
        "docker",
        "exec",
        "-i",
        "-e",
        "LLVM_PROFILE_FILE=",
        instance.docker_id,
    ] + localhost_client.command
    try:
        client = get_client(cluster, port=9000)
        with sync_loaded_config(localhost_client.query):
            zk.set("/clickhouse/listen_hosts", b"<listen_host>127.0.0.1</listen_host>")
        with pytest.raises(QueryRuntimeException, match="Connection refused"):
            client.query("SELECT 1")
        assert localhost_client.query("SELECT 1") == "1\n"
    finally:
        configure_from_zk(zk, localhost_client.query)


PROTOCOLS_CONFIG = "/etc/clickhouse-server/config.d/99-protocols.xml"
INTERSERVER_LISTEN_CONFIG = "/etc/clickhouse-server/config.d/99-interserver-listen.xml"


def get_localhost_client(port):
    client = Client(host="127.0.0.1", port=port, command="/usr/bin/clickhouse")
    # Clear LLVM_PROFILE_FILE so this manually-launched clickhouse process
    # does not race with the server over the same profraw merge-pool slots.
    client.command = [
        "docker",
        "exec",
        "-i",
        "-e",
        "LLVM_PROFILE_FILE=",
        instance.docker_id,
    ] + client.command
    return client


def tcp_endpoint_config(host):
    host_element = "" if host is None else f"<host>{host}</host>"
    return (
        "<clickhouse><protocols><tcp_endpoint><type>tcp</type>"
        f"{host_element}<port>9010</port>"
        "</tcp_endpoint></protocols></clickhouse>"
    )


@pytest.mark.parametrize(
    "initial_host", ["own_address", None], ids=["own_address", "listen_host"]
)
def test_change_protocol_host(cluster, initial_host):
    if initial_host == "own_address":
        initial_host = cluster.get_instance_ip("instance")
    try:
        instance.replace_config(PROTOCOLS_CONFIG, tcp_endpoint_config(initial_host))
        instance.query("SYSTEM RELOAD CONFIG")
        client = get_client(cluster, port=9010)
        assert client.query("SELECT 1") == "1\n"

        instance.replace_config(PROTOCOLS_CONFIG, tcp_endpoint_config("127.0.0.1"))
        instance.query("SYSTEM RELOAD CONFIG")
        with pytest.raises(QueryRuntimeException, match="Connection refused"):
            client.query("SELECT 1")
        assert get_localhost_client(9010).query("SELECT 1") == "1\n"
    finally:
        instance.replace_config(PROTOCOLS_CONFIG, "<clickhouse/>")
        instance.query("SYSTEM RELOAD CONFIG")


def protocol_type_config(endpoint, probe="<type>tcp</type>"):
    return (
        "<clickhouse><protocols>"
        "<probe_http><type>http</type></probe_http>"
        f"<probe>{probe}</probe>"
        f"<reload_probe>{endpoint}<port>9010</port></reload_probe>"
        "</protocols></clickhouse>"
    )


def assert_native_protocol(cluster, url):
    response = requests.get(url, params={"query": "SELECT 1"}, timeout=10)
    assert response.status_code == 400
    assert "is for clickhouse-client program" in response.text
    assert get_client(cluster, port=9010).query("SELECT 1", timeout=60) == "1\n"


def test_change_protocol_type(cluster):
    url = f"http://{cluster.get_instance_ip('instance')}:9010/"
    try:
        instance.replace_config(
            PROTOCOLS_CONFIG, protocol_type_config("<type>http</type>")
        )
        instance.query("SYSTEM RELOAD CONFIG")
        assert instance.http_query("SELECT 1", port=9010) == "1\n"

        # The endpoint's own `type` changes.
        instance.replace_config(
            PROTOCOLS_CONFIG, protocol_type_config("<type>tcp</type>")
        )
        instance.query("SYSTEM RELOAD CONFIG")
        assert_native_protocol(cluster, url)

        # The endpoint now takes its stack from another module through `impl`.
        instance.replace_config(
            PROTOCOLS_CONFIG, protocol_type_config("<impl>probe_http</impl>")
        )
        instance.query("SYSTEM RELOAD CONFIG")
        assert instance.http_query("SELECT 1", port=9010) == "1\n"

        # The endpoint references another module.
        instance.replace_config(
            PROTOCOLS_CONFIG, protocol_type_config("<impl>probe</impl>")
        )
        instance.query("SYSTEM RELOAD CONFIG")
        assert_native_protocol(cluster, url)

        # Only the type of the referenced module changes.
        instance.replace_config(
            PROTOCOLS_CONFIG,
            protocol_type_config("<impl>probe</impl>", "<type>http</type>"),
        )
        instance.query("SYSTEM RELOAD CONFIG")
        assert instance.http_query("SELECT 1", port=9010) == "1\n"

        # A `tls` layer is added above the same `http` protocol.
        instance.replace_config(
            PROTOCOLS_CONFIG,
            protocol_type_config(
                "<impl>probe</impl>", "<type>tls</type><impl>probe_http</impl>"
            ),
        )
        instance.query("SYSTEM RELOAD CONFIG")
        response = requests.get(
            f"https://{cluster.get_instance_ip('instance')}:9010/",
            params={"query": "SELECT 1"},
            verify=False,
            timeout=10,
        )
        assert response.text == "1\n"
    finally:
        instance.replace_config(PROTOCOLS_CONFIG, "<clickhouse/>")
        instance.query("SYSTEM RELOAD CONFIG")


def test_change_interserver_listen_host(cluster):
    url = f"http://{cluster.get_instance_ip('instance')}:9009/ping"
    try:
        assert requests.get(url, timeout=10).text == "Ok.\n"
        instance.replace_config(
            INTERSERVER_LISTEN_CONFIG,
            "<clickhouse><interserver_listen_host>127.0.0.1</interserver_listen_host></clickhouse>",
        )
        instance.query("SYSTEM RELOAD CONFIG")
        with pytest.raises(ConnectionError, match="Connection refused"):
            requests.get(url, timeout=10)
        assert (
            instance.exec_in_container(
                ["bash", "-c", "curl -s http://127.0.0.1:9009/ping"]
            )
            == "Ok.\n"
        )
    finally:
        instance.replace_config(INTERSERVER_LISTEN_CONFIG, "<clickhouse/>")
        instance.query("SYSTEM RELOAD CONFIG")


# This is a regression test for the case when the clickhouse-server was waiting
# for the connection that had been issued "SYSTEM RELOAD CONFIG" indefinitely.
#
# Configuration reload directly from the query,
# "directly from the query" means that reload was done from the query context
# over periodic config reload (that is done each 2 seconds).
def test_reload_via_client(cluster, zk):
    exception = None

    localhost_client = Client(
        host="127.0.0.1", port=9000, command="/usr/bin/clickhouse"
    )
    # Clear LLVM_PROFILE_FILE so this manually-launched clickhouse process
    # does not race with the server over the same profraw merge-pool slots.
    localhost_client.command = [
        "docker",
        "exec",
        "-i",
        "-e",
        "LLVM_PROFILE_FILE=",
        instance.docker_id,
    ] + localhost_client.command

    listen_config = "/etc/clickhouse-server/config.d/99-listen.yaml"
    # NOTE: this test cannot use ZooKeeper since it uses watches to subscribe to changes and they are very fast
    for i in range(0, 10):
        try:
            instance.replace_config(listen_config, "listen_host: 127.0.0.1")

            query_id = f"reload_config_{i}"
            instance.query("SYSTEM RELOAD CONFIG", query_id=query_id)
            assert int(localhost_client.query("SELECT 1")) == 1
            localhost_client.query("SYSTEM FLUSH LOGS")
            MainConfigLoads = int(
                localhost_client.query(
                    f"""
            SELECT ProfileEvents['MainConfigLoads']
            FROM system.query_log
            WHERE query_id = '{query_id}' AND type = 'QueryFinish'
            """
                )
            )
            assert MainConfigLoads == 1
            logging.info("MainConfigLoads = %s (retry %s)", MainConfigLoads, i)
            exception = None
            break
        except Exception as e:
            logging.exception("Retry %s", i)
            exception = e
        finally:
            instance.replace_config(listen_config, "")

            reset_config_exception = None
            for i in range(1, 10):
                try:
                    instance.query("SYSTEM RELOAD CONFIG")
                    reset_config_exception = None
                    break
                except QueryRuntimeException as e:
                    logging.exception("The new socket is not bound yet")
                    time.sleep(0.1)
                    reset_config_exception = e

            if reset_config_exception is not None:
                raise reset_config_exception

    if exception:
        raise exception


def test_change_http_handlers(cluster, zk):
    with default_client(cluster, zk) as client:
        curl_result = instance.exec_in_container(
            ["bash", "-c", "curl -s '127.0.0.1:8123/it_works'"]
        )
        assert "There is no handle /it_works" in curl_result

        with sync_loaded_config(client.query):
            zk.set(
                "/clickhouse/http_handlers",
                b"""
                <defaults/>

                <rule>
                    <url>/it_works</url>
                    <methods>GET</methods>
                    <handler>
                        <type>predefined_query_handler</type>
                        <query>SELECT 'It works.'</query>
                    </handler>
                </rule>
            """,
            )

        curl_result = instance.exec_in_container(
            ["bash", "-c", "curl -s '127.0.0.1:8123/it_works'"]
        )
        assert curl_result == "It works.\n"
