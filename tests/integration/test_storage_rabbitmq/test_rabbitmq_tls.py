import json
import os
import shutil
import subprocess
import time
import uuid

import pika
import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

# The broker of this module verifies client certificates against a CA generated here. The directory is a sibling of the
# instances directory, which `cluster.start()` recreates.
TLS_DIR = cluster.instances_dir + "-tls"

instance = cluster.add_instance(
    "instance",
    main_configs=[
        "configs/rabbitmq.xml",
        "configs/named_collection_tls.xml",
        "configs/openssl_client_accept.xml",
    ],
    user_configs=["configs/users.xml"],
    with_rabbitmq=True,
    env_variables={"RABBITMQ_CONF_DIR": TLS_DIR},
)

CLICKHOUSE_FILES = {
    "ca-cert.pem": "/etc/clickhouse-server/rabbitmq_ca.pem",
    "client-cert.pem": "/etc/clickhouse-server/rabbitmq_client_cert.pem",
    "client-key.pem": "/etc/clickhouse-server/rabbitmq_client_key.pem",
    "other-ca-cert.pem": "/etc/clickhouse-server/rabbitmq_other_ca.pem",
}

# The configuration of the runner image (ci/docker/integration/runner/misc/rabbitmq/rabbitmq.conf), except that the
# broker requires a client certificate signed by the CA.
RABBITMQ_CONF = """loopback_users.guest = false
listeners.tcp.default = 5672
default_pass = clickhouse
default_user = root
management.tcp.port = 15672

log.file = /rabbitmq_logs/rabbit.log
log.file.level = debug

listeners.ssl.default = 5671
ssl_options.verify = verify_peer
ssl_options.fail_if_no_peer_cert = true
ssl_options.cacertfile = /etc/rabbitmq/ca-cert.pem
ssl_options.certfile = /etc/rabbitmq/server-cert.pem
ssl_options.keyfile = /etc/rabbitmq/server-key.pem

vm_memory_high_watermark.absolute = 16GB
"""


def openssl(*args):
    subprocess.run(["openssl", *args], check=True, capture_output=True)


def generate_tls_files():
    shutil.rmtree(TLS_DIR, ignore_errors=True)
    os.makedirs(TLS_DIR)

    def path(name):
        return os.path.join(TLS_DIR, name)

    def write(name, content):
        with open(path(name), "w") as f:
            f.write(content)

    def make_ca(name, subject):
        openssl(
            "req", "-newkey", "rsa:2048", "-x509", "-days", "3650", "-nodes", "-batch",
            "-keyout", path(f"{name}-key.pem"), "-out", path(f"{name}-cert.pem"), "-subj", subject,
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        )

    def make_signed(name, subject, extensions, ca="ca"):
        write(f"{name}-ext.cnf", extensions)
        openssl(
            "req", "-newkey", "rsa:2048", "-nodes", "-batch",
            "-keyout", path(f"{name}-key.pem"), "-out", path(f"{name}-req.pem"), "-subj", subject,
        )
        openssl(
            "x509", "-req", "-days", "3650", "-in", path(f"{name}-req.pem"),
            "-CA", path(f"{ca}-cert.pem"), "-CAkey", path(f"{ca}-key.pem"), "-CAcreateserial",
            "-extfile", path(f"{name}-ext.cnf"), "-out", path(f"{name}-cert.pem"),
        )

    make_ca("ca", "/O=ClickHouse/CN=rabbitmq-test-ca")
    make_ca("other-ca", "/O=ClickHouse/CN=rabbitmq-other-test-ca")
    make_signed(
        "server",
        "/O=ClickHouse/CN=rabbitmq1",
        "subjectAltName=DNS:rabbitmq1\n"
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\n",
    )
    make_signed(
        "client",
        "/O=ClickHouse/CN=clickhouse-rabbitmq-client",
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=clientAuth\n",
    )
    # A client certificate signed by an intermediate CA, which the broker knows only from the chain the client sends.
    make_signed(
        "intermediate",
        "/O=ClickHouse/CN=rabbitmq-test-intermediate-ca",
        "basicConstraints=critical,CA:TRUE\n"
        "keyUsage=critical,keyCertSign,cRLSign\n",
    )
    make_signed(
        "chain-client",
        "/O=ClickHouse/CN=clickhouse-rabbitmq-chain-client",
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=clientAuth\n",
        ca="intermediate",
    )
    write("rabbitmq.conf", RABBITMQ_CONF)

    # The broker reads the files as its own user.
    os.chmod(TLS_DIR, 0o755)
    for name in os.listdir(TLS_DIR):
        os.chmod(path(name), 0o644)


def wait_for_count(query, expected, timeout=60):
    deadline = time.monotonic() + timeout
    result = None
    while time.monotonic() < deadline:
        result = int(instance.query(query))
        if result == expected:
            return
        time.sleep(0.5)
    pytest.fail(f"Expected {expected} rows for `{query}`, got {result}")


def create_table_query(collection, suffix, extra=""):
    return f"""
        CREATE TABLE test.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ({collection}, rabbitmq_exchange_name = '{suffix}', rabbitmq_queue_base = '{suffix}'{extra})
        """


def create_table_with_contents_query(suffix, ca_names, client="client", client_chain=()):
    def contents(*names):
        result = ""
        for name in names:
            with open(os.path.join(TLS_DIR, name)) as f:
                result += f.read()
        return result

    return f"""
        CREATE TABLE test.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ SETTINGS
                rabbitmq_host_port = 'rabbitmq1:5671', rabbitmq_secure = 1,
                rabbitmq_username = 'root', rabbitmq_password = 'clickhouse', rabbitmq_format = 'JSONEachRow',
                rabbitmq_exchange_name = '{suffix}', rabbitmq_queue_base = '{suffix}',
                rabbitmq_ca_pem = '{contents(*ca_names)}',
                rabbitmq_client_cert_pem = '{contents(f"{client}-cert.pem", *client_chain)}',
                rabbitmq_client_key_pem = '{contents(f"{client}-key.pem")}'
        """


@pytest.fixture(scope="module")
def rabbitmq_cluster():
    try:
        generate_tls_files()
        cluster.start()

        for name, container_path in CLICKHOUSE_FILES.items():
            instance.copy_file_to_container(os.path.join(TLS_DIR, name), container_path)
        # A name of the broker that its certificate does not carry.
        instance.exec_in_container(
            ["bash", "-c", f"echo '{cluster.rabbitmq_ip} rabbitmq-other-name' >> /etc/hosts"],
            user="root",
        )
        # The global handler of invalid certificates is registered on the first use of the default client context, which
        # an HTTPS request makes. With it active, only the verification of the engine itself can refuse the wrong CA.
        instance.query_and_get_error("SELECT * FROM url('https://127.0.0.1:1/', RawBLOB) SETTINGS http_max_tries = 1")

        yield cluster

    finally:
        cluster.shutdown()
        shutil.rmtree(TLS_DIR, ignore_errors=True)


@pytest.fixture(autouse=True)
def rabbitmq_setup_teardown():
    instance.query("DROP DATABASE IF EXISTS test SYNC")
    instance.query("CREATE DATABASE test")

    yield  # run test

    instance.query("DROP DATABASE test SYNC")


def unique_name(prefix):
    # Queues outlive the table, so a repeated run must not read the backlog of the previous one.
    return f"{prefix}_{uuid.uuid4().hex}"


def test_rabbitmq_tls_certificates(rabbitmq_cluster):
    # The CA verifies the broker, and the broker accepts the client certificate: both directions work over TLS.
    name = unique_name("tls")
    instance.query(create_table_query("rabbitmq_tls", name, ", rabbitmq_flush_interval_ms = 500"))
    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS SELECT * FROM test.rabbitmq;
        """
    )

    # The plain listener of the broker is unchanged.
    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials)
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    for i in range(20):
        channel.basic_publish(exchange=name, routing_key="", body=json.dumps({"key": i, "value": i}))
    connection.close()

    wait_for_count("SELECT count() FROM test.view", 20)

    # The table publishes to its own exchange, which routes to its own queue.
    instance.query("INSERT INTO test.rabbitmq SELECT number + 20, number FROM numbers(10)")
    wait_for_count("SELECT count() FROM test.view", 30)


def test_rabbitmq_tls_address(rabbitmq_cluster):
    # `CREATE` connects and declares the exchanges, so the `amqps://` form gets the certificates too.
    instance.query(create_table_query("rabbitmq_tls_address", unique_name("tls_address")))


def test_rabbitmq_tls_untrusted_server_certificate(rabbitmq_cluster):
    # The broker accepts the client certificate, so only the verification of the broker against the CA can fail.
    error = instance.query_and_get_error(create_table_query("rabbitmq_tls_other_ca", unique_name("tls_other_ca")))
    assert "CANNOT_CONNECT_RABBITMQ" in error
    assert "The certificate of the broker cannot be verified" in error


def test_rabbitmq_tls_server_host_name_mismatch(rabbitmq_cluster):
    # The same broker, CA and certificate as above, reached by a name that the certificate does not carry.
    error = instance.query_and_get_error(create_table_query("rabbitmq_tls_other_host", unique_name("tls_other_host")))
    assert "CANNOT_CONNECT_RABBITMQ" in error
    assert "Unacceptable certificate from rabbitmq-other-name" in error


def test_rabbitmq_tls_certificate_contents(rabbitmq_cluster):
    # The same certificates given as contents in the query, without a named collection.
    instance.query(create_table_with_contents_query(unique_name("tls_contents"), ["ca-cert.pem"]))


def test_rabbitmq_tls_certificate_contents_bundle_and_chain(rabbitmq_cluster):
    # The CA of the broker is not the first one of the bundle, and the client sends the intermediate CA after its leaf.
    instance.query(
        create_table_with_contents_query(
            unique_name("tls_contents_chain"),
            ["other-ca-cert.pem", "ca-cert.pem"],
            client="chain-client",
            client_chain=["intermediate-cert.pem"],
        )
    )


def test_rabbitmq_tls_certificate_contents_untrusted_server_certificate(rabbitmq_cluster):
    error = instance.query_and_get_error(
        create_table_with_contents_query(unique_name("tls_contents_other_ca"), ["other-ca-cert.pem"])
    )
    assert "CANNOT_CONNECT_RABBITMQ" in error
    assert "The certificate of the broker cannot be verified" in error


def test_rabbitmq_tls_loopback_host_name_mismatch(rabbitmq_cluster):
    # The certificate that the CA issued for `rabbitmq1`, served on a loopback address of the server.
    instance.copy_file_to_container(os.path.join(TLS_DIR, "server-cert.pem"), "/tmp/loopback-cert.pem")
    instance.copy_file_to_container(os.path.join(TLS_DIR, "server-key.pem"), "/tmp/loopback-key.pem")
    instance.exec_in_container(
        [
            "bash",
            "-c",
            "setsid timeout 120 openssl s_server -quiet -accept 127.0.0.1:5999 "
            "-cert /tmp/loopback-cert.pem -key /tmp/loopback-key.pem < /dev/zero > /dev/null 2>&1 & "
            "for i in $(seq 100); do (echo > /dev/tcp/127.0.0.1/5999) 2>/dev/null && exit 0; sleep 0.1; done; exit 1",
        ],
        user="root",
    )
    with open(os.path.join(TLS_DIR, "ca-cert.pem")) as f:
        ca = f.read()
    error = instance.query_and_get_error(
        f"""
        CREATE TABLE test.rabbitmq (key UInt64) ENGINE = RabbitMQ SETTINGS
            rabbitmq_host_port = '127.0.0.1:5999', rabbitmq_secure = 1,
            rabbitmq_username = 'root', rabbitmq_password = 'clickhouse', rabbitmq_format = 'JSONEachRow',
            rabbitmq_exchange_name = 'loopback', rabbitmq_ca_pem = '{ca}'
        """
    )
    assert "Unacceptable certificate from 127.0.0.1" in error
