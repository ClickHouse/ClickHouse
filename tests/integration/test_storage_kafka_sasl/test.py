import logging
import time

from kafka import KafkaProducer
import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

from helpers.config_cluster import kafka_sasl_user, kafka_sasl_pass

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=["configs/sasl_settings.xml"],
    with_kafka_sasl=True,
    stay_alive=True,
)


def get_kafka_producer(port, timeout=120):
    # The harness does not wait for the SASL broker to come up (unlike the plain one,
    # see `wait_kafka_is_available`), so this loop is the only readiness wait. Until the
    # broker listens, an attempt fails within a fraction of a second (the published port
    # accepts the connection and resets it), so the wait has to be bounded by time, not
    # by the number of attempts: the broker needs 20 seconds and more on a loaded machine.
    deadline = time.monotonic() + timeout
    attempts = 0
    while True:
        attempts += 1
        try:
            producer = KafkaProducer(
                bootstrap_servers = "localhost:{}".format(port),
                security_protocol = "SASL_PLAINTEXT",
                sasl_mechanism    = "PLAIN",
                sasl_plain_username = kafka_sasl_user,
                sasl_plain_password = kafka_sasl_pass,
                value_serializer = lambda v: v.encode('utf-8'),
            )
            logging.debug("Kafka Connection established: localhost:{}".format(port))
            return producer
        except Exception as e:
            if time.monotonic() >= deadline:
                raise Exception(
                    "Connection not established in {} seconds and {} attempts, the last error: {}".format(
                        timeout, attempts, e
                    )
                )
            time.sleep(1)

@pytest.fixture(scope="module")
def kafka_cluster():
    try:
        cluster.start()
        kafka_id = instance.cluster.kafka_sasl_docker_id
        print(("kafka_id is {}".format(kafka_id)))
        yield cluster
    finally:
        cluster.shutdown()

@pytest.fixture(autouse=True)
def kafka_setup_teardown():
    instance.query("DROP DATABASE IF EXISTS test; CREATE DATABASE test;")
    yield

def test_kafka_sasl(kafka_cluster):
    instance.query(
        f"""
        DROP DATABASE IF EXISTS test SYNC;
        CREATE DATABASE test;

        CREATE TABLE test.kafka_sasl (key int, value String)
            ENGINE = Kafka1
            SETTINGS kafka_broker_list = 'kafka_sasl:19092',
                     kafka_security_protocol = 'sasl_plaintext',
                     kafka_sasl_mechanism = 'PLAIN',
                     kafka_sasl_username = '{kafka_sasl_user}',
                     kafka_sasl_password = '{kafka_sasl_pass}',
                     kafka_flush_interval_ms = 1000,
                     kafka_topic_list = 'topic1',
                     kafka_group_name = 'group1',
                     kafka_format = 'JSONEachRow';

        CREATE TABLE test.messages (key int, value String) ENGINE = MergeTree ORDER BY key;

        CREATE MATERIALIZED VIEW test.kafka_consumer TO test.messages (key int, value String)
        AS SELECT key, value FROM test.kafka_sasl;
        """
    )

    producer = get_kafka_producer(kafka_cluster.kafka_sasl_port)
    producer.send(topic="topic1", value='{"key":1, "value":"test123"}')
    producer.flush()
    producer.close()

    assert_eq_with_retry(
        instance,
        "SELECT value FROM test.messages",
        "test123",
        retry_count=120,
        sleep_time=0.5,
    )


def test_kafka_sasl_settings_precedence(kafka_cluster):
    # Test that SASL related settings in create query override those in config
    config_with_wrong_passwords = """
    <clickhouse>
    <kafka>
        <security_protocol>plaintext</security_protocol>
        <sasl_mechanism>SCRAM-SHA-256</sasl_mechanism>
        <sasl_username>wrong_user</sasl_username>
        <sasl_password>wrong_password</sasl_password>
        <consumer>
            <security_protocol>ssl</security_protocol>
            <sasl_mechanism>SCRAM-SHA-512</sasl_mechanism>
            <sasl_username>wrong_user_2</sasl_username>
            <sasl_password>wrong_password_2</sasl_password>
        </consumer>
    </kafka>
</clickhouse>
"""
    config_file_path = "/etc/clickhouse-server/config.d/sasl_settings.xml"

    try:
        with instance.with_replace_config(config_file_path, config_with_wrong_passwords):
            instance.restart_clickhouse()
            test_kafka_sasl(kafka_cluster)
    finally:
        instance.restart_clickhouse()


def test_kafka_sasl_server_credentials_need_server_brokers(kafka_cluster):
    # The SASL credentials of the `<kafka>` section are used only with the brokers that this section sets.
    config = """
<clickhouse>
    <kafka>
        <security_protocol>sasl_plaintext</security_protocol>
        <sasl_mechanism>PLAIN</sasl_mechanism>
        <sasl_username>{user}</sasl_username>
        <sasl_password>{password}</sasl_password>
        {brokers}
    </kafka>
</clickhouse>
"""
    config_file_path = "/etc/clickhouse-server/config.d/sasl_settings.xml"
    create_table = """
        DROP DATABASE IF EXISTS test SYNC;
        CREATE DATABASE test;

        CREATE TABLE test.kafka_sasl (key int, value String)
            ENGINE = Kafka1
            SETTINGS kafka_broker_list = '{broker_list}',
                     kafka_flush_interval_ms = 1000,
                     kafka_topic_list = 'topic_server_credentials',
                     kafka_group_name = 'group_server_credentials',
                     kafka_format = 'JSONEachRow';
        """

    try:
        with instance.with_replace_config(
            config_file_path, config.format(user=kafka_sasl_user, password=kafka_sasl_pass, brokers="")
        ):
            instance.restart_clickhouse()
            instance.query(create_table.format(broker_list="kafka_sasl:19092"))
            error = instance.query_and_get_error("INSERT INTO test.kafka_sasl VALUES (1, 'refused')")
            assert "are used only for the brokers that the server configuration sets" in error

        with instance.with_replace_config(
            config_file_path,
            config.format(
                user=kafka_sasl_user,
                password=kafka_sasl_pass,
                brokers="<bootstrap_servers>kafka_sasl:19092</bootstrap_servers>",
            ),
        ):
            instance.restart_clickhouse()
            # The table names a closed port: the client reaches the broker only through `<bootstrap_servers>`.
            instance.query(create_table.format(broker_list="kafka_sasl:1"))
            instance.query("INSERT INTO test.kafka_sasl VALUES (1, 'produced')")
            instance.query(
                """
                CREATE TABLE test.messages (key int, value String) ENGINE = MergeTree ORDER BY key;

                CREATE MATERIALIZED VIEW test.kafka_consumer TO test.messages (key int, value String)
                AS SELECT key, value FROM test.kafka_sasl;
                """
            )
            assert_eq_with_retry(
                instance,
                "SELECT value FROM test.messages",
                "produced",
                retry_count=120,
                sleep_time=0.5,
            )
    finally:
        instance.restart_clickhouse()


# ClickHouse may crash when the table is created with an option to put
# broken messages to a dead letter queue, while the table
# system.dead_letter_queue is not configured.
def test_dead_letter_segfault(kafka_cluster):
    res = instance.query_and_get_error(
        f"""
        DROP DATABASE IF EXISTS segfault SYNC;
        CREATE DATABASE segfault;

        CREATE TABLE segfault.kafka_sasl (key int, value String)
            ENGINE = Kafka1
            SETTINGS kafka_broker_list = 'kafka_sasl:19092',
                     kafka_security_protocol = 'sasl_plaintext',
                     kafka_sasl_mechanism = 'PLAIN',
                     kafka_sasl_username = '{kafka_sasl_user}',
                     kafka_sasl_password = '{kafka_sasl_pass}',
                     kafka_topic_list = 'topic1',
                     kafka_group_name = 'group1',
                     kafka_format = 'JSONEachRow',
                     kafka_handle_error_mode = 'dead_letter_queue';
        """
    )

    assert "The table system.dead_letter_queue is not configured on the server" in res
