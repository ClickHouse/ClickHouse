# pylint: disable=unused-argument
# pylint: disable=redefined-outer-name
# pylint: disable=line-too-long

"""
Pushes from streaming engines into a `Distributed` table must reach the shard under the definer.

`Kafka`, `RabbitMQ` and the other streaming engines never write anywhere themselves: a consumed
batch is pushed only into the dependent materialized views, from a copy of the global context that
has no user. A view with `SQL SECURITY DEFINER` switches that push to the definer. When the view's
target is a `Distributed` table over a cluster with an interserver `<secret>`, the definer's name
must travel with the query: before the fix `Context::setUser` left the `ClientInfo` user names
empty, the shard received an empty `initial_user`, treated the query as interserver mode and
executed it with full access. A tenant that could create tables only in its own database could
chain `Kafka -> MATERIALIZED VIEW -> Distributed('secure', default, secret_data)` and write into
a table on the shard it had no `INSERT` grant on.

The `secure` cluster consists of `node2` only, so a table on `node1` can reach `default.secret_data`
solely over the interserver connection. Every pipeline is built twice with the same statements: by
`tenant`, who has no grants on `node2` and whose rows must be rejected there, and by `writer`, who
has `INSERT` on the target and whose rows must arrive. In both cases the shard must see the
definer's name in `system.query_log`.

The push is also checked with `distributed_foreground_insert = 0`, where the rows go through the
background directory queue of the `Distributed` table: the persisted insert must keep the definer's
name, although the streaming context has `query_kind = NO_QUERY`.
"""

import json
import time

import pika
import pytest

import helpers.kafka.common as k
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/remote_servers.xml", "configs/rabbitmq.xml"],
    user_configs=["configs/users.xml"],
    with_kafka=True,
    with_rabbitmq=True,
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/remote_servers.xml", "configs/streaming_sql_security.xml"],
    user_configs=["configs/users.xml"],
)

WRITER = "writer"
TENANT = "tenant"
CREDENTIALS = {
    WRITER: {"user": WRITER, "password": "wpass"},
    TENANT: {"user": TENANT, "password": "tpass"},
}
ROWS_PER_PIPELINE = 2

# How long a streaming engine gets to consume the messages and push them to the shard. Consumer
# group setup in Kafka alone can take several seconds.
DELIVERY_WAIT_SECONDS = 60

users = pytest.mark.parametrize("user", [WRITER, TENANT])


def database(user):
    return f"{user}_db"


def query_as(user, sql):
    return node1.query(sql, **CREDENTIALS[user])


def remote_rows():
    return int(node2.query("SELECT count() FROM default.secret_data"))


def shard_inserts(user, condition):
    """Number of `INSERT` queries into the protected table that the shard executed under `user`."""
    node2.query("SYSTEM FLUSH LOGS")
    return int(
        node2.query(
            f"""
            SELECT count() FROM system.query_log
            WHERE user = '{user}' AND query LIKE 'INSERT INTO default.secret_data%' AND {condition}
            """
        )
    )


def shard_finished_inserts(user):
    return shard_inserts(user, "type = 'QueryFinish'")


def shard_denied_inserts(user):
    # The access check happens before the pipeline starts, so the shard logs the denial as
    # `ExceptionBeforeStart`.
    return shard_inserts(
        user,
        "type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing') AND exception_code = 497",
    )


def wait_until(condition, timeout=DELIVERY_WAIT_SECONDS):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(1)
    return False


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()

        # The protected table lives on the shard only. Both users exist on both nodes, but on
        # the shard only `writer` may insert into it.
        node2.query(
            """
            CREATE TABLE default.secret_data (key Int) ENGINE = MergeTree ORDER BY key;
            CREATE USER writer IDENTIFIED WITH plaintext_password BY 'wpass';
            CREATE USER tenant IDENTIFIED WITH plaintext_password BY 'tpass';
            GRANT INSERT ON default.secret_data TO writer;
            """
        )
        for user in (WRITER, TENANT):
            db = database(user)
            # Send to the shard synchronously by default, so that a push either delivers the rows
            # or fails right away, without a background directory queue in between.
            node1.query(
                f"""
                CREATE USER {user} IDENTIFIED WITH plaintext_password BY '{CREDENTIALS[user]["password"]}'
                    SETTINGS distributed_foreground_insert = 1;
                CREATE DATABASE {db};
                GRANT ALL ON {db}.* TO {user};
                GRANT TABLE ENGINE ON Distributed, TABLE ENGINE ON Kafka, TABLE ENGINE ON RabbitMQ TO {user};
                """
            )
            query_as(
                user,
                f"CREATE TABLE {db}.dist (key Int) ENGINE = Distributed(secure, default, secret_data)",
            )

        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def clean_remote_table():
    node2.query("TRUNCATE TABLE default.secret_data")
    yield


def drop_pipeline(user, source):
    """Stop the streaming table, so that a rejected push is not retried into the next test."""
    db = database(user)
    query_as(user, f"DROP TABLE {db}.{source}_to_dist")
    query_as(user, f"DROP TABLE {db}.{source} SYNC")


def create_definer_view(user, source, target="dist"):
    """A view owned by `user` that pushes the source rows into the user's `Distributed` table."""
    db = database(user)
    query_as(
        user,
        f"""
        CREATE MATERIALIZED VIEW {db}.{source}_to_dist TO {db}.{target}
        DEFINER = CURRENT_USER SQL SECURITY DEFINER
        AS SELECT key FROM {db}.{source}
        """,
    )


def check_delivery(user, finished_before, denied_before):
    """The shard must have executed the push under the user's name, with the outcome the user's
    grants dictate: the rows arrive for `writer` and are rejected for `tenant`."""
    if user == WRITER:
        assert wait_until(lambda: remote_rows() == ROWS_PER_PIPELINE)
        assert shard_finished_inserts(WRITER) > finished_before
    else:
        assert wait_until(
            lambda: shard_denied_inserts(TENANT) > denied_before or remote_rows() > 0
        )
        assert remote_rows() == 0
        assert shard_denied_inserts(TENANT) > denied_before


def check_direct_insert(user):
    """The control case: a direct `INSERT` carries the user's name to the shard, where it is checked.

    It passes without the fix as well, so it is not a separate test: bugfix validation requires every
    new test to fail on the unfixed binary. It runs before a streaming pipeline instead."""
    db = database(user)
    if user == WRITER:
        query_as(WRITER, f"INSERT INTO {db}.dist VALUES (1)")
        assert remote_rows() == 1
    else:
        error = node1.query_and_get_error(
            f"INSERT INTO {db}.dist VALUES (1)", **CREDENTIALS[TENANT]
        )
        assert "ACCESS_DENIED" in error
        assert remote_rows() == 0
    node2.query("TRUNCATE TABLE default.secret_data")


@users
@pytest.mark.parametrize("foreground", [1, 0])
def test_kafka(user, foreground):
    db = database(user)
    topic = f"definer_interserver_{user}_{foreground}"
    k.kafka_create_topic(k.get_admin_client(cluster), topic)

    query_as(
        user,
        f"""
        CREATE TABLE {db}.kafka (key Int) ENGINE = Kafka
        SETTINGS kafka_broker_list = 'kafka1:19092',
                 kafka_topic_list = '{topic}',
                 kafka_group_name = '{topic}',
                 kafka_format = 'JSONEachRow',
                 kafka_flush_interval_ms = 1000
        """,
    )
    # A separate `Distributed` table per mode, so that a rejected file left in the background queue
    # is dropped together with the table and is not retried into the next test.
    target = f"dist_{foreground}"
    query_as(
        user,
        f"CREATE TABLE {db}.{target} (key Int) ENGINE = Distributed(secure, default, secret_data)",
    )
    # The definer's settings apply to the push. It is not set in the server's profile, because the
    # settings of the context the push starts from would override the definer's ones.
    node1.query(f"ALTER USER {user} SETTINGS distributed_foreground_insert = {foreground}")
    create_definer_view(user, "kafka", target)

    try:
        finished_before = shard_finished_inserts(user)
        denied_before = shard_denied_inserts(user)
        k.kafka_produce(
            cluster, topic, [json.dumps({"key": i}) for i in range(ROWS_PER_PIPELINE)]
        )
        check_delivery(user, finished_before, denied_before)
    finally:
        drop_pipeline(user, "kafka")
        query_as(user, f"DROP TABLE {db}.{target} SYNC")
        node1.query(f"ALTER USER {user} SETTINGS distributed_foreground_insert = 1")


@users
def test_rabbitmq(user):
    check_direct_insert(user)
    db = database(user)
    exchange = f"definer_interserver_{user}"

    query_as(
        user,
        f"""
        CREATE TABLE {db}.rabbitmq (key Int) ENGINE = RabbitMQ
        SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                 rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                 rabbitmq_exchange_name = '{exchange}',
                 rabbitmq_format = 'JSONEachRow',
                 rabbitmq_flush_interval_ms = 1000,
                 rabbitmq_max_block_size = 100
        """,
    )
    create_definer_view(user, "rabbitmq")

    # `CREATE TABLE` declares the exchange and the queue before it returns, so the messages
    # published below are not dropped.

    try:
        finished_before = shard_finished_inserts(user)
        denied_before = shard_denied_inserts(user)

        credentials = pika.PlainCredentials("root", "clickhouse")
        parameters = pika.ConnectionParameters(
            cluster.rabbitmq_ip, cluster.rabbitmq_port, "/", credentials
        )
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()
        for i in range(ROWS_PER_PIPELINE):
            channel.basic_publish(
                exchange=exchange, routing_key="", body=json.dumps({"key": i})
            )
        connection.close()

        check_delivery(user, finished_before, denied_before)
    finally:
        drop_pipeline(user, "rabbitmq")


def test_default_sql_security():
    """With `apply_default_sql_security_to_streaming_tables`, which only `node2` has, a table without the clause
    gets the creating user as its definer, also with `CREATE TABLE ... AS`."""
    node2.query(
        f"""
        CREATE DATABASE defaults;
        GRANT ALL ON defaults.* TO {TENANT};
        GRANT TABLE ENGINE ON Kafka, KAFKA ON *.* TO {TENANT};
        """
    )
    try:
        node2.query(
            """
            CREATE TABLE defaults.kafka (key Int) ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092', kafka_topic_list = 't', kafka_group_name = 'g', kafka_format = 'JSONEachRow';
            CREATE TABLE defaults.kafka_as AS defaults.kafka;
            """,
            **CREDENTIALS[TENANT],
        )
        for table in ("kafka", "kafka_as"):
            assert f"DEFINER = {TENANT} SQL SECURITY DEFINER" in node2.query(f"SHOW CREATE TABLE defaults.{table}")

        # A restored table without the clause stays as it was stored.
        node2.query(
            """
            SET default_streaming_table_sql_security = 'NONE';
            CREATE TABLE defaults.kafka_none (key Int) ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092', kafka_topic_list = 't', kafka_group_name = 'g', kafka_format = 'JSONEachRow';
            BACKUP TABLE defaults.kafka_none TO Memory('kafka_none');
            DROP TABLE defaults.kafka_none SYNC;
            RESTORE TABLE defaults.kafka_none FROM Memory('kafka_none');
            """
        )
        assert "SQL SECURITY" not in node2.query("SHOW CREATE TABLE defaults.kafka_none")
    finally:
        node2.query("DROP DATABASE defaults SYNC")
