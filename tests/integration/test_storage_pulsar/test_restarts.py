import json
import subprocess
import time
import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV

from .common import WRITER_SETTINGS, pulsar_table

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=[
        "configs/macros.xml",
        "configs/remote_hosts.xml",
        "configs/disable_insertion.xml",
    ],
    user_configs=["configs/users.xml"],
    with_pulsar=True,
    stay_alive=True,
)


@pytest.fixture(scope="module")
def pulsar_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def drop_tables():
    yield
    instance.query("DROP TABLE IF EXISTS test.view SYNC")
    instance.query("DROP TABLE IF EXISTS test.consumer SYNC")
    instance.query("DROP TABLE IF EXISTS test.pulsar_writer SYNC")
    instance.query("DROP TABLE IF EXISTS test.pulsar_reader SYNC")


def wait_query_result(expected, query, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = instance.query(query)
        if TSV(result) == TSV(expected):
            return
        time.sleep(1)
    assert TSV(instance.query(query)) == TSV(expected)


def stop_pulsar(pulsar_cluster):
    # Give the broker time to shut down gracefully: it needs a little more than
    # the grace period of the compose file, which ends with SIGKILL.
    subprocess.check_call(["docker", "stop", "-t", "30", pulsar_cluster.pulsar_docker_id])


def wait_restarted_pulsar(pulsar_cluster):
    try:
        pulsar_cluster.wait_pulsar_is_available()
    except Exception:
        # A restarted broker can get stuck loading its topics: every health check then fails with
        # `Failed to load topic within timeout` until the broker is restarted again.
        if pulsar_cluster.get_docker_handle(pulsar_cluster.pulsar_docker_id).status != "running":
            raise
        # SIGQUIT makes the JVM print its threads into the container log.
        subprocess.run(["docker", "kill", "--signal", "QUIT", pulsar_cluster.pulsar_docker_id], check=False)
        subprocess.check_call(["docker", "restart", "-t", "30", pulsar_cluster.pulsar_docker_id])
        pulsar_cluster.wait_pulsar_is_available()


def start_pulsar(pulsar_cluster):
    subprocess.check_call(["docker", "start", pulsar_cluster.pulsar_docker_id])
    wait_restarted_pulsar(pulsar_cluster)


def broker_is_healthy(pulsar_cluster):
    result = subprocess.run(
        [
            "docker",
            "exec",
            pulsar_cluster.pulsar_docker_id,
            "bin/pulsar-admin",
            "brokers",
            "healthcheck",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    return result.returncode == 0


@pytest.fixture(autouse=True)
def ensure_broker_is_available(pulsar_cluster):
    # A broker that did not come back in one test (`stop_pulsar`, `start_pulsar`)
    # must fail that test alone instead of cascading into every test that runs
    # after it: recheck the broker before each test and revive it if it is not
    # healthy.
    if not broker_is_healthy(pulsar_cluster):
        subprocess.check_call(["docker", "restart", "-t", "30", pulsar_cluster.pulsar_docker_id])
        wait_restarted_pulsar(pulsar_cluster)


def test_attach_while_broker_down_recovers(pulsar_cluster):
    # A table attached while Pulsar is unreachable has no consumers; the background
    # initialization task must keep retrying and pick up consumption automatically
    # once the broker is available again, without a manual DETACH/ATTACH.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_reader", "outage_attach_topic", "outage_attach_group"))
    instance.query(
        pulsar_table("test.pulsar_writer", "outage_attach_topic", "outage_attach_writer_group", extra_settings=WRITER_SETTINGS)
    )
    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
        ENGINE = MergeTree ORDER BY key
        """
    )
    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
        SELECT key, value FROM test.pulsar_reader
        """
    )

    instance.query("DETACH TABLE test.pulsar_reader")
    stop_pulsar(pulsar_cluster)
    try:
        # ATTACH must succeed even though subscribing fails.
        instance.query("ATTACH TABLE test.pulsar_reader")
    finally:
        start_pulsar(pulsar_cluster)

    num_rows = 10
    instance.query(
        f"INSERT INTO test.pulsar_writer SELECT number, number FROM numbers({num_rows})"
    )

    expected = "\n".join(f"{i}\t{i}" for i in range(num_rows))
    wait_query_result(expected, "SELECT key, value FROM test.view ORDER BY key")


def test_direct_select_rejected_while_consumers_not_ready(pulsar_cluster):
    # A table attached while Pulsar is unreachable has no consumers until the
    # background initialization task recreates them. A direct SELECT in that
    # window must fail with CANNOT_CONNECT_PULSAR instead of returning an empty
    # result set, which would make a broker outage indistinguishable from an
    # empty topic.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_reader", "select_outage_topic", "select_outage_group"))

    instance.query("DETACH TABLE test.pulsar_reader")
    stop_pulsar(pulsar_cluster)
    try:
        instance.query("ATTACH TABLE test.pulsar_reader")
        error = instance.query_and_get_error("SELECT * FROM test.pulsar_reader")
        assert "CANNOT_CONNECT_PULSAR" in error
    finally:
        start_pulsar(pulsar_cluster)

    # Once the broker is back and the consumers are recreated, direct SELECT
    # works again.
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        result = instance.query_and_get_answer_with_error("SELECT * FROM test.pulsar_reader")
        if "CANNOT_CONNECT_PULSAR" not in result[1]:
            break
        time.sleep(1)
    instance.query("SELECT * FROM test.pulsar_reader")


def test_streaming_resumes_after_broker_restart(pulsar_cluster):
    # A broker outage in the middle of streaming must not leave the table
    # permanently stalled: consumption must resume once the broker is back.
    #
    # The table, the topic and the subscriptions have names of their own in every run:
    # the test waits for a line of this table in the server log, where a line left by
    # an earlier test with a table of the same name would end the wait at once.
    suffix = uuid.uuid4().hex[:8]
    table = f"pulsar_outage_stream_{suffix}"
    topic = f"outage_stream_topic_{suffix}"
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table(f"test.{table}", topic, f"outage_stream_group_{suffix}"))
    try:
        instance.query(
            pulsar_table("test.pulsar_writer", topic, f"outage_stream_writer_group_{suffix}", extra_settings=WRITER_SETTINGS)
        )
        instance.query(
            """
            CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree ORDER BY key
            """
        )
        instance.query(
            f"""
            CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT key, value FROM test.{table}
            """
        )

        num_rows = 10
        instance.query(
            f"INSERT INTO test.pulsar_writer SELECT number, number FROM numbers({num_rows})"
        )
        expected = "\n".join(f"{i}\t{i}" for i in range(num_rows))
        wait_query_result(expected, "SELECT key, value FROM test.view ORDER BY key")

        stop_pulsar(pulsar_cluster)
        try:
            # Keep the broker down until the table has seen the outage: otherwise the
            # broker could be back before the table has noticed anything, and its
            # recovery would not be tested. A poll of the streaming task fails once
            # the client cannot reach the broker (right away if the connection is
            # refused, otherwise after the timeouts of the client), and the table
            # drops the consumer. From then on streaming can resume only if the
            # table creates the consumer again.
            instance.wait_for_log_line(
                rf"Storage Pulsar\({table}\).*Dropped an unusable Pulsar consumer",
                timeout=180,
            )
        finally:
            start_pulsar(pulsar_cluster)

        instance.query(
            f"INSERT INTO test.pulsar_writer SELECT number + {num_rows}, number + {num_rows} FROM numbers({num_rows})"
        )
        # Reconnection of both the producer and the consumers can take a while on
        # slow (sanitizer) builds, so use a generous deadline. Messages interrupted
        # by the outage may be redelivered, so tolerate duplicate rows.
        expected = "\n".join(f"{i}\t{i}" for i in range(2 * num_rows))
        wait_query_result(
            expected, "SELECT DISTINCT key, value FROM test.view ORDER BY key", timeout=240
        )
    finally:
        instance.query(f"DROP TABLE IF EXISTS test.{table} SYNC")


def test_remote_host_filter_applies_to_lookup_results(pulsar_cluster):
    # The service URL is validated when the table is created, but the client
    # also follows lookup responses and dials the returned broker addresses
    # directly, so those physical addresses must pass `remote_url_allow_hosts`
    # too - otherwise a redirecting broker could steer the server to a host
    # outside the allowlist. Tighten the allowlist after the table is created
    # and sever the connections: every reconnect goes through a fresh lookup,
    # and its result (this very broker) is now disallowed.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(
        pulsar_table(
            "test.pulsar_reader",
            "lookup_filter_topic",
            "lookup_filter_group",
            extra_settings=", pulsar_commit_on_select = 1",
        )
    )

    def produce(message):
        # Produce with the broker-local CLI client: the table engine's own
        # producer would be cut off by the very filter under test. The client
        # splits `-m` on the separator (a comma by default, which JSON payloads
        # contain, and interpreted as a Java regex), so pick a non-special
        # character that does not occur in the message.
        subprocess.check_call(
            [
                "docker",
                "exec",
                pulsar_cluster.pulsar_docker_id,
                "bin/pulsar-client",
                "produce",
                "lookup_filter_topic",
                "-s",
                ";",
                "-m",
                message,
            ]
        )

    def read_rows():
        # While the connections are cut the pooled consumers can be dropped and
        # recreated in the background, in which case a direct SELECT reports
        # CANNOT_CONNECT_PULSAR instead of returning an empty set.
        result, _ = instance.query_and_get_answer_with_error(
            "SELECT key, value FROM test.pulsar_reader"
        )
        return result

    def wait_row_seen(row, timeout):
        seen = set()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline and row not in seen:
            for line in read_rows().splitlines():
                seen.add(line.strip())
            time.sleep(0.5)
        assert row in seen

    # Baseline: messages flow while the broker is allowed.
    produce('{"key":1,"value":1}')
    wait_row_seen("1\t1", 120)

    allowed_config = """<clickhouse>
    <remote_url_allow_hosts>
        <host>pulsar1:6650</host>
    </remote_url_allow_hosts>
</clickhouse>"""
    blocked_config = allowed_config.replace("pulsar1:6650", "some-other-host:6650")
    config_path = "/etc/clickhouse-server/config.d/remote_hosts.xml"
    try:
        instance.replace_config(config_path, blocked_config)
        instance.query("SYSTEM RELOAD CONFIG")
        # The allowlist is checked per connection attempt, so the connections
        # established while the broker was allowed keep working: sever them.
        stop_pulsar(pulsar_cluster)
        start_pulsar(pulsar_cluster)
        # The client runs no threads and connects only inside a call, so read
        # from the table to make it reconnect.
        read_rows()
        instance.wait_for_log_line(
            "Rejected a connection to the Pulsar broker", timeout=120
        )
        produce('{"key":2,"value":2}')
        # The message must not reach the table while the broker is disallowed.
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            assert "2\t2" not in read_rows()
            time.sleep(1)
    finally:
        instance.replace_config(config_path, allowed_config)
        instance.query("SYSTEM RELOAD CONFIG")

    # Once the allowlist permits the broker again, consumption resumes. Recreate
    # the table's consumers instead of waiting for the background task to create
    # them again: the unacknowledged message is redelivered as soon as a fresh
    # consumer joins the subscription.
    instance.query("DETACH TABLE test.pulsar_reader")
    instance.query("ATTACH TABLE test.pulsar_reader")
    wait_row_seen("2\t2", 240)


def test_disable_insertion_keeps_table_idle(pulsar_cluster):
    # With `disable_insertion_and_mutation` (or `message_queue_disable_insertion`) a
    # `Pulsar` table must stay idle. Subscribing is not a passive check: it creates the
    # subscription on the broker and fixes where it starts. So while the setting is on,
    # the subscription of the table must not exist on the broker, and once the setting
    # is off, the table reads what was published in the meantime.
    suffix = uuid.uuid4().hex[:8]
    table = f"pulsar_idle_{suffix}"
    topic = f"disabled_insertion_topic_{suffix}"
    group = f"disabled_insertion_group_{suffix}"
    config = "/etc/clickhouse-server/config.d/disable_insertion.xml"
    enabled = "<disable_insertion_and_mutation>0</disable_insertion_and_mutation>"
    disabled = "<disable_insertion_and_mutation>1</disable_insertion_and_mutation>"

    def in_broker(*command):
        return subprocess.run(
            ["docker", "exec", pulsar_cluster.pulsar_docker_id, *command],
            capture_output=True,
            text=True,
            check=False,
        )

    def is_disabled():
        return (
            instance.query("SELECT getServerSetting('disable_insertion_and_mutation')").strip()
            == "true"
        )

    instance.query("CREATE DATABASE IF NOT EXISTS test")
    try:
        # It is a startup-only server setting.
        instance.replace_in_config(config, enabled, disabled)
        instance.restart_clickhouse()
        assert is_disabled()

        instance.query(pulsar_table(f"test.{table}", topic, group))

        # A direct SELECT has no consumers to read with, and says why.
        error = instance.query_and_get_error(f"SELECT * FROM test.{table}")
        assert "QUERY_NOT_ALLOWED" in error
        assert "message_queue_disable_insertion" in error

        instance.query(
            """
            CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree ORDER BY key
            """
        )
        instance.query(
            f"""
            CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT key, value FROM test.{table}
            """
        )

        # Publish from outside the server. This also creates the topic.
        for key in range(3):
            message = json.dumps({"key": key, "value": key})
            assert (
                in_broker(
                    "bin/pulsar-client", "produce", topic, "-s", ";", "-m", message
                ).returncode
                == 0
            )

        # The table has not subscribed: the broker knows the topic, but not the
        # subscription of the table, so no message is handed to it or held for it.
        subscriptions = in_broker("bin/pulsar-admin", "topics", "subscriptions", topic)
        assert subscriptions.returncode == 0, subscriptions.stderr
        assert group not in subscriptions.stdout
        assert instance.query("SELECT count() FROM test.view") == "0\n"

        instance.replace_in_config(config, disabled, enabled)
        instance.restart_clickhouse()
        assert not is_disabled()

        # Now the table subscribes, from the earliest position by default, and reads
        # what was published while it was idle. Delivery is at-least-once.
        wait_query_result(
            "0\t0\n1\t1\n2\t2",
            "SELECT DISTINCT key, value FROM test.view ORDER BY key",
        )
        assert group in in_broker("bin/pulsar-admin", "topics", "subscriptions", topic).stdout
    finally:
        instance.replace_in_config(config, disabled, enabled)
        if is_disabled():
            instance.restart_clickhouse()
        instance.query(f"DROP TABLE IF EXISTS test.{table} SYNC")
