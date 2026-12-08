import concurrent.futures
import json
import subprocess
import time
import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV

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


def pulsar_table(
    name, topic, group, extra_settings="", service_url="pulsar://pulsar1:6650"
):
    return f"""
        CREATE TABLE {name} (key UInt64, value UInt64)
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = '{service_url}',
                 pulsar_topic_list = '{topic}',
                 pulsar_group_name = '{group}',
                 pulsar_format = 'JSONEachRow'{extra_settings}
    """


# The send timeout of a producer is the poll timeout of its table, 500 ms by default, which a
# busy broker can exceed. A table that is only written to gets the 30 s default of the client.
WRITER_SETTINGS = ", pulsar_poll_timeout_ms = 30000"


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


def test_experimental_gate(pulsar_cluster):
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    error = instance.query_and_get_error(
        pulsar_table("test.pulsar_reader", "gate_topic", "gate_group"),
        settings={"enable_pulsar": 0},
    )
    assert "SUPPORT_IS_DISABLED" in error

    full_attach = pulsar_table("test.pulsar_reader_full_attach", "gate_topic", "gate_group").replace(
        "CREATE TABLE", "ATTACH TABLE", 1
    )
    full_attach = full_attach.replace(
        "ATTACH TABLE test.pulsar_reader_full_attach",
        "ATTACH TABLE test.pulsar_reader_full_attach UUID '00000000-0000-0000-0000-000000000001'",
        1,
    )
    error = instance.query_and_get_error(full_attach, settings={"enable_pulsar": 0})
    assert "SUPPORT_IS_DISABLED" in error


def test_source_grant_required(pulsar_cluster):
    # `Pulsar` declares the `PULSAR` source, so both `CREATE` and a full `ATTACH`
    # need `READ, WRITE ON PULSAR`, like the other external source engines.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query("DROP USER IF EXISTS pulsar_grant_user")
    instance.query("CREATE USER pulsar_grant_user")
    try:
        instance.query("GRANT CREATE TABLE, DROP TABLE ON test.* TO pulsar_grant_user")

        create = pulsar_table("test.pulsar_reader", "grant_topic", "grant_group")
        full_attach = pulsar_table("test.pulsar_reader_grant_attach", "grant_topic", "grant_group").replace(
            "CREATE TABLE test.pulsar_reader_grant_attach",
            "ATTACH TABLE test.pulsar_reader_grant_attach UUID '00000000-0000-0000-0000-000000000003'",
            1,
        )

        assert "Not enough privileges" in instance.query_and_get_error(create, user="pulsar_grant_user")
        assert "Not enough privileges" in instance.query_and_get_error(full_attach, user="pulsar_grant_user")
        assert instance.query("EXISTS TABLE test.pulsar_reader") == "0\n"
        assert instance.query("EXISTS TABLE test.pulsar_reader_grant_attach") == "0\n"

        instance.query("GRANT READ, WRITE ON PULSAR TO pulsar_grant_user")

        instance.query(create, user="pulsar_grant_user")
        instance.query(full_attach, user="pulsar_grant_user")
        assert instance.query("EXISTS TABLE test.pulsar_reader") == "1\n"
        assert instance.query("EXISTS TABLE test.pulsar_reader_grant_attach") == "1\n"
    finally:
        instance.query("DROP TABLE IF EXISTS test.pulsar_reader_grant_attach SYNC")
        instance.query("DROP USER IF EXISTS pulsar_grant_user")


def test_direct_select_requires_setting(pulsar_cluster):
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_reader", "select_gate_topic", "select_gate_group"))
    error = instance.query_and_get_error(
        "SELECT * FROM test.pulsar_reader",
        settings={"stream_like_engine_allow_direct_select": 0},
    )
    assert "QUERY_NOT_ALLOWED" in error


def test_direct_select_rejected_with_attached_mv(pulsar_cluster):
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_reader", "mv_guard_topic", "mv_guard_group"))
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

    # The guard must not depend on the background streaming task being inside a
    # cycle: a direct SELECT must be rejected at any moment while a materialized
    # view is attached, including right after its creation and between cycles.
    for _ in range(5):
        error = instance.query_and_get_error("SELECT * FROM test.pulsar_reader")
        assert "QUERY_NOT_ALLOWED" in error
        time.sleep(0.3)

    # After the view is dropped, direct SELECT is allowed again.
    instance.query("DROP TABLE test.consumer SYNC")
    instance.query("SELECT * FROM test.pulsar_reader")


def test_dead_letter_queue_mode_rejected(pulsar_cluster):
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    error = instance.query_and_get_error(
        pulsar_table(
            "test.pulsar_reader",
            "dlq_topic",
            "dlq_group",
            extra_settings=", pulsar_handle_error_mode = 'dead_letter_queue'",
        )
    )
    assert "BAD_ARGUMENTS" in error


def test_dead_letter_queue_mode_rejected_on_full_attach(pulsar_cluster):
    # A full ATTACH supplies a brand-new engine definition, so the unsupported
    # mode must fail at DDL time exactly like CREATE, not later in streaming.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    full_attach = pulsar_table(
        "test.pulsar_reader_dlq_attach",
        "dlq_attach_topic",
        "dlq_attach_group",
        extra_settings=", pulsar_handle_error_mode = 'dead_letter_queue'",
    ).replace(
        "CREATE TABLE test.pulsar_reader_dlq_attach",
        "ATTACH TABLE test.pulsar_reader_dlq_attach UUID '00000000-0000-0000-0000-000000000002'",
        1,
    )
    error = instance.query_and_get_error(full_attach)
    assert "BAD_ARGUMENTS" in error


def test_csv_first_row_is_not_treated_as_header(pulsar_cluster):
    instance.query("CREATE DATABASE IF NOT EXISTS test")

    def csv_table(name, group, extra_settings=""):
        return f"""
            CREATE TABLE {name} (key String, value String)
            ENGINE = Pulsar
            SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                     pulsar_topic_list = 'csv_header_topic',
                     pulsar_group_name = '{group}',
                     pulsar_format = 'CSV'{extra_settings}
        """

    instance.query(csv_table("test.pulsar_reader", "csv_header_group"))
    instance.query(csv_table("test.pulsar_writer", "csv_header_writer_group", WRITER_SETTINGS))
    instance.query(
        """
        CREATE TABLE test.view (key String, value String)
        ENGINE = MergeTree ORDER BY key
        """
    )
    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
        SELECT key, value FROM test.pulsar_reader
        """
    )

    # The first row coincides with the column names: with CSV header
    # autodetection left enabled it would be silently dropped as a header.
    instance.query("INSERT INTO test.pulsar_writer VALUES ('key', 'value'), ('a', 'b')")

    wait_query_result("a\tb\nkey\tvalue", "SELECT key, value FROM test.view ORDER BY key")


def test_system_stop_start_streaming(pulsar_cluster):
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_reader", "stop_start_topic", "stop_start_group"))
    instance.query(pulsar_table("test.pulsar_writer", "stop_start_topic", "stop_start_writer_group", extra_settings=WRITER_SETTINGS))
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

    instance.query("SYSTEM STOP test.pulsar_reader")

    num_rows = 10
    instance.query(
        f"INSERT INTO test.pulsar_writer SELECT number, number FROM numbers({num_rows})"
    )

    # While the streaming is stopped nothing must reach the target table.
    time.sleep(5)
    assert instance.query("SELECT count() FROM test.view") == "0\n"

    instance.query("SYSTEM START test.pulsar_reader")

    expected = "\n".join(f"{i}\t{i}" for i in range(num_rows))
    wait_query_result(expected, "SELECT key, value FROM test.view ORDER BY key")


def test_produce_consume_via_materialized_view(pulsar_cluster):
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_reader", "mv_topic", "mv_group"))
    instance.query(pulsar_table("test.pulsar_writer", "mv_topic", "writer_group", extra_settings=WRITER_SETTINGS))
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

    num_rows = 50
    instance.query(
        f"INSERT INTO test.pulsar_writer SELECT number, number * number FROM numbers({num_rows})"
    )

    expected = "\n".join(f"{i}\t{i * i}" for i in range(num_rows))
    wait_query_result(expected, "SELECT key, value FROM test.view ORDER BY key")


def topic_publishers(pulsar_cluster, topic):
    stats = subprocess.check_output(
        [
            "docker",
            "exec",
            pulsar_cluster.pulsar_docker_id,
            "curl",
            "-sf",
            f"http://localhost:8080/admin/v2/persistent/public/default/{topic}/stats",
        ]
    )
    return len(json.loads(stats).get("publishers", []))


def test_insert_closes_producer(pulsar_cluster):
    # Every `INSERT` creates its own producer on the connection kept by the table.
    # Destroying it without `close` leaves the publisher registered on the broker,
    # so repeated inserts would accumulate publishers until the connection closes.
    topic = "close_producer_topic"
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_writer", topic, "close_producer_writer_group", extra_settings=WRITER_SETTINGS))

    for i in range(5):
        instance.query(f"INSERT INTO test.pulsar_writer VALUES ({i}, {i})")

    deadline = time.monotonic() + 60
    while topic_publishers(pulsar_cluster, topic) != 0 and time.monotonic() < deadline:
        time.sleep(1)
    assert topic_publishers(pulsar_cluster, topic) == 0


def test_new_subscription_reads_backlog(pulsar_cluster):
    # Messages published before the table exists must be consumed: a fresh
    # subscription starts at the earliest position by default.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_writer", "backlog_topic", "backlog_writer_group", extra_settings=WRITER_SETTINGS))
    num_rows = 20
    instance.query(
        f"INSERT INTO test.pulsar_writer SELECT number, number FROM numbers({num_rows})"
    )

    instance.query(pulsar_table("test.pulsar_reader", "backlog_topic", "backlog_group"))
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

    expected = "\n".join(f"{i}\t{i}" for i in range(num_rows))
    wait_query_result(expected, "SELECT key, value FROM test.view ORDER BY key")


def test_invalid_subscription_initial_position_rejected(pulsar_cluster):
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    error = instance.query_and_get_error(
        pulsar_table(
            "test.pulsar_reader",
            "initial_position_topic",
            "initial_position_group",
            extra_settings=", pulsar_subscription_initial_position = 'middle'",
        )
    )
    assert "BAD_ARGUMENTS" in error


def wait_failpoint_paused(failpoint, timeout=120):
    # `SYSTEM WAIT FAILPOINT ... PAUSE` blocks until a thread parks at the failpoint,
    # so run it on a worker thread: a failpoint that is never reached must fail the
    # test instead of hanging it. The executor is not joined on the failure path,
    # because its worker is still stuck inside the blocking query.
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = pool.submit(instance.query, f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE")
    done, _ = concurrent.futures.wait([future], timeout=timeout)
    if not done:
        pool.shutdown(wait=False, cancel_futures=True)
        raise AssertionError(f"failpoint {failpoint} was not reached within {timeout}s")
    pool.shutdown(wait=False)
    future.result()


def test_view_dropped_during_streaming_cycle_keeps_messages(pulsar_cluster):
    # The streaming thread checks the dependent views, then `INSERT` resolves the view
    # chain again. If the only view is dropped in between, the chain ends in a null sink:
    # the cycle must not poll and acknowledge messages that reach no table. Park the
    # thread exactly in that window with a failpoint, drop the view, publish, resume,
    # and check that a re-created view still receives every message.
    failpoint = "pulsar_streaming_pause_before_insert"
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_reader", "drop_view_topic", "drop_view_group"))
    instance.query(pulsar_table("test.pulsar_writer", "drop_view_topic", "drop_view_writer_group", extra_settings=WRITER_SETTINGS))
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

    instance.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
    try:
        wait_failpoint_paused(failpoint)

        instance.query("DROP TABLE test.consumer SYNC")

        num_rows = 20
        instance.query(
            f"INSERT INTO test.pulsar_writer SELECT number, number FROM numbers({num_rows})"
        )
    finally:
        instance.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

    # With the guard missing, the resumed cycle would poll the published messages into
    # the null sink and acknowledge them, so the re-created view would never see them.
    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
        SELECT key, value FROM test.pulsar_reader
        """
    )

    expected = "\n".join(f"{i}\t{i}" for i in range(num_rows))
    wait_query_result(expected, "SELECT key, value FROM test.view ORDER BY key")


def test_view_reattached_after_chain_resolution_keeps_messages(pulsar_cluster):
    # A cycle that resolves the view chain while the only view is detached gets a
    # null sink. Re-attaching the view afterwards makes it visible in the catalog
    # again, but does not add it to the already resolved chain: the cycle must
    # still be skipped instead of polling the messages into the null sink and
    # acknowledging them.
    before_insert = "pulsar_streaming_pause_before_insert"
    after_resolution = "pulsar_streaming_pause_after_insert_resolution"
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_reader", "reattach_view_topic", "reattach_view_group"))
    instance.query(
        pulsar_table("test.pulsar_writer", "reattach_view_topic", "reattach_view_writer_group", extra_settings=WRITER_SETTINGS)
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

    num_rows = 20
    instance.query(f"SYSTEM ENABLE FAILPOINT {before_insert}")
    try:
        wait_failpoint_paused(before_insert)
        instance.query("DETACH TABLE test.consumer")

        # Resume the parked cycle: it resolves the chain without the view and parks again.
        instance.query(f"SYSTEM ENABLE FAILPOINT {after_resolution}")
        try:
            instance.query(f"SYSTEM DISABLE FAILPOINT {before_insert}")
            wait_failpoint_paused(after_resolution)

            instance.query("ATTACH TABLE test.consumer")
            instance.query(
                f"INSERT INTO test.pulsar_writer SELECT number, number FROM numbers({num_rows})"
            )
        finally:
            instance.query(f"SYSTEM DISABLE FAILPOINT {after_resolution}")
    finally:
        instance.query(f"SYSTEM DISABLE FAILPOINT {before_insert}")

    # A guard that only re-checks the catalog would see the re-attached view, poll the
    # messages into the null sink of the resolved chain and acknowledge them.
    expected = "\n".join(f"{i}\t{i}" for i in range(num_rows))
    wait_query_result(expected, "SELECT key, value FROM test.view ORDER BY key")


def test_concurrent_subscriptions_from_separate_tables(pulsar_cluster):
    # Every table has its own client, but the client library generates subscription
    # names with shared state. Subscribing from several tables at once must not race
    # on it (TSan builds terminate the server on such a race).
    num_tables = 8
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    tables = [f"test.pulsar_concurrent_{i}" for i in range(num_tables)]
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=num_tables) as pool:
            futures = [
                pool.submit(
                    instance.query,
                    pulsar_table(
                        table,
                        f"concurrent_subscriptions_topic_{i % 2}",
                        f"concurrent_subscriptions_group_{i}",
                        extra_settings=", pulsar_num_consumers = 4",
                    ),
                )
                for i, table in enumerate(tables)
            ]
            for future in futures:
                future.result()

        assert instance.query(
            "SELECT count() FROM system.tables WHERE database = 'test' AND name LIKE 'pulsar_concurrent_%'"
        ).strip() == str(num_tables)
    finally:
        for table in tables:
            instance.query(f"DROP TABLE IF EXISTS {table} SYNC")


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


def test_direct_select(pulsar_cluster):
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(
        pulsar_table(
            "test.pulsar_reader",
            "select_topic",
            "select_group",
            extra_settings=", pulsar_commit_on_select = 1",
        )
    )
    instance.query(pulsar_table("test.pulsar_writer", "select_topic", "select_writer_group", extra_settings=WRITER_SETTINGS))

    num_rows = 20
    instance.query(
        f"INSERT INTO test.pulsar_writer SELECT number, number FROM numbers({num_rows})"
    )

    # A direct SELECT reads at most one batch per consumer, so accumulate the
    # rows over multiple queries. With `pulsar_commit_on_select = 1` returned
    # messages are acknowledged, so every row is seen at least once and
    # duplicates are possible only on redelivery.
    seen = set()
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline and len(seen) < num_rows:
        result = instance.query("SELECT key, value FROM test.pulsar_reader")
        for line in result.strip().splitlines():
            seen.add(line)
        time.sleep(0.2)
    expected = {f"{i}\t{i}" for i in range(num_rows)}
    assert seen == expected


def test_experimental_gate_allows_attach(pulsar_cluster):
    # The gate is two-sided: CREATE is blocked when the setting is disabled,
    # but an existing table must still ATTACH / load without it, otherwise
    # disabling the setting would strand already created tables.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_reader", "gate_attach_topic", "gate_attach_group"))

    instance.query("DETACH TABLE test.pulsar_reader")
    instance.query(
        "ATTACH TABLE test.pulsar_reader",
        settings={"enable_pulsar": 0},
    )
    assert instance.query("EXISTS TABLE test.pulsar_reader") == "1\n"
    instance.query("SELECT * FROM test.pulsar_reader")


def test_topic_list_required(pulsar_cluster):
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    error = instance.query_and_get_error(
        """
        CREATE TABLE test.pulsar_reader (key UInt64, value UInt64)
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                 pulsar_group_name = 'no_topic_group',
                 pulsar_format = 'JSONEachRow'
        """
    )
    assert "NUMBER_OF_ARGUMENTS_DOESNT_MATCH" in error


def test_consume_compressed_messages(pulsar_cluster):
    # Messages produced by external Pulsar clients with Zstd or Snappy
    # compression must be readable: the client library decompresses them in
    # `uncompressMessageIfNeeded` only when it is built with these codecs.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_reader", "compression_topic", "compression_group"))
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

    def produce(compression, message):
        # `pulsar-client produce` cannot compress, so use `pulsar-perf` with a
        # single-line payload file, which sends exactly that payload.
        subprocess.check_call(
            [
                "docker",
                "exec",
                pulsar_cluster.pulsar_docker_id,
                "bash",
                "-c",
                f"echo '{message}' > /tmp/payload_{compression}"
                f" && bin/pulsar-perf produce -m 1 -r 1 -f /tmp/payload_{compression}"
                f" -z {compression} compression_topic",
            ]
        )

    produce("ZSTD", '{"key":0,"value":0}')
    produce("SNAPPY", '{"key":1,"value":1}')

    # Delivery is at-least-once: a slow acknowledgement can put an already
    # written message onto the redelivery path, so tolerate duplicate rows.
    expected = "\n".join(f"{i}\t{i}" for i in range(2))
    wait_query_result(expected, "SELECT DISTINCT key, value FROM test.view ORDER BY key")


def test_num_consumers_zero_rejected(pulsar_cluster):
    # `pulsar_num_consumers = 0` would create a table with no consumers at all
    # (and `num_consumers` is a divisor in the block size calculation), so it
    # must be rejected up front at CREATE TABLE time.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    error = instance.query_and_get_error(
        pulsar_table(
            "test.pulsar_reader",
            "zero_consumers_topic",
            "zero_consumers_group",
            extra_settings=", pulsar_num_consumers = 0",
        )
    )
    assert "BAD_ARGUMENTS" in error


def test_num_consumers_above_limit_rejected(pulsar_cluster):
    # An unreasonably large `pulsar_num_consumers` would make CREATE eagerly
    # open that many consumers (an easy server-side DoS from a typoed value),
    # so it is capped by max(number of CPU cores, 16), like `kafka_num_consumers`.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    error = instance.query_and_get_error(
        pulsar_table(
            "test.pulsar_reader",
            "too_many_consumers_topic",
            "too_many_consumers_group",
            extra_settings=", pulsar_num_consumers = 100000",
        )
    )
    assert "BAD_ARGUMENTS" in error
    assert "pulsar_num_consumers" in error


def test_batch_size_zero_rejected(pulsar_cluster):
    # `pulsar_max_block_size = 0` would make every source stop after its first
    # (empty) loop iteration, and `pulsar_poll_max_batch_size = 0` would be
    # passed straight into the client's batch receive policy, so both must be
    # rejected up front at CREATE TABLE time.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    for setting in ("pulsar_max_block_size", "pulsar_poll_max_batch_size"):
        error = instance.query_and_get_error(
            pulsar_table(
                "test.pulsar_reader",
                "zero_batch_topic",
                "zero_batch_group",
                extra_settings=f", {setting} = 0",
            )
        )
        assert "BAD_ARGUMENTS" in error


def test_zero_poll_timeout_rejected(pulsar_cluster):
    # The client arms the batch receive timer only for a positive timeout: with a zero
    # one a poll of an idle topic waits for a full batch forever, blocking cancellation
    # and table shutdown, so such a definition is rejected.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    error = instance.query_and_get_error(
        pulsar_table(
            "test.pulsar_reader",
            "zero_poll_timeout_topic",
            "zero_poll_timeout_group",
            extra_settings=", pulsar_poll_timeout_ms = 0",
        )
    )
    assert "BAD_ARGUMENTS" in error
    assert "pulsar_poll_timeout_ms" in error


def test_send_timeout_must_fit_the_client(pulsar_cluster):
    # The send timeout of a producer is the effective poll timeout of the table. The client
    # takes an `int`, and a non-positive value would disable the timeout, so an `INSERT`
    # with a timeout that does not fit is rejected instead of waiting forever.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(
        pulsar_table(
            "test.pulsar_writer",
            "large_send_timeout_topic",
            "large_send_timeout_group",
            extra_settings=", pulsar_poll_timeout_ms = 2147483648",
        )
    )
    error = instance.query_and_get_error("INSERT INTO test.pulsar_writer VALUES (1, 1)")
    assert "BAD_ARGUMENTS" in error
    assert "send timeout" in error


def test_batch_size_above_int_max_rejected(pulsar_cluster):
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    for setting in ("pulsar_max_block_size", "pulsar_poll_max_batch_size"):
        error = instance.query_and_get_error(
            pulsar_table(
                "test.pulsar_reader",
                "large_batch_topic",
                "large_batch_group",
                extra_settings=f", {setting} = 2147483648",
            )
        )
        assert "BAD_ARGUMENTS" in error
        assert setting in error


def test_http_service_url_rejected(pulsar_cluster):
    # The bundled Pulsar client has no HTTP transport. Reject HTTP lookup URLs
    # before constructing it instead of retrying an unsupported configuration.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    for scheme in ("http", "https"):
        error = instance.query_and_get_error(
            pulsar_table(
                "test.pulsar_reader",
                "http_service_url_topic",
                "http_service_url_group",
                service_url=f"{scheme}://pulsar1:8080",
            )
        )
        assert "BAD_ARGUMENTS" in error
        assert "pulsar://" in error


def test_max_rows_per_message_zero_rejected(pulsar_cluster):
    # `MessageQueueSink` advances the row only inside the per-message loop, so with
    # `pulsar_max_rows_per_message = 0` an `INSERT` into a row-based format would spin
    # forever without ever consuming a row instead of failing.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    error = instance.query_and_get_error(
        pulsar_table(
            "test.pulsar_writer",
            "zero_rows_topic",
            "zero_rows_group",
            extra_settings=", pulsar_max_rows_per_message = 0",
        )
    )
    assert "BAD_ARGUMENTS" in error

    # For `Avro`, the query setting `output_format_avro_rows_in_file` overrides the validated
    # table setting when the sink is created, so the effective limit is checked on `INSERT` too.
    instance.query(
        """
        CREATE TABLE test.pulsar_writer (key UInt64, value UInt64)
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                 pulsar_topic_list = 'zero_rows_avro_topic',
                 pulsar_group_name = 'zero_rows_avro_group',
                 pulsar_format = 'Avro'
        """
    )
    error = instance.query_and_get_error(
        "INSERT INTO test.pulsar_writer SETTINGS output_format_avro_rows_in_file = 0 VALUES (1, 1)"
    )
    assert "BAD_ARGUMENTS" in error


def test_column_expressions_rejected(pulsar_cluster):
    # `PulsarSource` does not evaluate column expressions, so a `DEFAULT` would be silently
    # replaced by the type default for a field missing from a message.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    for column in ["value UInt64 DEFAULT 42", "value UInt64 MATERIALIZED key + 1", "value UInt64 EPHEMERAL"]:
        error = instance.query_and_get_error(
            f"""
            CREATE TABLE test.pulsar_reader (key UInt64, {column})
            ENGINE = Pulsar
            SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                     pulsar_topic_list = 'column_expressions_topic',
                     pulsar_group_name = 'column_expressions_group',
                     pulsar_format = 'JSONEachRow'
            """
        )
        assert "BAD_ARGUMENTS" in error

    # `ALIAS` columns are computed on read and remain supported.
    instance.query(
        """
        CREATE TABLE test.pulsar_reader (key UInt64, value UInt64, doubled UInt64 ALIAS value * 2)
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                 pulsar_topic_list = 'column_expressions_topic',
                 pulsar_group_name = 'column_expressions_group',
                 pulsar_format = 'JSONEachRow'
        """
    )


def test_remote_host_filter_applies_to_service_url(pulsar_cluster):
    # The engine dials the brokers of `pulsar_service_url`, so the address must pass the
    # server's outbound allowlist (`configs/remote_hosts.xml` allows only this cluster's
    # broker), like every other remote surface. Otherwise anyone allowed to create a table
    # could make the server connect to an arbitrary host.
    instance.query("CREATE DATABASE IF NOT EXISTS test")

    def create(service_url):
        return instance.query_and_get_error(
            f"""
            CREATE TABLE test.pulsar_reader (key UInt64, value UInt64)
            ENGINE = Pulsar
            SETTINGS pulsar_service_url = '{service_url}',
                     pulsar_topic_list = 'host_filter_topic',
                     pulsar_group_name = 'host_filter_group',
                     pulsar_format = 'JSONEachRow'
            """
        )

    assert "UNACCEPTABLE_URL" in create("pulsar://not-allowed-host:6650")
    # A different port on the allowed host is a different entry in the allowlist.
    assert "UNACCEPTABLE_URL" in create("pulsar://pulsar1:6651")
    # Every broker of a multi-broker service URL is checked, not only the first one.
    assert "UNACCEPTABLE_URL" in create("pulsar://pulsar1:6650,not-allowed-host:6650")
    # An address without a scheme is not a valid service URL.
    assert "BAD_ARGUMENTS" in create("pulsar1:6650")

    # The allowed broker of this cluster still works.
    instance.query(
        pulsar_table("test.pulsar_reader", "host_filter_topic", "host_filter_group")
    )


def test_macros_expansion(pulsar_cluster):
    # The broker-facing string settings support macro substitution the same way
    # the other message-broker engines do: server-defined macros in the service
    # URL and the special {database}/{table} macros in the topic list and the
    # subscription name. The writer uses the already expanded literals, so
    # messages flow end-to-end only if the reader expanded its settings too.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(
        """
        CREATE TABLE test.pulsar_reader (key UInt64, value UInt64)
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = 'pulsar://{pulsar_host}:{pulsar_port}',
                 pulsar_topic_list = '{database}_macro_topic',
                 pulsar_group_name = '{database}_{table}_macro_group',
                 pulsar_format = 'JSONEachRow'
        """
    )
    instance.query(
        pulsar_table("test.pulsar_writer", "test_macro_topic", "macro_writer_group", extra_settings=WRITER_SETTINGS)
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

    num_rows = 10
    instance.query(
        f"INSERT INTO test.pulsar_writer SELECT number, number FROM numbers({num_rows})"
    )

    expected = "\n".join(f"{i}\t{i}" for i in range(num_rows))
    wait_query_result(expected, "SELECT key, value FROM test.view ORDER BY key")


def topic_subscriptions(pulsar_cluster, topic):
    stats = subprocess.check_output(
        [
            "docker",
            "exec",
            pulsar_cluster.pulsar_docker_id,
            "curl",
            "-sf",
            f"http://localhost:8080/admin/v2/persistent/public/default/{topic}/stats",
        ]
    )
    return set(json.loads(stats).get("subscriptions", {}).keys())


def test_macros_are_unfolded_on_create(pulsar_cluster):
    # The {database}/{table} macros are expanded once, on CREATE, and stored in the
    # definition, so a renamed table keeps its topic and subscription after a reload.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query("DROP TABLE IF EXISTS test.pulsar_renamed SYNC")
    instance.query(
        """
        CREATE TABLE test.pulsar_reader (key UInt64, value UInt64)
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                 pulsar_topic_list = '{table}_rename_topic',
                 pulsar_group_name = '{database}_{table}_rename_group',
                 pulsar_format = 'JSONEachRow'
        """
    )
    create_query = instance.query("SHOW CREATE TABLE test.pulsar_reader")
    assert "pulsar_reader_rename_topic" in create_query
    assert "test_pulsar_reader_rename_group" in create_query
    assert "{table}" not in create_query and "{database}" not in create_query

    instance.query("RENAME TABLE test.pulsar_reader TO test.pulsar_renamed")
    instance.query("DETACH TABLE test.pulsar_renamed")
    instance.query("ATTACH TABLE test.pulsar_renamed")

    instance.query(
        pulsar_table(
            "test.pulsar_writer", "pulsar_reader_rename_topic", "rename_writer_group", extra_settings=WRITER_SETTINGS
        )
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
        SELECT key, value FROM test.pulsar_renamed
        """
    )

    num_rows = 10
    instance.query(
        f"INSERT INTO test.pulsar_writer SELECT number, number FROM numbers({num_rows})"
    )
    expected = "\n".join(f"{i}\t{i}" for i in range(num_rows))
    wait_query_result(expected, "SELECT key, value FROM test.view ORDER BY key")

    subscriptions = topic_subscriptions(pulsar_cluster, "pulsar_reader_rename_topic")
    assert "test_pulsar_reader_rename_group" in subscriptions
    assert "test_pulsar_renamed_rename_group" not in subscriptions

    instance.query("DROP TABLE test.consumer SYNC")
    instance.query("DROP TABLE test.pulsar_renamed SYNC")


def test_macros_are_unfolded_on_full_attach(pulsar_cluster):
    # A full ATTACH supplies a fresh definition, so its {database}/{table} macros must be
    # stored expanded as well, and a short ATTACH after a rename must keep the original names.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query("DROP TABLE IF EXISTS test.pulsar_full_attach SYNC")
    instance.query("DROP TABLE IF EXISTS test.pulsar_full_attach_renamed SYNC")
    instance.query(
        """
        ATTACH TABLE test.pulsar_full_attach UUID '00000000-0000-0000-0000-000000000002'
        (key UInt64, value UInt64)
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                 pulsar_topic_list = '{table}_attach_topic',
                 pulsar_group_name = '{database}_{table}_attach_group',
                 pulsar_format = 'JSONEachRow'
        """
    )

    def check_create_query(table):
        create_query = instance.query(f"SHOW CREATE TABLE {table}")
        assert "pulsar_full_attach_attach_topic" in create_query
        assert "test_pulsar_full_attach_attach_group" in create_query
        assert "{table}" not in create_query and "{database}" not in create_query

    check_create_query("test.pulsar_full_attach")

    instance.query("RENAME TABLE test.pulsar_full_attach TO test.pulsar_full_attach_renamed")
    instance.query("DETACH TABLE test.pulsar_full_attach_renamed")
    instance.query("ATTACH TABLE test.pulsar_full_attach_renamed")
    check_create_query("test.pulsar_full_attach_renamed")

    instance.query("DROP TABLE test.pulsar_full_attach_renamed SYNC")


def test_nested_table_macros_are_unfolded_on_create(pulsar_cluster):
    # `{database}` and `{table}` reached through a macro from the server configuration must be
    # stored expanded as well, otherwise a renamed table, or a detached table of a renamed
    # database, would switch to another topic or subscription after a reload.
    instance.query("DROP DATABASE IF EXISTS pulsar_nested_db SYNC")
    instance.query("DROP DATABASE IF EXISTS pulsar_nested_db_renamed SYNC")
    instance.query("CREATE DATABASE pulsar_nested_db ENGINE = Atomic")
    instance.query(
        """
        CREATE TABLE pulsar_nested_db.pulsar_nested_macro (key UInt64, value UInt64)
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = 'pulsar://{pulsar_host}:{pulsar_port}',
                 pulsar_topic_list = '{pulsar_database_topic}',
                 pulsar_group_name = '{pulsar_table_topic}_group',
                 pulsar_format = 'JSONEachRow'
        """
    )

    def check_create_query(table):
        create_query = instance.query(f"SHOW CREATE TABLE {table}")
        assert "pulsar_nested_db_nested_topic" in create_query
        assert "pulsar_nested_macro_nested_topic_group" in create_query
        assert "{pulsar_database_topic}" not in create_query
        assert "{pulsar_table_topic}" not in create_query
        # The macros without `{database}` and `{table}` are kept as they are.
        assert "{pulsar_host}" in create_query

    check_create_query("pulsar_nested_db.pulsar_nested_macro")

    instance.query(
        "RENAME TABLE pulsar_nested_db.pulsar_nested_macro TO pulsar_nested_db.pulsar_nested_macro_renamed"
    )
    instance.query("DETACH TABLE pulsar_nested_db.pulsar_nested_macro_renamed SYNC")
    instance.query("RENAME DATABASE pulsar_nested_db TO pulsar_nested_db_renamed")
    instance.query("ATTACH TABLE pulsar_nested_db_renamed.pulsar_nested_macro_renamed")
    check_create_query("pulsar_nested_db_renamed.pulsar_nested_macro_renamed")

    instance.query("DROP DATABASE pulsar_nested_db_renamed SYNC")


def test_uuid_macro_in_several_settings(pulsar_cluster):
    # Every setting is expanded from the top level, so `{uuid}` may be used in more than one of them.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query("DROP TABLE IF EXISTS test.pulsar_uuid_macro SYNC")
    instance.query(
        """
        CREATE TABLE test.pulsar_uuid_macro UUID '00000000-0000-0000-0000-000000000003'
        (key UInt64, value UInt64)
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = 'pulsar://{pulsar_host}:{pulsar_port}',
                 pulsar_topic_list = 'topic_{uuid}',
                 pulsar_group_name = 'group_{uuid}',
                 pulsar_format = 'JSONEachRow'
        """
    )
    create_query = instance.query("SHOW CREATE TABLE test.pulsar_uuid_macro")
    assert "topic_{uuid}" in create_query and "group_{uuid}" in create_query
    instance.query("DROP TABLE test.pulsar_uuid_macro SYNC")


def test_skip_broken_messages_does_not_skip_resource_errors(pulsar_cluster):
    # `pulsar_skip_broken_messages` covers only input errors. A valid message that fails
    # for another reason (here `MEMORY_LIMIT_EXCEEDED`) must fail the query, so it is
    # redelivered instead of being skipped and acknowledged together with the next message.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    for table in ["test.pulsar_raw_reader", "test.pulsar_raw_writer"]:
        instance.query(f"DROP TABLE IF EXISTS {table} SYNC")
    raw_table = """
        CREATE TABLE {name} (data String)
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                 pulsar_topic_list = 'resource_error_topic',
                 pulsar_group_name = '{group}',
                 pulsar_format = 'RawBLOB'{extra_settings}
    """
    instance.query(
        raw_table.format(
            name="test.pulsar_raw_reader",
            group="resource_error_group",
            extra_settings=", pulsar_skip_broken_messages = 1, pulsar_commit_on_select = 1",
        )
    )
    instance.query(
        raw_table.format(name="test.pulsar_raw_writer", group="resource_error_writer_group", extra_settings=WRITER_SETTINGS)
    )

    big_size = 3000000
    instance.query(f"INSERT INTO test.pulsar_raw_writer SELECT repeat(repeat('x', 1000), {big_size // 1000})")
    instance.query("INSERT INTO test.pulsar_raw_writer VALUES ('small')")

    # Wait until the large message is polled and fails the query on the memory limit.
    deadline = time.monotonic() + 120
    failed = False
    while time.monotonic() < deadline and not failed:
        _, error = instance.query_and_get_answer_with_error(
            "SELECT length(data) FROM test.pulsar_raw_reader",
            settings={"max_memory_usage": 2000000, "max_untracked_memory": 0},
        )
        failed = "MEMORY_LIMIT_EXCEEDED" in error
        if not failed:
            time.sleep(0.2)
    assert failed, "The query with a low memory limit never failed on the large message"
    assert not instance.contains_in_log("Storage Pulsar(pulsar_raw_reader).*Skipped a broken message")

    # Neither message was acknowledged, so both are redelivered (after the negative
    # acknowledgement delay of the client, 60s by default).
    seen = set()
    deadline = time.monotonic() + 240
    while time.monotonic() < deadline and len(seen) < 2:
        result = instance.query("SELECT length(data) FROM test.pulsar_raw_reader")
        for line in result.strip().splitlines():
            seen.add(line)
        time.sleep(1)
    assert seen == {str(big_size), "5"}

    for table in ["test.pulsar_raw_reader", "test.pulsar_raw_writer"]:
        instance.query(f"DROP TABLE {table} SYNC")


def test_skip_broken_messages_budget_is_per_block(pulsar_cluster):
    # `pulsar_skip_broken_messages` limits the broken messages of a whole block, not of
    # each message: with an allowance of one, two broken messages followed by a valid one
    # fail the block, so nothing is inserted or acknowledged. A reader with an allowance of
    # two consumes the same messages through another subscription and gets the valid row.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    budget_tables = [
        "budget_strict_mv",
        "budget_lenient_mv",
        "pulsar_budget_strict",
        "pulsar_budget_lenient",
        "budget_strict",
        "budget_lenient",
    ]
    for name in budget_tables:
        instance.query(f"DROP TABLE IF EXISTS test.{name} SYNC")

    # One block must contain all three messages, so let it wait for them long enough.
    block_settings = ", pulsar_flush_interval_ms = 30000, pulsar_poll_timeout_ms = 5000"
    instance.query(
        pulsar_table(
            "test.pulsar_budget_strict",
            "budget_topic",
            "budget_strict_group",
            extra_settings=", pulsar_skip_broken_messages = 1" + block_settings,
        )
    )
    instance.query(
        pulsar_table(
            "test.pulsar_budget_lenient",
            "budget_topic",
            "budget_lenient_group",
            extra_settings=", pulsar_skip_broken_messages = 2" + block_settings,
        )
    )
    instance.query(
        f"""
        CREATE TABLE test.pulsar_writer (data String)
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                 pulsar_topic_list = 'budget_topic',
                 pulsar_group_name = 'budget_writer_group',
                 pulsar_format = 'TSV'{WRITER_SETTINGS}
        """
    )
    for kind in ["strict", "lenient"]:
        instance.query(
            f"CREATE TABLE test.budget_{kind} (key UInt64, value UInt64) "
            "ENGINE = MergeTree ORDER BY key"
        )
        instance.query(
            f"""
            CREATE MATERIALIZED VIEW test.budget_{kind}_mv TO test.budget_{kind} AS
            SELECT key, value FROM test.pulsar_budget_{kind}
            """
        )

    instance.query(
        "INSERT INTO test.pulsar_writer VALUES "
        """('not json'), ('not json either'), ('{"key": 1, "value": 1}')"""
    )

    wait_query_result("1\t1", "SELECT key, value FROM test.budget_lenient")
    instance.wait_for_log_line(
        r"Storage Pulsar\(pulsar_budget_strict\).*Skipped a broken message \(1 of 1 allowed per block\)",
        timeout=120,
    )
    instance.wait_for_log_line(
        r"Storage Pulsar\(pulsar_budget_strict\).*StoragePulsar::streaming",
        timeout=120,
    )
    assert instance.query("SELECT count() FROM test.budget_strict") == "0\n"

    for name in budget_tables:
        instance.query(f"DROP TABLE test.{name} SYNC")


def test_parser_error_allowance_rejected(pulsar_cluster):
    # The parser is reset after every message, so its own error allowance would let any
    # number of broken messages through a block, bypassing `pulsar_skip_broken_messages`.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    for setting in (
        "input_format_allow_errors_num = 1",
        "input_format_allow_errors_ratio = 0.5",
    ):
        error = instance.query_and_get_error(
            pulsar_table(
                "test.pulsar_reader",
                "allow_errors_topic",
                "allow_errors_group",
                extra_settings=", pulsar_skip_broken_messages = 1, " + setting,
            )
        )
        assert "BAD_ARGUMENTS" in error
        assert "pulsar_skip_broken_messages" in error


def test_named_collection_overrides_in_settings(pulsar_cluster):
    # `SETTINGS` of a table override the keys of its named collection, so they are checked
    # like the overrides of the other broker engines. The keys unfolded from the table macros
    # are stored in the definition by the server itself and must keep it loadable.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query("DROP TABLE IF EXISTS test.pulsar_nc SYNC")
    instance.query("DROP TABLE IF EXISTS test.pulsar_nc_renamed SYNC")
    instance.query("DROP USER IF EXISTS pulsar_nc_user")
    instance.query("DROP NAMED COLLECTION IF EXISTS pulsar_nc")
    instance.query(
        """
        CREATE NAMED COLLECTION pulsar_nc AS
            pulsar_service_url = 'pulsar://pulsar1:6650',
            pulsar_topic_list = '{table}_nc_topic' NOT OVERRIDABLE,
            pulsar_group_name = 'nc_group',
            pulsar_format = 'JSONEachRow'
        """
    )
    instance.query("CREATE USER pulsar_nc_user")
    instance.query("GRANT CREATE TABLE, DROP TABLE ON test.* TO pulsar_nc_user")
    instance.query("GRANT READ, WRITE ON PULSAR TO pulsar_nc_user")
    instance.query("GRANT NAMED COLLECTION ON * TO pulsar_nc_user")

    # A locked key can not be replaced, either by `CREATE` or by a full `ATTACH`.
    error = instance.query_and_get_error(
        "CREATE TABLE test.pulsar_nc (key UInt64, value UInt64) ENGINE = Pulsar(pulsar_nc) "
        "SETTINGS pulsar_topic_list = 'another_topic'"
    )
    assert "Override not allowed for 'pulsar_topic_list'" in error
    error = instance.query_and_get_error(
        "ATTACH TABLE test.pulsar_nc UUID '00000000-0000-0000-0000-000000000005' "
        "(key UInt64, value UInt64) ENGINE = Pulsar(pulsar_nc) "
        "SETTINGS pulsar_topic_list = 'another_topic'"
    )
    assert "Override not allowed for 'pulsar_topic_list'" in error

    # Replacing a stored key requires the secrets privilege.
    error = instance.query_and_get_error(
        "CREATE TABLE test.pulsar_nc (key UInt64, value UInt64) ENGINE = Pulsar(pulsar_nc) "
        "SETTINGS pulsar_group_name = 'another_group'",
        user="pulsar_nc_user",
    )
    assert "SHOW NAMED COLLECTIONS SECRETS" in error

    # The locked key with macros is unfolded and stored in the definition. The definition
    # stays loadable after a rename, and can be attached again from `SHOW CREATE TABLE`.
    instance.query(
        "CREATE TABLE test.pulsar_nc (key UInt64, value UInt64) ENGINE = Pulsar(pulsar_nc)",
        user="pulsar_nc_user",
    )
    create_query = instance.query("SHOW CREATE TABLE test.pulsar_nc")
    assert "pulsar_nc_nc_topic" in create_query
    instance.query("DETACH TABLE test.pulsar_nc")
    instance.query("ATTACH TABLE test.pulsar_nc")
    instance.query("RENAME TABLE test.pulsar_nc TO test.pulsar_nc_renamed")
    instance.query("DETACH TABLE test.pulsar_nc_renamed")
    instance.query("ATTACH TABLE test.pulsar_nc_renamed")
    assert "pulsar_nc_nc_topic" in instance.query("SHOW CREATE TABLE test.pulsar_nc_renamed")
    instance.query("DROP TABLE test.pulsar_nc_renamed SYNC")

    instance.query(
        "ATTACH TABLE test.pulsar_nc UUID '00000000-0000-0000-0000-000000000006' "
        "(key UInt64, value UInt64) ENGINE = Pulsar(pulsar_nc) "
        "SETTINGS pulsar_topic_list = 'pulsar_nc_nc_topic'"
    )
    instance.query("DROP TABLE test.pulsar_nc SYNC")

    # A locked key reaching `{table}` through a macro from the server configuration is stored
    # unfolded, and the definition stays loadable after the macro stops depending on the table.
    instance.query("DROP NAMED COLLECTION IF EXISTS pulsar_nc_nested")
    instance.query(
        """
        CREATE NAMED COLLECTION pulsar_nc_nested AS
            pulsar_service_url = 'pulsar://pulsar1:6650',
            pulsar_topic_list = '{pulsar_table_topic}' NOT OVERRIDABLE,
            pulsar_group_name = 'nc_nested_group',
            pulsar_format = 'JSONEachRow'
        """
    )
    instance.query(
        "CREATE TABLE test.pulsar_nc_nested (key UInt64, value UInt64) ENGINE = Pulsar(pulsar_nc_nested)"
    )
    assert "pulsar_nc_nested_nested_topic" in instance.query("SHOW CREATE TABLE test.pulsar_nc_nested")
    macros_path = "/etc/clickhouse-server/config.d/macros.xml"
    original_macros = instance.exec_in_container(["cat", macros_path])
    try:
        instance.replace_config(
            macros_path,
            original_macros.replace("{table}_nested_topic</pulsar_table_topic>", "fixed_topic</pulsar_table_topic>"),
        )
        instance.query("SYSTEM RELOAD CONFIG")
        instance.query("DETACH TABLE test.pulsar_nc_nested SYNC")
        instance.query("ATTACH TABLE test.pulsar_nc_nested")
        assert "pulsar_nc_nested_nested_topic" in instance.query("SHOW CREATE TABLE test.pulsar_nc_nested")
    finally:
        instance.replace_config(macros_path, original_macros)
        instance.query("SYSTEM RELOAD CONFIG")
    instance.query("DROP TABLE test.pulsar_nc_nested SYNC")
    instance.query("DROP NAMED COLLECTION pulsar_nc_nested")

    instance.query("DROP USER pulsar_nc_user")
    instance.query("DROP NAMED COLLECTION pulsar_nc")


def test_aborted_select_redelivers_prefetched_messages(pulsar_cluster):
    # A direct SELECT that stops early (LIMIT) leaves both uncommitted returned
    # messages and a prefetched unread tail of the current batch on the consumer.
    # All of them must be delivered again instead of staying attached to the
    # pooled consumer, so nothing is lost or stuck: the consumer of the aborted
    # query is closed, and the broker hands out its messages to the next one.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(
        pulsar_table(
            "test.pulsar_reader",
            "abort_select_topic",
            "abort_select_group",
            extra_settings=", pulsar_commit_on_select = 1",
        )
    )
    instance.query(pulsar_table("test.pulsar_writer", "abort_select_topic", "abort_select_writer_group", extra_settings=WRITER_SETTINGS))

    num_rows = 20
    instance.query(
        f"INSERT INTO test.pulsar_writer SELECT number, number FROM numbers({num_rows})"
    )

    # Wait until the batch is actually polled, then abort after one row: the
    # whole batch is given up and must be redelivered.
    deadline = time.monotonic() + 120
    aborted = False
    while time.monotonic() < deadline and not aborted:
        result = instance.query("SELECT key, value FROM test.pulsar_reader LIMIT 1")
        aborted = bool(result.strip())
        time.sleep(0.2)
    assert aborted, "The aborted SELECT never received a message"

    # Every published row must be returned despite the aborted query. The
    # broker redelivers the messages of a closed consumer right away, so the
    # deadline is generous only for a loaded CI machine. A direct SELECT
    # returns one message (here: one row) per query, so wait between the
    # queries only when there was nothing to read.
    seen = set()
    deadline = time.monotonic() + 240
    while time.monotonic() < deadline and len(seen) < num_rows:
        rows = instance.query("SELECT key, value FROM test.pulsar_reader").strip().splitlines()
        seen.update(rows)
        if not rows:
            time.sleep(1)
    expected = {f"{i}\t{i}" for i in range(num_rows)}
    assert seen == expected


def test_event_timestamp_virtual_columns(pulsar_cluster):
    # `_timestamp` / `_timestamp_ms` must expose the producer-set event
    # timestamp, not the broker publish timestamp, and stay NULL for messages
    # whose producer did not set it. `pulsar-client produce` cannot set the
    # event timestamp, so publish through the broker's REST producer, which
    # accepts an explicit `eventTime` per message.
    # The REST producer does not create the topic on demand, so create it
    # before the engine's consumers get a chance to auto-create it.
    subprocess.check_call(
        [
            "docker",
            "exec",
            pulsar_cluster.pulsar_docker_id,
            "bin/pulsar-admin",
            "topics",
            "create",
            "persistent://public/default/event_ts_topic",
        ]
    )
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_reader", "event_ts_topic", "event_ts_group"))
    instance.query(
        """
        CREATE TABLE test.view
        (key UInt64, value UInt64, ts Nullable(DateTime), ts_ms Nullable(DateTime64(3)))
        ENGINE = MergeTree ORDER BY key
        """
    )
    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
        SELECT key, value, _timestamp AS ts, _timestamp_ms AS ts_ms FROM test.pulsar_reader
        """
    )
    event_time_ms = 1690000000123
    body = (
        '{"valueSchema": "{\\"type\\":\\"STRING\\",\\"schema\\":\\"\\",\\"properties\\":{}}",'
        ' "messages": ['
        f'{{"payload": "{{\\"key\\":0,\\"value\\":0}}", "eventTime": {event_time_ms}}},'
        ' {"payload": "{\\"key\\":1,\\"value\\":1}"}]}'
    )
    subprocess.check_call(
        [
            "docker",
            "exec",
            pulsar_cluster.pulsar_docker_id,
            "curl",
            "-sf",
            "-X",
            "POST",
            "http://localhost:8080/topics/persistent/public/default/event_ts_topic",
            "-H",
            "Content-Type: application/json",
            "-d",
            body,
        ]
    )

    # Delivery is at-least-once, so tolerate duplicate rows.
    expected = f"0\t0\t1690000000\t{event_time_ms}\n1\t1\t\\N\t\\N"
    wait_query_result(
        expected,
        """
        SELECT DISTINCT key, value, toUnixTimestamp(ts), toUnixTimestamp64Milli(ts_ms)
        FROM test.view ORDER BY key
        """,
    )


def test_zero_event_timestamp_is_not_null(pulsar_cluster):
    # An event timestamp of 0 is a legitimate value (the Unix epoch) and must be
    # exposed as `1970-01-01 00:00:00` / `0`, not as `NULL`: the engine decides
    # nullability from the presence bit the broker sends, not from the numeric
    # value. Only the REST producer can set an explicit `eventTime`, and it does
    # not create the topic on demand, so create it up front.
    subprocess.check_call(
        [
            "docker",
            "exec",
            pulsar_cluster.pulsar_docker_id,
            "bin/pulsar-admin",
            "topics",
            "create",
            "persistent://public/default/zero_event_ts_topic",
        ]
    )
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(
        pulsar_table("test.pulsar_reader", "zero_event_ts_topic", "zero_event_ts_group")
    )
    instance.query(
        """
        CREATE TABLE test.view
        (key UInt64, value UInt64, ts Nullable(DateTime), ts_ms Nullable(DateTime64(3)))
        ENGINE = MergeTree ORDER BY key
        """
    )
    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
        SELECT key, value, _timestamp AS ts, _timestamp_ms AS ts_ms FROM test.pulsar_reader
        """
    )
    body = (
        '{"valueSchema": "{\\"type\\":\\"STRING\\",\\"schema\\":\\"\\",\\"properties\\":{}}",'
        ' "messages": ['
        '{"payload": "{\\"key\\":0,\\"value\\":0}", "eventTime": 0}]}'
    )
    subprocess.check_call(
        [
            "docker",
            "exec",
            pulsar_cluster.pulsar_docker_id,
            "curl",
            "-sf",
            "-X",
            "POST",
            "http://localhost:8080/topics/persistent/public/default/zero_event_ts_topic",
            "-H",
            "Content-Type: application/json",
            "-d",
            body,
        ]
    )

    # Delivery is at-least-once, so tolerate duplicate rows.
    wait_query_result(
        "0\t0\t0\t0",
        """
        SELECT DISTINCT key, value, toUnixTimestamp(ts), toUnixTimestamp64Milli(ts_ms)
        FROM test.view ORDER BY key
        """,
    )


def test_table_comment_is_preserved(pulsar_cluster):
    # The engine must thread the `COMMENT` clause into its storage metadata the
    # same way the other message-broker engines do; otherwise `SHOW CREATE TABLE`
    # and `system.tables.comment` silently come back empty after create or attach.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(
        pulsar_table("test.pulsar_reader", "comment_topic", "comment_group")
        + " COMMENT 'Pulsar comment'"
    )

    def check():
        assert (
            instance.query(
                "SELECT comment FROM system.tables WHERE database = 'test' AND name = 'pulsar_reader'"
            )
            == "Pulsar comment\n"
        )
        # The client returns the statement TSV-escaped, so the quotes arrive as `\'`.
        assert "COMMENT \\'Pulsar comment\\'" in instance.query(
            "SHOW CREATE TABLE test.pulsar_reader"
        )

    check()
    instance.query("DETACH TABLE test.pulsar_reader")
    instance.query("ATTACH TABLE test.pulsar_reader")
    check()


def test_empty_messages_are_skipped(pulsar_cluster):
    # Zero-length messages carry no rows for the input format, so the consumer
    # skips over them (acknowledging each) until it finds a payload. The skip
    # must be iterative: a single poll can return a whole batch of empty
    # messages, and recursing once per skipped message could exhaust the stack.
    # The REST producer does not create the topic on demand, so create it
    # before the engine's consumers get a chance to auto-create it.
    subprocess.check_call(
        [
            "docker",
            "exec",
            pulsar_cluster.pulsar_docker_id,
            "bin/pulsar-admin",
            "topics",
            "create",
            "persistent://public/default/empty_msgs_topic",
        ]
    )
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(
        pulsar_table(
            "test.pulsar_reader",
            "empty_msgs_topic",
            "empty_msgs_group",
            extra_settings=", pulsar_poll_max_batch_size = 1000",
        )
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

    # A long run of empty messages followed by a single real one, published in
    # one batch through the broker's REST producer (`pulsar-client produce`
    # rejects an empty `-m`). With `pulsar_poll_max_batch_size = 1000` a single
    # poll can return the entire run.
    empty_messages = ", ".join('{"payload": ""}' for _ in range(300))
    body = (
        '{"valueSchema": "{\\"type\\":\\"STRING\\",\\"schema\\":\\"\\",\\"properties\\":{}}",'
        f' "messages": [{empty_messages},'
        ' {"payload": "{\\"key\\":7,\\"value\\":7}"}]}'
    )
    subprocess.check_call(
        [
            "docker",
            "exec",
            pulsar_cluster.pulsar_docker_id,
            "curl",
            "-sf",
            "-X",
            "POST",
            "http://localhost:8080/topics/persistent/public/default/empty_msgs_topic",
            "-H",
            "Content-Type: application/json",
            "-d",
            body,
        ]
    )

    # Delivery is at-least-once, so tolerate duplicate rows.
    wait_query_result("7\t7", "SELECT DISTINCT key, value FROM test.view")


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


def test_lazy_load_database_reload_keeps_streaming(pulsar_cluster):
    # With `lazy_load_tables`, a table is attached as a stand-in whose `startup`
    # does nothing. A Pulsar source feeding a materialized view must be loaded
    # eagerly, or its streaming task is never activated after the database is
    # reloaded, and nothing reads the source directly to materialize it.
    db = "test_lazy_pulsar"
    instance.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    instance.query(
        f"CREATE DATABASE {db} ENGINE = Atomic SETTINGS lazy_load_tables = 1"
    )
    try:
        instance.query(pulsar_table(f"{db}.pulsar_reader", "lazy_topic", "lazy_group"))
        instance.query(
            f"""
            CREATE TABLE {db}.view (key UInt64, value UInt64)
            ENGINE = MergeTree ORDER BY key
            """
        )
        instance.query(
            f"""
            CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT key, value FROM {db}.pulsar_reader
            """
        )

        def produce(message):
            # Publish from outside the server, so that nothing on the
            # ClickHouse side touches the source table.
            subprocess.check_call(
                [
                    "docker",
                    "exec",
                    pulsar_cluster.pulsar_docker_id,
                    "bin/pulsar-client",
                    "produce",
                    "lazy_topic",
                    "-s",
                    ";",
                    "-m",
                    message,
                ]
            )

        produce('{"key":1,"value":1}')
        # Delivery is at-least-once, so tolerate duplicate rows.
        wait_query_result("1\t1", f"SELECT DISTINCT key, value FROM {db}.view ORDER BY key")

        # Reloading the database is what a server restart does to its tables.
        instance.query(f"DETACH DATABASE {db}")
        instance.query(f"ATTACH DATABASE {db}")

        produce('{"key":2,"value":2}')
        wait_query_result(
            "1\t1\n2\t2", f"SELECT DISTINCT key, value FROM {db}.view ORDER BY key"
        )
        assert (
            instance.query(
                f"SELECT engine FROM system.tables WHERE database = '{db}' AND name = 'pulsar_reader'"
            ).strip()
            == "Pulsar"
        )
    finally:
        instance.query(f"DROP DATABASE IF EXISTS {db} SYNC")


def test_physical_columns_shadow_virtual_columns(pulsar_cluster):
    # Physical columns named like the virtual columns `_topic` and `_timestamp`
    # but with other types must take precedence over the virtual columns
    # instead of making every read fail with a column name conflict.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    for name, group, extra_settings in (
        ("test.pulsar_reader", "shadow_group", ""),
        ("test.pulsar_writer", "shadow_writer_group", WRITER_SETTINGS),
    ):
        instance.query(
            f"""
            CREATE TABLE {name} (key UInt64, _topic String, _timestamp DateTime)
            ENGINE = Pulsar
            SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                     pulsar_topic_list = 'shadow_topic',
                     pulsar_group_name = '{group}',
                     pulsar_format = 'JSONEachRow'{extra_settings}
            """
        )
    instance.query(
        """
        CREATE TABLE test.view (key UInt64, topic String, ts DateTime)
        ENGINE = MergeTree ORDER BY key
        """
    )
    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
        SELECT key, _topic AS topic, _timestamp AS ts FROM test.pulsar_reader
        """
    )
    instance.query(
        "INSERT INTO test.pulsar_writer SELECT 1, 'payload', toDateTime(1690000000)"
    )

    # Delivery is at-least-once, so tolerate duplicate rows.
    wait_query_result(
        "1\tpayload\t1690000000",
        "SELECT DISTINCT key, topic, toUnixTimestamp(ts) FROM test.view ORDER BY key",
    )


def test_repeated_reads_with_zero_wait_finish(pulsar_cluster):
    # Each branch of `UNION ALL` over the same table is a separate source. With a
    # single consumer, the first branch keeps it until the pipeline is destroyed,
    # so the other branch must not wait for a free consumer forever: with
    # `pulsar_max_wait_ms = 0` it does not wait at all and returns no rows.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(pulsar_table("test.pulsar_reader", "zero_wait_topic", "zero_wait_group"))

    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        result = instance.query_and_get_answer_with_error("SELECT * FROM test.pulsar_reader")
        if "CANNOT_CONNECT_PULSAR" not in result[1]:
            break
        time.sleep(1)

    result = instance.query(
        "SELECT key FROM test.pulsar_reader UNION ALL SELECT key FROM test.pulsar_reader",
        settings={"pulsar_max_wait_ms": 0, "max_threads": 1},
        timeout=60,
    )
    assert result.strip() == ""


def test_stream_error_mode_does_not_swallow_resource_errors(pulsar_cluster):
    # `pulsar_handle_error_mode = 'stream'` turns a message that cannot be parsed into
    # a row of default values with the error in `_error`. A valid message whose parsing
    # failed for a reason unrelated to it (here `MEMORY_LIMIT_EXCEEDED`) must fail the
    # query instead, so it stays unacknowledged and is redelivered.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    for table in ["test.pulsar_stream_reader", "test.pulsar_stream_writer"]:
        instance.query(f"DROP TABLE IF EXISTS {table} SYNC")
    instance.query(
        """
        CREATE TABLE test.pulsar_stream_reader (a Array(UInt256))
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                 pulsar_topic_list = 'stream_resource_error_topic',
                 pulsar_group_name = 'stream_resource_error_group',
                 pulsar_format = 'JSONEachRow',
                 pulsar_handle_error_mode = 'stream',
                 pulsar_commit_on_select = 1
        """
    )
    instance.query(
        f"""
        CREATE TABLE test.pulsar_stream_writer (data String)
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                 pulsar_topic_list = 'stream_resource_error_topic',
                 pulsar_group_name = 'stream_resource_error_writer_group',
                 pulsar_format = 'RawBLOB'{WRITER_SETTINGS}
        """
    )

    # The message is small (two bytes per element), while the parsed column takes
    # 32 bytes per element, so the memory limit is hit by the parser.
    num_elements = 200000
    instance.query(
        "INSERT INTO test.pulsar_stream_writer "
        f"""SELECT '{{"a":[' || arrayStringConcat(arrayMap(x -> '1', range({num_elements})), ',') || ']}}'"""
    )

    query = "SELECT length(a), _error FROM test.pulsar_stream_reader"
    deadline = time.monotonic() + 120
    failed = False
    while time.monotonic() < deadline and not failed:
        answer, error = instance.query_and_get_answer_with_error(
            query,
            settings={"max_memory_usage": 3000000, "max_untracked_memory": 0},
        )
        # The message must never come out as an error row of default values.
        assert answer.strip() == ""
        failed = "MEMORY_LIMIT_EXCEEDED" in error
        if not failed:
            time.sleep(0.2)
    assert failed, "The query with a low memory limit never failed on the message"

    # The message was not acknowledged, so it is redelivered intact.
    deadline = time.monotonic() + 240
    result = ""
    while time.monotonic() < deadline and not result.strip():
        result = instance.query(query)
        if not result.strip():
            time.sleep(1)
    assert TSV(result) == TSV(f"{num_elements}\t")

    for table in ["test.pulsar_stream_reader", "test.pulsar_stream_writer"]:
        instance.query(f"DROP TABLE {table} SYNC")


def test_stream_error_mode_uses_type_defaults(pulsar_cluster):
    # With `pulsar_handle_error_mode = 'stream'` a message that cannot be parsed becomes
    # a row of default values. The default of a column is the default of its type, not
    # the zero value of the column: an `Enum` without an element 0 gets its first
    # element, and not a value that reading the column would reject with
    # `UNKNOWN_ELEMENT_OF_ENUM`.
    suffix = uuid.uuid4().hex[:8]
    reader = f"test.pulsar_enum_reader_{suffix}"
    writer = f"test.pulsar_enum_writer_{suffix}"
    topic = f"stream_enum_default_topic_{suffix}"
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    try:
        instance.query(
            f"""
            CREATE TABLE {reader} (e Enum8('a' = 1, 'b' = 2), n UInt64)
            ENGINE = Pulsar
            SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                     pulsar_topic_list = '{topic}',
                     pulsar_group_name = 'stream_enum_default_group_{suffix}',
                     pulsar_format = 'JSONEachRow',
                     pulsar_handle_error_mode = 'stream',
                     pulsar_commit_on_select = 1
            """
        )
        instance.query(
            f"""
            CREATE TABLE {writer} (data String)
            ENGINE = Pulsar
            SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                     pulsar_topic_list = '{topic}',
                     pulsar_group_name = 'stream_enum_default_writer_group_{suffix}',
                     pulsar_format = 'RawBLOB'{WRITER_SETTINGS}
            """
        )
        instance.query(f"INSERT INTO {writer} VALUES ('not json')")

        query = f"SELECT e, n, _raw_message, _error != '' FROM {reader}"
        deadline = time.monotonic() + 120
        result = ""
        while time.monotonic() < deadline and not result.strip():
            result = instance.query(query)
            if not result.strip():
                time.sleep(1)
        assert TSV(result) == TSV("a\t0\tnot json\t1")
    finally:
        instance.query(f"DROP TABLE IF EXISTS {reader} SYNC")
        instance.query(f"DROP TABLE IF EXISTS {writer} SYNC")


# Publishes its arguments (after the topic) as one batch of a producer, in this order.
PRODUCE_BATCH_JAVA = """
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import java.util.concurrent.TimeUnit;

public class ProduceBatch {
    public static void main(String[] args) throws Exception {
        try (PulsarClient client = PulsarClient.builder().serviceUrl("pulsar://localhost:6650").build();
             Producer<byte[]> producer = client.newProducer().topic(args[0])
                 .enableBatching(true)
                 .batchingMaxMessages(args.length - 1)
                 .batchingMaxPublishDelay(1, TimeUnit.MINUTES)
                 .create()) {
            for (int i = 1; i < args.length; ++i)
                producer.sendAsync(args[i].getBytes());
            producer.flush();
        }
    }
}
"""


def test_read_ends_at_producer_batch_boundary(pulsar_cluster):
    # A producer may send several messages as one batch, and the broker takes an
    # acknowledgement only for a whole batch. So a read must not stop inside a batch:
    # the batch would stay unacknowledged after the read is committed, and closing
    # the consumer would bring back the messages that were already returned.
    #
    # The batch has a message without a payload in the middle, which the engine
    # skips, and every poll returns one message, so the skipped message makes a poll
    # of its own that returns nothing: the read must go on to the end of the batch.
    suffix = uuid.uuid4().hex[:8]
    reader = f"test.pulsar_batch_reader_{suffix}"
    topic = f"producer_batch_topic_{suffix}"
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    try:
        instance.query(
            pulsar_table(
                reader,
                topic,
                f"producer_batch_group_{suffix}",
                extra_settings=", pulsar_commit_on_select = 1, pulsar_poll_timeout_ms = 200"
                ", pulsar_poll_max_batch_size = 1",
            )
        )

        # The broker image has a JDK and the client libraries, and `java` runs a source file.
        subprocess.run(
            [
                "docker",
                "exec",
                "-i",
                pulsar_cluster.pulsar_docker_id,
                "bash",
                "-c",
                f"cat > /tmp/ProduceBatch_{suffix}.java"
                f" && java -cp '/pulsar/lib/*' /tmp/ProduceBatch_{suffix}.java"
                f""" {topic} '{{"key":1,"value":1}}' '' '{{"key":2,"value":2}}'""",
            ],
            input=PRODUCE_BATCH_JAVA.encode(),
            check=True,
        )

        # A direct SELECT returns one block per consumer. It must hold the whole batch.
        query = f"SELECT key, value FROM {reader} ORDER BY key"
        deadline = time.monotonic() + 120
        result = ""
        while time.monotonic() < deadline and not result.strip():
            result = instance.query(query)
        assert TSV(result) == TSV("1\t1\n2\t2")

        # Closing the consumer makes the broker deliver again whatever is not
        # acknowledged: nothing of the batch must come back.
        instance.query(f"DETACH TABLE {reader}")
        instance.query(f"ATTACH TABLE {reader}")
        assert instance.query(query) == ""
    finally:
        instance.query(f"DROP TABLE IF EXISTS {reader} SYNC")


def test_repeated_broker_identity_setting_rejected(pulsar_cluster):
    # The last occurrence of a repeated setting wins, while the value unfolded from
    # the {database}/{table} macros replaces the first one in the stored definition.
    # The stored definition would keep the macros, and a renamed table would switch
    # to another topic or subscription on the next load, so this is rejected.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    for setting, value in [
        ("pulsar_topic_list", "{table}_repeated_topic"),
        ("pulsar_group_name", "{table}_repeated_group"),
    ]:
        error = instance.query_and_get_error(
            pulsar_table(
                "test.pulsar_reader",
                "repeated_setting_topic",
                "repeated_setting_group",
                extra_settings=f", {setting} = '{value}'",
            )
        )
        assert "BAD_ARGUMENTS" in error
        assert f"`{setting}` is specified 2 times" in error


LONG_POLL_SETTINGS = (
    ", pulsar_poll_timeout_ms = 600000, pulsar_flush_interval_ms = 600000"
    ", pulsar_poll_max_batch_size = 1"
)


def test_shutdown_interrupts_long_poll(pulsar_cluster):
    # The streaming task of an idle topic waits for messages for up to
    # `pulsar_poll_timeout_ms` (and no longer than `pulsar_flush_interval_ms`, so both
    # are long here). Shutting the table down must interrupt that wait instead of
    # waiting for it to time out.
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query("DROP TABLE IF EXISTS test.pulsar_long_poll SYNC")
    instance.query(
        pulsar_table(
            "test.pulsar_long_poll",
            "long_poll_topic",
            "long_poll_group",
            extra_settings=LONG_POLL_SETTINGS,
        )
    )
    instance.query(pulsar_table("test.pulsar_writer", "long_poll_topic", "long_poll_writer_group", extra_settings=WRITER_SETTINGS))
    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
        ENGINE = MergeTree ORDER BY key
        """
    )
    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
        SELECT key, value FROM test.pulsar_long_poll
        """
    )

    # A poll returns once the batch is full, so with a batch of one message the only
    # message of the topic is returned right away. The streaming task then polls again
    # and stays there: the block is not full and there is nothing more to receive.
    instance.query("INSERT INTO test.pulsar_writer VALUES (1, 1)")
    instance.wait_for_log_line(
        r"Storage Pulsar\(pulsar_long_poll\).*Polled messages: 1",
        timeout=120,
    )

    instance.query("DETACH TABLE test.pulsar_long_poll SYNC", timeout=60)
    instance.query("DROP TABLE test.consumer SYNC")
    instance.query("ATTACH TABLE test.pulsar_long_poll")
    instance.query("DROP TABLE test.pulsar_long_poll SYNC")


def test_view_drop_interrupts_long_poll(pulsar_cluster):
    # A streaming cycle keeps the views it inserts into in use until it ends, and on
    # an idle topic it waits for messages for up to `pulsar_poll_timeout_ms`. Dropping
    # the view must end that wait instead of waiting for it, and the message that the
    # cycle has already read must still reach the target table.
    #
    # The table, the topic and the subscriptions have names of their own in every run:
    # the wait below reads the server log, where a line left by an earlier run against
    # the same server would end it before this run's message is polled.
    suffix = uuid.uuid4().hex[:8]
    table = f"pulsar_view_drop_{suffix}"
    topic = f"view_drop_long_poll_topic_{suffix}"
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(
        pulsar_table(
            f"test.{table}",
            topic,
            f"view_drop_long_poll_group_{suffix}",
            extra_settings=LONG_POLL_SETTINGS,
        )
    )
    try:
        instance.query(
            pulsar_table(
                "test.pulsar_writer",
                topic,
                f"view_drop_long_poll_writer_group_{suffix}",
                extra_settings=WRITER_SETTINGS,
            )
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

        # As in the test above: the only message is returned right away, and the cycle
        # then waits for the next one, which never comes.
        instance.query("INSERT INTO test.pulsar_writer VALUES (1, 1)")
        instance.wait_for_log_line(
            rf"Storage Pulsar\({table}\).*Polled messages: 1",
            timeout=120,
        )

        instance.query("DROP TABLE test.consumer SYNC", timeout=60)

        # The cycle ended by writing what it had read: a synchronous `DROP` returns only
        # after the cycle has stopped using the view.
        assert instance.query("SELECT key, value FROM test.view") == "1\t1\n"
    finally:
        # Shutting the table down ends a cycle that is still waiting, so a failure
        # here does not leave the other tables of the test in use.
        instance.query(f"DROP TABLE IF EXISTS test.{table} SYNC")


def test_view_replaced_during_long_poll(pulsar_cluster):
    # A view that is dropped and created again at once has the same name before and
    # after, but the streaming cycle that is waiting for messages still inserts into
    # the dropped one. The cycle has to notice that and end, writing what it has read,
    # so that the next cycle uses the new view.
    suffix = uuid.uuid4().hex[:8]
    table = f"pulsar_view_replace_{suffix}"
    topic = f"view_replace_long_poll_topic_{suffix}"
    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(
        pulsar_table(
            f"test.{table}",
            topic,
            f"view_replace_long_poll_group_{suffix}",
            extra_settings=LONG_POLL_SETTINGS,
        )
    )
    try:
        instance.query(
            pulsar_table(
                "test.pulsar_writer",
                topic,
                f"view_replace_long_poll_writer_group_{suffix}",
                extra_settings=WRITER_SETTINGS,
            )
        )
        for target in ["test.view", "test.view_replaced"]:
            instance.query(
                f"CREATE TABLE {target} (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key"
            )
        instance.query(
            f"""
            CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT key, value FROM test.{table}
            """
        )

        # The cycle reads the only message and waits for the next one.
        instance.query("INSERT INTO test.pulsar_writer VALUES (1, 1)")
        instance.wait_for_log_line(
            rf"Storage Pulsar\({table}\).*Polled messages: 1",
            timeout=120,
        )

        # Both statements are sent together, so the set of the view names is the same
        # the next time the cycle looks at it.
        instance.query(
            f"""
            DROP TABLE test.consumer;
            CREATE MATERIALIZED VIEW test.consumer TO test.view_replaced AS
            SELECT key, value FROM test.{table};
            """
        )

        # The cycle of the dropped view ends and writes the message it has read.
        wait_query_result("1\t1", "SELECT key, value FROM test.view", timeout=60)

        # The next cycle uses the new view: it reads the second message and waits again,
        # and dropping the view makes it write what it has read.
        instance.query("INSERT INTO test.pulsar_writer VALUES (2, 2)")
        instance.wait_for_log_line(
            rf"Storage Pulsar\({table}\).*Polled messages: 1",
            timeout=120,
            repetitions=2,
        )
        instance.query("DROP TABLE test.consumer SYNC", timeout=60)
        assert instance.query("SELECT key, value FROM test.view_replaced") == "2\t2\n"
        assert instance.query("SELECT key, value FROM test.view") == "1\t1\n"
    finally:
        # Shutting the table down ends a cycle that is still waiting, so a failure
        # here does not leave the other tables of the test in use.
        instance.query(f"DROP TABLE IF EXISTS test.{table} SYNC")
        instance.query("DROP TABLE IF EXISTS test.view_replaced SYNC")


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


def test_pulsar_sql_security_definer_format_schema_query(pulsar_cluster):
    # The background consumer runs the schema query of `format_schema_source = 'query'` as the definer of the table.
    suffix = uuid.uuid4().hex[:8]
    topic = f"sql_security_definer_topic_{suffix}"
    user = f"pulsar_sql_security_reader_{suffix}"
    # The schema is cached on disk by the hash of the schema query, so the query has to be unique per run.
    message = f"M_{suffix}"
    schema = f'syntax = "proto3"; message {message} {{ int64 id = 1; string name = 2; }}'
    schema_query = f"SELECT schema FROM test.pb_schemas WHERE name = ''{message}''"
    log = "/var/log/clickhouse-server/clickhouse-server.log"

    def table(name, group, schema_settings):
        return f"""
            CREATE TABLE {name} (id Int64, name String) ENGINE = Pulsar
            SETTINGS pulsar_service_url = 'pulsar://pulsar1:6650',
                     pulsar_topic_list = '{topic}',
                     pulsar_group_name = '{group}',
                     pulsar_format = 'ProtobufSingle',
                     pulsar_flush_interval_ms = 1000,
                     format_schema_message_name = '{message}',
                     {schema_settings}
        """

    instance.query("CREATE DATABASE IF NOT EXISTS test")
    instance.query(f"DROP USER IF EXISTS {user}")
    instance.query(
        f"""
        CREATE USER {user};
        CREATE TABLE test.pb_schemas (name String, schema String) ENGINE = MergeTree ORDER BY name;
        INSERT INTO test.pb_schemas VALUES ('{message}', '{schema}');
        GRANT SELECT ON test.pb_schemas TO {user};
        """
    )
    try:
        instance.query(
            table("test.pulsar_writer", f"writer_{suffix}", f"format_schema_source = 'string', format_schema = '{schema}'")
            + WRITER_SETTINGS
        )
        instance.query(
            table("test.pulsar_reader", f"reader_{suffix}", f"format_schema_source = 'query', format_schema = '{schema_query}'")
        )
        instance.query("CREATE TABLE test.view (id Int64, name String) ENGINE = MergeTree ORDER BY id")
        offset = int(instance.exec_in_container(["bash", "-c", f"wc -l < {log}"]).strip())
        instance.query("CREATE MATERIALIZED VIEW test.consumer TO test.view AS SELECT id, name FROM test.pulsar_reader")
        instance.query("INSERT INTO test.pulsar_writer SELECT number, toString(number) FROM numbers(10)")

        deadline = time.monotonic() + 120
        refused = f"tail -n +{offset + 1} {log} | grep -c 'can only be executed on behalf of a user' || true"
        while int(instance.exec_in_container(["bash", "-c", refused]).strip() or 0) == 0:
            assert time.monotonic() < deadline, "the consumer did not refuse the schema query"
            time.sleep(0.5)
        assert instance.query("SELECT count() FROM test.view") == "0\n"

        instance.query(f"ALTER TABLE test.pulsar_reader MODIFY SQL SECURITY DEFINER DEFINER = {user}")
        instance.query("INSERT INTO test.pulsar_writer SELECT number, toString(number) FROM numbers(100, 10)")
        wait_query_result(
            "\n".join(f"{i}\t{i}" for i in range(100, 110)),
            "SELECT DISTINCT id, name FROM test.view WHERE id >= 100 ORDER BY id",
        )
    finally:
        instance.query("DROP TABLE IF EXISTS test.consumer SYNC")
        instance.query("DROP TABLE IF EXISTS test.pulsar_reader SYNC")
        instance.query("DROP TABLE IF EXISTS test.pb_schemas SYNC")
        instance.query(f"DROP USER IF EXISTS {user}")
