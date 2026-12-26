import logging
import re
import subprocess
import time
from contextlib import contextmanager

import pika
import pytest

from helpers.test_tools import TSV

DEFAULT_TIMEOUT_SEC = 60
RABBITMQCTL_TIMEOUT_SEC = 60


def poll_direct_select_result(
    instance, query, is_result_complete, timeout, ignore_error=True, sleep_time=0.05
):
    result = ""
    rows = 0
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        # Direct SELECT from RabbitMQ consumes rows, so accumulate all returned batches.
        batch = instance.query(query, ignore_error=ignore_error)
        result += batch
        if is_result_complete(result):
            return result

        new_rows = sum(1 for line in batch.splitlines() if line.strip())
        if new_rows:
            rows += new_rows
            deadline = time.monotonic() + timeout
        logging.debug(f"Collected rows: {rows}. Now {time.monotonic()}, deadline {deadline}")
        time.sleep(sleep_time)

    pytest.fail(
        f"Time limit of {timeout} seconds reached without RabbitMQ consumption progress. "
        "The result did not match the expected value."
    )


def rabbitmqctl(cluster, *args):
    # Docker occasionally starts a rabbitmqctl call tens of seconds late, and a started call occasionally never
    # returns, so give up on it after a minute and run it again.
    for attempt in range(3):
        try:
            return cluster.exec_in_container(
                cluster.rabbitmq_docker_id,
                ["env", f"RABBITMQ_ERLANG_COOKIE={cluster.rabbitmq_cookie}", "rabbitmqctl", *args],
                timeout=RABBITMQCTL_TIMEOUT_SEC,
            )
        except Exception as e:
            if attempt == 2 or not isinstance(e.__cause__, subprocess.TimeoutExpired):
                raise
            logging.warning(f"rabbitmqctl {' '.join(args)} did not return within {RABBITMQCTL_TIMEOUT_SEC} s, running it again")


@contextmanager
def broker_heartbeat(cluster, seconds):
    """The heartbeat timeout that the broker proposes to the connections opened meanwhile."""
    previous = rabbitmqctl(cluster, "eval", "application:get_env(rabbit, heartbeat).").strip()
    match = re.fullmatch(r"\{ok,(\d+)\}", previous)
    assert match, f"unexpected heartbeat setting of the broker: {previous}"
    rabbitmqctl(cluster, "eval", f"application:set_env(rabbit, heartbeat, {seconds}).")
    try:
        yield
    finally:
        rabbitmqctl(cluster, "eval", f"application:set_env(rabbit, heartbeat, {match.group(1)}).")


def rabbitmq_connections(cluster, vhost):
    """The negotiated heartbeat timeout of every connection in the vhost, by connection name."""
    connections = {}
    # The name, which contains spaces, is the last column.
    for line in rabbitmqctl(cluster, "-q", "list_connections", "vhost", "timeout", "name").splitlines():
        row = line.split(None, 2)
        if len(row) == 3 and row[0] == vhost:
            connections[row[2]] = int(row[1])
    return connections


def rabbitmq_queue_messages(cluster, vhost):
    """The ready and the unacknowledged messages of all queues in the vhost."""
    ready = unacknowledged = 0
    for line in rabbitmqctl(cluster, "-q", "list_queues", "-p", vhost, "name", "messages_ready", "messages_unacknowledged").splitlines():
        row = line.split()
        if len(row) == 3 and row[1].isdigit() and row[2].isdigit():
            ready += int(row[1])
            unacknowledged += int(row[2])
    return ready, unacknowledged


def _test_db_name(request):
    """Generate a unique database name from the test function name."""
    name = request.node.name
    return "db_" + re.sub(r'[\[\]\-]', '_', name)


def _test_unique(request):
    """Generate a unique prefix for exchange/queue names."""
    name = request.node.originalname or request.node.name
    return re.sub(r'[\[\]\-]', '_', name)


def rabbitmq_check_result(result, check=False, reference=None):
    if reference is None:
        reference = "\n".join([f"{i}\t{i}" for i in range(50)])
    if check:
        assert TSV(result) == TSV(reference)
    else:
        return TSV(result) == TSV(reference)


def poll_expected_result(node, expected, query, timeout=DEFAULT_TIMEOUT_SEC):
    # Fail only if consumption from RabbitMQ stalls, i.e. there is no progress for `timeout`
    # seconds. As long as the result keeps increasing, consumption is still in progress, so we
    # keep waiting regardless of how long the whole consumption takes. This matters for heavy
    # tests (e.g. consuming many large messages on a slow remote-disk configuration): a fixed
    # deadline would abandon a test that is still steadily consuming.
    deadline = time.monotonic() + timeout
    prev_result = 0
    result = None
    while time.monotonic() < deadline:
        result = int(node.query(query))
        if result == expected:
            break
        # Progress was made since the previous iteration: reset the no-progress deadline.
        if result > prev_result:
            deadline = time.monotonic() + timeout
        prev_result = result
        logging.debug(f"Result: {result} / {expected}. Now {time.monotonic()}, deadline {deadline}")
        time.sleep(1)
    else:
        pytest.fail(
            f"Time limit of {timeout} seconds reached without any RabbitMQ consumption. The result did not match the expected value."
        )
    return result


def _rabbitmq_connection(rabbitmq_cluster):
    credentials = pika.PlainCredentials("root", "clickhouse")
    return pika.BlockingConnection(
        pika.ConnectionParameters(rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials)
    )


def _prequeue(rabbitmq_cluster, queue, bodies):
    connection = _rabbitmq_connection(rabbitmq_cluster)
    channel = connection.channel()
    channel.queue_delete(queue=queue)  # Left over from an earlier run under the same name.
    channel.queue_declare(queue=queue, durable=True)
    for body in bodies:
        channel.basic_publish(exchange="", routing_key=queue, body=body)
    connection.close()


def select_until(node, query, done, settings=None):
    # A direct SELECT returns at once while nothing is delivered yet; each one runs the event loop for a while.
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        out, err = node.query_and_get_answer_with_error(
            query, settings={"stream_like_engine_allow_direct_select": 1, **(settings or {})}
        )
        if done(out, err):
            return
        time.sleep(0.05)
    pytest.fail(f"{query} did not return the expected result in {DEFAULT_TIMEOUT_SEC} s")
