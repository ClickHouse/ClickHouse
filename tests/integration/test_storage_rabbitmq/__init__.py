import logging
import re
import subprocess
import time
from contextlib import contextmanager

import pytest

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
