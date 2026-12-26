import pytest

import helpers.keeper_utils as keeper_utils
from helpers.cluster import CLICKHOUSE_LOG_FILE, ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node", main_configs=["configs/keeper.xml"], stay_alive=True
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        keeper_utils.wait_nodes(cluster, [node])
        yield cluster
    finally:
        cluster.shutdown()


def test_http_four_letter_command_finishes_before_keeper_shutdown(started_cluster):
    keeper_utils.wait_nodes(cluster, [node])

    # The command sleeps 20 s, so it outlives the 1 s `shutdown_wait_unfinished`.
    node.query("SYSTEM ENABLE FAILPOINT keeper_http_four_letter_command_delay")

    clickhouse_pid = node.get_process_pid("clickhouse server")
    assert clickhouse_pid is not None

    # One shell sends the request and the signal: a `docker exec` can take longer to start than the command runs.
    # Both log lines must appear while the request is running. Prints how long the connection lived.
    script = f"""
        wait_for_log() {{
            while kill -0 $request && ! grep -aq "$1" {CLICKHOUSE_LOG_FILE}; do sleep 0.1; done
            kill -0 $request || {{ echo "The request ended before the log line: $1" >&2; exit 1; }}
        }}
        curl -s -o /dev/null -w '%{{time_total}}' --max-time 60 'http://127.0.0.1:9182/api/v1/commands?command=rqld' &
        request=$!
        wait_for_log 'Received four letter command rqld'
        kill -TERM {clickhouse_pid}
        # The count includes connections to the other servers started before the tables, e.g. interserver HTTP.
        wait_for_log 'Closed all non-Keeper-TCP listening sockets. Waiting for [0-9]* outstanding connections.'
        wait
    """
    try:
        connection_time = float(
            node.exec_in_container(["bash", "-c", script], user="root")
        )

        # The Keeper teardown waits for the command, and the server exits only after that.
        # Not 20: curl and the sleep in the server use different clocks.
        assert (
            connection_time >= 18
        ), f"The connection was closed after {connection_time} s"

        node.wait_start_failed(60)
        assert not node.contains_in_log("########################################")
    finally:
        if node.get_process_pid("clickhouse server") is not None:
            node.stop_clickhouse(kill=True)
        node.start_clickhouse()
