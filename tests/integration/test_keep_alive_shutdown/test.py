import http.client
import time

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=["configs/keep_alive.xml"],
    stay_alive=True,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.mark.parametrize("port, path", [(9009, "/"), (8123, "/ping")])
def test_shutdown_with_idle_keep_alive_connection(started_cluster, port, path):
    # Both listeners must observe shutdown with the default poll interval.
    # Read the full response so the server is waiting for the next request.
    conn = http.client.HTTPConnection(node.ip_address, port, timeout=30)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        response.read()
        assert conn.sock is not None and not response.will_close
        if path == "/ping":
            assert response.status == 200

        node.query("SYSTEM SHUTDOWN")

        timeout = 20
        start_time = time.monotonic()
        while time.monotonic() - start_time < timeout:
            if node.get_process_pid("clickhouse") is None:
                break
            time.sleep(0.5)
        else:
            raise Exception("Server did not stop within timeout")
    finally:
        # Closing the connection lets a stalled server finish shutting down so the
        # instance can be restarted for cluster teardown.
        conn.close()
        node.start_clickhouse()
