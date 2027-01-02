#!/usr/bin/env python3

import concurrent.futures
import time
import uuid

import pytest
import requests

import helpers.keeper_utils as keeper_utils
from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager

cluster = ClickHouseCluster(__file__)

# Disable `with_remote_database_disk` as the test does not use the default Keeper.
node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/enable_keeper1.xml"],
    stay_alive=True,
    with_remote_database_disk=False,
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/enable_keeper2.xml"],
    stay_alive=True,
    with_remote_database_disk=False,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def storage_url(node, path):
    return f"http://{node.ip_address}:9182/api/v1/storage{path}"


def run_command(node, command, timeout):
    return requests.get(
        f"http://{node.ip_address}:9182/api/v1/commands",
        params={"command": command},
        timeout=timeout,
    )


def get_last_log_idx(node):
    data = keeper_utils.send_4lw_cmd(cluster, node, cmd="lgif")
    info = dict(line.split("\t") for line in data.splitlines() if "\t" in line)
    return int(info["last_log_idx"])


def test_pending_requests_fail_on_session_expiry(started_cluster):
    # node2 has priority 0, so node1 is the leader.
    keeper_utils.wait_nodes(cluster, [node1, node2])

    prefix = "/" + uuid.uuid4().hex
    find_command = f"find_big_family '{prefix}'"

    response = requests.post(storage_url(node1, prefix), timeout=30)
    assert response.status_code == 201, response.text

    response = run_command(node1, find_command, timeout=30)
    assert response.status_code == 200, response.text
    assert prefix in response.json()["result"]

    with PartitionManager() as pm:
        pm.partition_instances(node1, node2)
        response = requests.get(storage_url(node1, prefix), timeout=30)
        assert response.status_code == 200, response.text
        last_log_idx = get_last_log_idx(node1)

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
            # The write cannot commit without node2, so the 5 s session expires while it is pending.
            write = executor.submit(
                requests.post, storage_url(node1, prefix + "/child"), timeout=20
            )
            # Wait until the write is in the leader's log, so the command's reads are queued behind it.
            deadline = time.monotonic() + 3
            while get_last_log_idx(node1) <= last_log_idx:
                assert (
                    time.monotonic() < deadline
                ), "The write is not in the leader's log"
                time.sleep(0.05)
            find = executor.submit(run_command, node1, find_command, 20)
            write_response = write.result()
            find_response = find.result()

    assert write_response.status_code == 500, write_response.text
    assert "Connection loss" in write_response.text
    assert find_response.status_code == 200, find_response.text
    assert "Connection loss" in find_response.json()["result"]

    # The write was in the leader's log, so it commits after the partition heals.
    keeper_utils.wait_nodes(cluster, [node1, node2])
    response = requests.get(storage_url(node1, prefix + "/child"), timeout=30)
    assert response.status_code == 200, response.text


def test_queued_requests_are_not_executed_after_timeout(started_cluster):
    keeper_utils.wait_nodes(cluster, [node1, node2])

    prefix = "/" + uuid.uuid4().hex
    response = requests.post(storage_url(node2, prefix), timeout=30)
    assert response.status_code == 201, response.text

    with PartitionManager() as pm:
        pm.partition_instances(node1, node2)
        # This write is sent to the leader. After it fails, node2 keeps new requests in its queue.
        response = requests.post(storage_url(node2, prefix + "/sent"), timeout=60)
        assert response.status_code == 500, response.text
        assert "Connection loss" in response.text

        # The first of these writes to time out (30 s) finalizes the session of both.
        urls = [storage_url(node2, f"{prefix}/queued{i}") for i in range(2)]
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
            responses = list(
                executor.map(lambda url: requests.post(url, timeout=60), urls)
            )
        assert [response.status_code for response in responses] == [500, 500]
        assert any("Operation timeout" in response.text for response in responses)

    # node2 takes this write from the same queue after the ones above.
    keeper_utils.wait_nodes(cluster, [node1, node2])
    response = requests.post(storage_url(node2, prefix + "/last"), timeout=60)
    assert response.status_code == 201, response.text
    for url in urls:
        assert requests.get(url, timeout=30).status_code == 404
