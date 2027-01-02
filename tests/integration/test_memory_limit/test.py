#!/usr/bin/env python3
import time
import uuid
from multiprocessing.dummy import Pool

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import wait_condition

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=[
        "configs/async_metrics_no.xml",
    ],
    user_configs=[
        "configs/disable_max_bytes_ratio_before_external_group_by.xml",
    ],
    mem_limit="4g",
)

# Between 3 and 4 GiB of memory, where the server keeps the freed pages briefly.
node_low_memory = cluster.add_instance("node_low_memory", mem_limit="3500m")


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_multiple_queries():
    if node.is_built_with_sanitizer():
        return

    p = Pool(15)

    def run_query(node):
        try:
            node.query("SELECT * FROM system.numbers GROUP BY number")
        except Exception as ex:
            print("Exception", ex)
            raise ex
        try:
            node.query("SYSTEM FLUSH LOGS")
        except Exception as ex:
            print("Exception", ex)
            raise ex

    tasks = []
    for i in range(30):
        tasks.append(p.apply_async(run_query, (node,)))
        time.sleep(i * 0.1)

    for task in tasks:
        try:
            task.get()
        except Exception as ex:
            print("Exception", ex)

    # test that we didn't kill the server; freed pages of a query that died at the
    # limit stay resident until jemalloc purges them, refusing new connections
    node.query_with_retry("SELECT 1")


def test_low_memory_system_keeps_freed_pages_for_a_single_query():
    if node_low_memory.is_built_with_sanitizer():
        pytest.skip("Sanitizer builds do not use jemalloc")
    if (
        node_low_memory.query(
            "SELECT value FROM system.build_options WHERE name = 'USE_JEMALLOC'"
        ).strip()
        != "1"
    ):
        pytest.skip("Requires jemalloc")

    assert node_low_memory.contains_in_log("Low memory system detected")

    # Every block allocates and frees two buffers of about 512 KiB.
    churn = "SELECT sum(length(toString(number))) FROM numbers(50000000) SETTINGS max_threads = 1"

    alone_query_id = f"alone_{uuid.uuid4().hex}"
    node_low_memory.query(churn, query_id=alone_query_id)

    long_query_id = f"long_{uuid.uuid4().hex}"
    long_request = node_low_memory.get_query_request(
        "SELECT sleepEachRow(1) FROM numbers(600) SETTINGS max_block_size = 1",
        query_id=long_query_id,
    )
    wait_condition(
        lambda: node_low_memory.query(
            f"SELECT count() FROM system.processes WHERE query_id = '{long_query_id}'"
        ),
        lambda result: result.strip() == "1",
        max_attempts=300,
    )
    concurrent_query_id = f"concurrent_{uuid.uuid4().hex}"
    node_low_memory.query(churn, query_id=concurrent_query_id)
    node_low_memory.query(f"KILL QUERY WHERE query_id = '{long_query_id}' SYNC")
    long_request.get_error()

    node_low_memory.query("SYSTEM FLUSH LOGS query_log")
    rows = node_low_memory.query(
        "SELECT query_id, ProfileEvents['SoftPageFaults'] FROM system.query_log "
        f"WHERE type = 'QueryFinish' AND query_id IN ('{alone_query_id}', '{concurrent_query_id}')"
    )
    page_faults = dict(line.split("\t") for line in rows.splitlines())
    alone = int(page_faults[alone_query_id])
    concurrent = int(page_faults[concurrent_query_id])
    # Alone, the query reuses the pages it freed; with another query running, they are returned and faulted in again.
    assert (
        alone * 4 < concurrent
    ), f"soft page faults alone: {alone}, with another query running: {concurrent}"
