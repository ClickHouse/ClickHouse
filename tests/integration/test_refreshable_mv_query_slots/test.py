import threading
import time
import uuid
from contextlib import contextmanager

import pytest

from helpers.cluster import ClickHouseCluster


cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/query_slots.xml"],
    with_zookeeper=True,
    stay_alive=True,
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
)


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def cleanup():
    yield
    node.query("SYSTEM START VIEWS")
    node.query("DROP DATABASE IF EXISTS rmv_slots SYNC")
    node.query("DROP TABLE IF EXISTS mv SYNC")
    node.query("DROP TABLE IF EXISTS dep SYNC")
    node.query("DROP WORKLOAD IF EXISTS updated")
    node.query("DROP WORKLOAD IF EXISTS original")
    node.query("DROP WORKLOAD IF EXISTS all")
    node.query("DROP RESOURCE IF EXISTS query")
    node.query("DROP RESOURCE IF EXISTS memory")


def wait_query(instance, query, expected, timeout=30):
    deadline = time.monotonic() + timeout
    actual = None
    while time.monotonic() < deadline:
        actual = instance.query(query).strip()
        if actual == str(expected):
            return
        time.sleep(0.1)
    assert actual == str(expected), (query, actual, expected)


def metric(instance, name):
    return instance.query(
        f"SELECT value FROM system.metrics WHERE metric = '{name}'"
    ).strip()


def wait_metric(instance, name, value):
    wait_query(instance, f"SELECT value FROM system.metrics WHERE metric = '{name}'", value)


def wait_status(instance, status, database="default", view="mv"):
    wait_query(
        instance,
        f"SELECT status FROM system.view_refreshes WHERE database='{database}' AND view='{view}'",
        status,
    )


def create_workload(instance, max_waiting=10, query_resource=True):
    if query_resource:
        instance.query("CREATE RESOURCE query (QUERY)")
    instance.query(
        "CREATE WORKLOAD all SETTINGS max_concurrent_queries=1, "
        f"max_waiting_queries={max_waiting}"
    )


def create_view(instance, name="mv", workload="all"):
    instance.query(
        f"CREATE MATERIALIZED VIEW {name} REFRESH EVERY 1 YEAR "
        "SETTINGS refresh_retries=0 APPEND "
        "(workload String, x UInt64) ENGINE Memory EMPTY "
        "AS SELECT getSetting('workload') AS workload, toUInt64(1) AS x "
        f"SETTINGS workload='{workload}'",
        timeout=30,
    )


@contextmanager
def occupied_slot(instance, workload="all"):
    query_id = f"rmv-slot-blocker-{uuid.uuid4()}"
    errors = []

    def run():
        try:
            # One long-lived query: no release/reacquire gaps while asserting queued state.
            instance.query(
                "SELECT sum(number) FROM numbers(1000000000000) "
                f"SETTINGS workload='{workload}', max_threads=1",
                query_id=query_id,
            )
        except Exception as error:
            errors.append(str(error))

    thread = threading.Thread(target=run)
    thread.start()
    try:
        wait_metric(instance, "ConcurrentQueryAcquired", 1)
        assert thread.is_alive(), errors
        yield
    finally:
        instance.query(f"KILL QUERY WHERE query_id='{query_id}' SYNC")
        thread.join(timeout=30)
        assert not thread.is_alive()


def test_queued_refresh_does_not_occupy_a_worker():
    create_workload(node)
    create_view(node)
    with occupied_slot(node):
        node.query("SYSTEM REFRESH VIEW mv")
        wait_status(node, "WaitingForResource")
        assert metric(node, "ConcurrentQueryScheduled") == "1"
        assert node.query("SELECT count() FROM mv") == "0\n"
        assert node.query(
            "SELECT count() FROM system.background_schedule_pool "
            "WHERE table='mv' AND log_name='RefreshExec' AND executing"
        ) == "0\n"
    node.query("SYSTEM WAIT VIEW mv", timeout=30)
    assert node.query("SELECT workload, x FROM mv") == "all\t1\n"
    wait_metric(node, "ConcurrentQueryScheduled", 0)
    wait_metric(node, "ConcurrentQueryAcquired", 0)


def set_query_slot_to_refresh(enabled):
    old, new = ("false", "true") if enabled else ("true", "false")
    node.replace_in_config(
        "/etc/clickhouse-server/config.d/query_slots.xml",
        f"<use_query_slot_to_refresh_materialized_view>{old}<",
        f"<use_query_slot_to_refresh_materialized_view>{new}<",
    )
    node.query("SYSTEM RELOAD CONFIG")
    wait_query(
        node,
        "SELECT value FROM system.server_settings WHERE name='use_query_slot_to_refresh_materialized_view'",
        int(enabled),
    )


def test_setting_change_without_restart():
    create_workload(node)
    create_view(node)
    set_query_slot_to_refresh(False)
    try:
        with occupied_slot(node):
            node.query("SYSTEM REFRESH VIEW mv")
            node.query("SYSTEM WAIT VIEW mv", timeout=30)
            assert node.query("SELECT workload, x FROM mv") == "all\t1\n"
            assert metric(node, "ConcurrentQueryScheduled") == "0"
    finally:
        set_query_slot_to_refresh(True)
    with occupied_slot(node):
        node.query("SYSTEM REFRESH VIEW mv")
        wait_status(node, "WaitingForResource")
    node.query("SYSTEM WAIT VIEW mv", timeout=30)
    assert node.query("SELECT count() FROM mv") == "2\n"


def test_cancel_queued_refresh():
    create_workload(node)
    create_view(node)
    with occupied_slot(node):
        for action in ("SYSTEM STOP VIEW mv", "SYSTEM PAUSE VIEW mv"):
            node.query("SYSTEM REFRESH VIEW mv")
            wait_status(node, "WaitingForResource")
            node.query(action, timeout=30)
            wait_status(node, "Disabled")
            wait_metric(node, "ConcurrentQueryScheduled", 0)
            assert node.query("SELECT count() FROM mv") == "0\n"
            node.query("SYSTEM START VIEW mv")
        node.query("SYSTEM REFRESH VIEW mv")
        wait_status(node, "WaitingForResource")
        node.query("DROP TABLE mv SYNC", timeout=30)
        wait_metric(node, "ConcurrentQueryScheduled", 0)
        assert metric(node, "ConcurrentQueryAcquired") == "1"
    wait_metric(node, "ConcurrentQueryAcquired", 0)


def test_admission_timeout():
    create_workload(node)
    node.query(
        "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR "
        "SETTINGS refresh_retries=0 APPEND (x UInt64) ENGINE Memory EMPTY "
        "AS SELECT toUInt64(1) AS x "
        "SETTINGS workload='all', workload_admission_timeout_ms=200"
    )
    with occupied_slot(node):
        node.query("SYSTEM REFRESH VIEW mv")
        error = node.query_and_get_error("SYSTEM WAIT VIEW mv", timeout=30)
        assert "Timed out waiting to acquire a query slot" in error
        assert node.query("SELECT count() FROM mv") == "0\n"
        wait_metric(node, "ConcurrentQueryScheduled", 0)


def test_workload_change_while_queued_requires_new_admission():
    create_workload(node)
    node.query("CREATE WORKLOAD original IN all")
    node.query("CREATE WORKLOAD updated IN all")
    create_view(node, workload="original")
    with occupied_slot(node, workload="original"):
        node.query("SYSTEM REFRESH VIEW mv")
        wait_status(node, "WaitingForResource")
        node.query(
            "ALTER TABLE mv MODIFY QUERY SELECT getSetting('workload') AS workload, "
            "toUInt64(1) AS x SETTINGS workload='updated'"
        )
    error = node.query_and_get_error("SYSTEM WAIT VIEW mv", timeout=30)
    assert "Refresh workload changed" in error
    assert node.query("SELECT count() FROM mv") == "0\n"
    node.query("SYSTEM REFRESH VIEW mv")
    node.query("SYSTEM WAIT VIEW mv", timeout=30)
    assert node.query("SELECT workload FROM mv") == "updated\n"
    wait_metric(node, "ConcurrentQueryAcquired", 0)


def test_detach_clears_running_znode_without_session_expiry():
    create_workload(node, query_resource=False)
    node.query(
        "CREATE DATABASE rmv_slots "
        "ENGINE=Replicated('/test/rmv_query_slots/database', 's', 'r')"
    )
    create_view(node, "rmv_slots.mv")
    # Add the resource after the view, so that the replicated `CREATE` does not wait for a slot.
    node.query("CREATE RESOURCE query (QUERY)")
    keeper = cluster.get_kazoo_client("zoo1")
    detached = False
    try:
        with occupied_slot(node):
            view_uuid = node.query(
                "SELECT uuid FROM system.tables WHERE database='rmv_slots' AND name='mv'"
            ).strip()
            path = f"/test/rmv_query_slots/{view_uuid}"
            node.query("SYSTEM REFRESH VIEW rmv_slots.mv")
            wait_status(node, "WaitingForResource", database="rmv_slots")
            assert keeper.exists(path + "/running") is not None
            node.query("DETACH TABLE rmv_slots.mv PERMANENTLY SYNC", timeout=30)
            detached = True
            assert keeper.exists(path + "/running") is None
            assert b"refresh_running: 0" in keeper.get(path)[0]
            wait_metric(node, "ConcurrentQueryScheduled", 0)
            assert metric(node, "ConcurrentQueryAcquired") == "1"
    finally:
        try:
            if detached:
                node.query("ATTACH TABLE rmv_slots.mv")
                node.query("SYSTEM STOP VIEW rmv_slots.mv")
        finally:
            keeper.stop()
            keeper.close()


def test_cancel_queued_dependent_refresh_without_retries():
    create_workload(node)
    node.query(
        "CREATE MATERIALIZED VIEW dep REFRESH EVERY 1 YEAR APPEND "
        "(x UInt64) ENGINE Memory EMPTY AS SELECT toUInt64(1) AS x"
    )
    node.query(
        "CREATE MATERIALIZED VIEW mv REFRESH DEPENDS ON dep "
        "SETTINGS refresh_retries=0 APPEND (x UInt64) ENGINE Memory EMPTY "
        "AS SELECT toUInt64(1) AS x SETTINGS workload='all'"
    )
    with occupied_slot(node):
        node.query("SYSTEM REFRESH VIEW dep")
        node.query("SYSTEM WAIT VIEW dep", timeout=30)
        wait_status(node, "WaitingForResource")
        node.query("SYSTEM CANCEL VIEW mv")
        # The cancelled attempt consumed the dependency refresh, so no new attempt waits for the slot.
        wait_status(node, "WaitingForDependencies")
        wait_metric(node, "ConcurrentQueryScheduled", 0)
    wait_metric(node, "ConcurrentQueryAcquired", 0)
    assert node.query("SELECT count() FROM mv") == "0\n"


def test_refresh_does_not_take_memory_reservation():
    # The workload cannot admit `reserve_memory`: a query would fail admission, but a refresh does not reserve.
    node.query("CREATE WORKLOAD all SETTINGS max_memory='1K'")
    node.query(
        "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR "
        "SETTINGS refresh_retries=0 APPEND (x UInt64) ENGINE Memory EMPTY "
        "AS SELECT toUInt64(1) AS x "
        "SETTINGS workload='all', reserve_memory='1M', workload_admission_timeout_ms=200"
    )
    node.query("CREATE RESOURCE memory (MEMORY RESERVATION)")
    node.query("SYSTEM REFRESH VIEW mv")
    node.query("SYSTEM WAIT VIEW mv", timeout=30)
    assert node.query("SELECT x FROM mv") == "1\n"
    wait_metric(node, "MemoryReservationDemand", 0)
