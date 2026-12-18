import threading
import time

import pytest

from helpers.cluster import ClickHouseCluster


cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/config.xml"],
    stay_alive=True,
)

OVERRIDE_CONFIG_PATH = "/etc/clickhouse-server/config.d/memory_pressure_override.xml"


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield
    finally:
        cluster.shutdown()


def set_threshold_ratio(ratio_str):
    xml = (
        "<clickhouse>"
        f"<memory_worker_cancel_queries_threshold_ratio>{ratio_str}</memory_worker_cancel_queries_threshold_ratio>"
        "</clickhouse>\n"
    )
    node.replace_config(OVERRIDE_CONFIG_PATH, xml)
    node.query("SYSTEM RELOAD CONFIG")


def get_setting_row():
    out = node.query(
        "SELECT value, changeable_without_restart FROM system.server_settings "
        "WHERE name = 'memory_worker_cancel_queries_threshold_ratio'"
    ).strip()
    value, changeable = out.split("\t")
    return float(value), changeable


def get_cancelled_queries_event():
    out = node.query(
        "SELECT coalesce(sum(value), 0) FROM system.events "
        "WHERE event = 'MemoryPressureCancelledQueries'"
    ).strip()
    return int(out)


def test_hot_reload_and_validation():
    value, changeable = get_setting_row()
    assert value == 0.0
    assert changeable == "Yes"

    # Reject out-of-range values before mutating the live setting.
    for bad in ("1.5", "-0.1"):
        xml = (
            "<clickhouse>"
            f"<memory_worker_cancel_queries_threshold_ratio>{bad}</memory_worker_cancel_queries_threshold_ratio>"
            "</clickhouse>\n"
        )
        node.replace_config(OVERRIDE_CONFIG_PATH, xml)
        err = node.query_and_get_error("SYSTEM RELOAD CONFIG")
        assert "BAD_ARGUMENTS" in err, err
        cur_val, _ = get_setting_row()
        assert cur_val == 0.0

    try:
        set_threshold_ratio("0.75")
        cur_val, _ = get_setting_row()
        assert cur_val == pytest.approx(0.75)
        node.wait_for_log_line(
            r"Enabled proactive memory pressure query cancellation.*threshold ratio: 0\.75"
        )

        set_threshold_ratio("0.85")
        cur_val, _ = get_setting_row()
        assert cur_val == pytest.approx(0.85)
        node.wait_for_log_line(
            "Updated memory pressure query cancellation threshold ratio from 0.75 to 0.85"
        )
    finally:
        set_threshold_ratio("0.0")
        cur_val, _ = get_setting_row()
        assert cur_val == 0.0
        node.wait_for_log_line("Disabled proactive memory pressure query cancellation")


def test_proactive_cancellation_spares_small_queries():
    hard_limit = int(
        node.query(
            "SELECT value FROM system.server_settings WHERE name = 'max_server_memory_usage'"
        ).strip()
    )
    assert hard_limit > 0

    idle_rss = int(
        node.query(
            "SELECT value FROM system.asynchronous_metrics WHERE name = 'MemoryResident'"
        ).strip()
    )
    # Place the trigger comfortably above idle RSS (including under sanitizers) and well below
    # the server hard limit so `MemoryPressureKiller` acts before `total_memory_tracker` rejects
    # innocent small queries.
    ratio = max(0.45, min(0.75, (idle_rss + 300 * 1024 * 1024) / float(hard_limit)))

    events_before = get_cancelled_queries_event()
    set_threshold_ratio(f"{ratio:.2f}")

    try:
        stop_flag = threading.Event()
        small_ok = 0
        small_errors = []
        heavy_errors = []

        def run_small_queries():
            nonlocal small_ok
            while not stop_flag.is_set():
                try:
                    res = node.query("SELECT sum(number) FROM numbers(50000)").strip()
                    assert res == "1249975000"
                    small_ok += 1
                except Exception as e:
                    small_errors.append(str(e))
                time.sleep(0.02)

        def run_heavy_query():
            err = node.query_and_get_error(
                "SELECT length(groupArray(repeat('x', 500))) FROM numbers(10000000) "
                "SETTINGS max_memory_usage = 0, max_rows_to_read = 0"
            )
            heavy_errors.append(err)

        small_threads = [threading.Thread(target=run_small_queries) for _ in range(2)]
        for t in small_threads:
            t.start()

        try:
            heavy_thread = threading.Thread(target=run_heavy_query)
            heavy_thread.start()
            heavy_thread.join(timeout=60)
            assert not heavy_thread.is_alive(), "Heavy query did not terminate in time"
        finally:
            stop_flag.set()
            for t in small_threads:
                t.join(timeout=10)

        assert len(heavy_errors) == 1
        assert "MEMORY_LIMIT_EXCEEDED" in heavy_errors[0], heavy_errors[0]
        assert small_ok > 0, "Expected concurrent small queries to run"
        assert not small_errors, f"Small queries must be spared, got errors: {small_errors}"

        events_after = get_cancelled_queries_event()
        assert events_after > events_before, (
            f"Expected MemoryPressureCancelledQueries to increment ({events_before} -> {events_after})"
        )
        node.wait_for_log_line("Memory pressure detected")
    finally:
        set_threshold_ratio("0.0")
