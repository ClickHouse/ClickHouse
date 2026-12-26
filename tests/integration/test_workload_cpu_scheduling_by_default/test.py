import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", main_configs=["configs/cpu_slots.xml"])

OVERRIDES = "/etc/clickhouse-server/config.d/zz_overrides.xml"
SCHEDULER_SETTINGS = "'workloads_respect_server_cpu_limit', 'implicit_default_workload'"


def reload_config(**server_settings):
    xml = "".join(f"<{name}>{value}</{name}>" for name, value in server_settings.items())
    node.replace_config(OVERRIDES, f"<clickhouse>{xml}</clickhouse>")
    node.query("SYSTEM RELOAD CONFIG")


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def restore_defaults():
    yield
    reload_config()
    node.query("DROP RESOURCE IF EXISTS cpu")
    node.query("DROP RESOURCE IF EXISTS query")
    node.query("DROP RESOURCE IF EXISTS memory")


def get_profile_events(events, settings):
    query_id = f"query_{uuid.uuid4()}"
    node.query(
        f"SELECT sum(number) FROM numbers_mt(1000000) SETTINGS max_threads = 4, use_concurrency_control = 1{settings}",
        query_id=query_id,
    )
    node.query("SYSTEM FLUSH LOGS query_log")
    columns = ", ".join(f"ProfileEvents['{event}']" for event in events)
    row = node.query(
        f"SELECT {columns} FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
    )
    return tuple(int(value) for value in row.split())


def get_slots(settings=""):
    """The CPU slots that a query takes: (limited, not competing for the limit)."""
    return get_profile_events(
        ["ConcurrencyControlSlotsAcquired", "ConcurrencyControlSlotsAcquiredNonCompeting"],
        settings,
    )


def get_memory_reservations():
    return get_profile_events(
        ["MemoryReservationIncreases"], ", reserve_memory = '128Mi'"
    )[0]


def get_scheduler_settings():
    return node.query(
        f"SELECT name, value FROM system.server_settings WHERE name IN ({SCHEDULER_SETTINGS}) ORDER BY name"
    )


def get_implicit_entities():
    return node.query(
        """
        SELECT name FROM
        (
            SELECT name FROM system.resources WHERE name = '__server_cpu__' AND source = 'implicit'
            UNION ALL
            SELECT name FROM system.workloads WHERE name = 'default' AND source = 'implicit'
        )
        ORDER BY name
        """
    )


def get_cpu_limit(resource):
    return node.query(
        f"SELECT max_requests FROM system.scheduler WHERE resource = '{resource}' AND type = 'inflight_limit'"
    )


def check_scheduled_by_workloads():
    assert (
        get_scheduler_settings()
        == "implicit_default_workload\t1\nworkloads_respect_server_cpu_limit\t1\n"
    )
    assert get_implicit_entities() == "__server_cpu__\ndefault\n"
    assert get_cpu_limit("__server_cpu__") == "6\n"
    acquired, noncompeting = get_slots()
    assert acquired > 0
    assert noncompeting == 0


def test_enabled_by_default():
    assert (
        node.query(
            f"SELECT DISTINCT default, changed FROM system.server_settings WHERE name IN ({SCHEDULER_SETTINGS})"
        )
        == "1\t0\n"
    )
    check_scheduled_by_workloads()


def test_return_to_concurrency_control_without_restart():
    # The first setting is enough for that if the server has no CPU resource of its own.
    reload_config(workloads_respect_server_cpu_limit="false")
    assert get_implicit_entities() == "default\n"
    assert get_slots()[1] == 1

    reload_config(
        workloads_respect_server_cpu_limit="false", implicit_default_workload="false"
    )
    assert (
        get_scheduler_settings()
        == "implicit_default_workload\t0\nworkloads_respect_server_cpu_limit\t0\n"
    )
    assert get_implicit_entities() == ""
    assert get_slots()[1] == 1

    reload_config()
    check_scheduled_by_workloads()


def test_own_cpu_resource_without_default_workload():
    node.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)")

    acquired, noncompeting = get_slots()
    assert acquired > 0
    assert noncompeting == 0
    assert get_cpu_limit("cpu") == "6\n"

    # Without the `default` workload, the query is not limited at all.
    reload_config(implicit_default_workload="false")
    assert get_slots() == (0, 0)


def test_strict_resource_access():
    node.query("CREATE RESOURCE query (QUERY)")

    reload_config(throw_on_unknown_workload="true")
    assert node.query("SELECT 1") == "1\n"

    reload_config(throw_on_unknown_workload="true", implicit_default_workload="false")
    assert "RESOURCE_ACCESS_DENIED" in node.query_and_get_error("SELECT 1")


def test_own_memory_resource_without_default_workload():
    node.query("CREATE RESOURCE memory (MEMORY RESERVATION)")
    assert get_memory_reservations() > 0

    reload_config(implicit_default_workload="false")
    assert get_memory_reservations() == 0


def test_unknown_workload():
    assert get_slots(", workload = 'unknown'") == (0, 0)

    reload_config(throw_on_unknown_workload="true")
    error = node.query_and_get_error(
        "SELECT sum(number) FROM numbers_mt(1000000) SETTINGS max_threads = 4, workload = 'unknown'"
    )
    assert "Could not access resource '__server_cpu__'" in error
    assert "RESOURCE_ACCESS_DENIED" in error
