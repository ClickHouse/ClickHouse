import os

import pytest

from helpers.cluster import ClickHouseCluster

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

cluster = ClickHouseCluster(__file__)
# The geo files are missing at startup.
instance = cluster.add_instance("instance", main_configs=["configs/geo.xml"])
instance_fast_start = cluster.add_instance(
    "instance_fast_start", main_configs=["configs/geo_fast_start.xml"]
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_start_reload_loads_embedded_dictionaries_skipped_while_stopped(started_cluster):
    # The embedded dictionaries are loaded lazily and are still unused: neither STOP nor START loads them.
    instance.query("SYSTEM STOP RELOAD DICTIONARIES")
    instance.query("SYSTEM START RELOAD DICTIONARIES")
    assert not instance.contains_in_log("EmbeddedDictionaries")

    # The first use loads them; it fails without the geo files, so they keep retrying with a growing delay.
    assert "Embedded dictionaries were not loaded" in instance.query_and_get_error(
        "SELECT regionToCountry(toUInt32(3))"
    )
    # A failed retry of the reloading thread updates its fast start state, which the load on START reads from
    # another thread: under TSan this checks that the two accesses are synchronized.
    instance.wait_for_log_line("Loading dictionaries.", timeout=60, repetitions=2)

    instance.query("SYSTEM STOP RELOAD DICTIONARIES")
    instance.exec_in_container(["mkdir", "-p", "/etc/clickhouse-server/geo"])
    for name in ["regions_hierarchy.txt", "regions_names_en.txt"]:
        instance.copy_file_to_container(
            os.path.join(SCRIPT_DIR, "geo", name), f"/etc/clickhouse-server/geo/{name}"
        )

    # Several retries are skipped while reloads are stopped.
    instance.wait_for_log_line(
        "Loading of embedded dictionaries is stopped", timeout=60, repetitions=2
    )
    assert "Embedded dictionaries were not loaded" in instance.query_and_get_error(
        "SELECT regionToCountry(toUInt32(3))"
    )

    # START loads them at once instead of at the next retry, which can be up to
    # `builtin_dictionaries_reload_interval` away.
    instance.query("SYSTEM START RELOAD DICTIONARIES")
    assert instance.query("SELECT regionToCountry(toUInt32(3))") == "2\n"


def test_start_reload_keeps_forced_reload_of_embedded_dictionaries(started_cluster):
    geo_dir = "/etc/clickhouse-server/geo_fast_start"
    instance_fast_start.exec_in_container(["mkdir", "-p", geo_dir])
    instance_fast_start.copy_file_to_container(
        os.path.join(SCRIPT_DIR, "geo", "regions_hierarchy.txt"),
        f"{geo_dir}/regions_hierarchy.txt",
    )
    # The region names fail to load on every attempt, so the embedded dictionaries stay in their fast start stage,
    # in which a load that is not forced skips the regions hierarchy once it is loaded.
    instance_fast_start.exec_in_container(
        [
            "bash",
            "-c",
            f"printf '15000001\\tToo large\\n' > {geo_dir}/regions_names_en.txt",
        ]
    )
    assert instance_fast_start.query("SELECT regionToCountry(toUInt32(3))") == "2\n"

    instance_fast_start.query("SYSTEM STOP RELOAD DICTIONARIES")
    # Region 3 moves to the new country 4.
    instance_fast_start.exec_in_container(
        [
            "bash",
            "-c",
            f"printf '1\\t0\\t0\\t7000000000\\n2\\t1\\t3\\t330000000\\n4\\t1\\t3\\t1000000\\n3\\t4\\t4\\t5700000\\n'"
            f" > {geo_dir}/regions_hierarchy.txt",
        ]
    )
    assert "UNFINISHED" in instance_fast_start.query_and_get_error(
        "SYSTEM RELOAD EMBEDDED DICTIONARIES"
    )
    assert instance_fast_start.query("SELECT regionToCountry(toUInt32(3))") == "2\n"

    # START replays the blocked reload as forced, so it reloads the regions hierarchy.
    instance_fast_start.query("SYSTEM START RELOAD DICTIONARIES")
    assert instance_fast_start.query("SELECT regionToCountry(toUInt32(3))") == "4\n"
