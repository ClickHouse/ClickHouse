import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import wait_condition

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/jemalloc_flush_profile_interval.yaml"],
    stay_alive=True,
)

FLUSHED = "Flushed memory profile to .* after updating peak"


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def test_query_thread_does_not_write_profile(started_cluster):
    if node.is_built_with_sanitizer() or node.is_built_with_llvm_coverage():
        pytest.skip("Disabled for sanitizers and llvm coverage builds")

    # The profile is written only when the peak grows, and a repeated run does not raise the peak of the same server.
    node.restart_clickhouse()
    flushed_before = int(node.count_in_log(FLUSHED))

    query_id = "test_query_thread_does_not_write_profile"
    node.query(
        "SELECT length(groupArray(number)) FROM numbers(50000000)",
        settings={"max_threads": 1},
        query_id=query_id,
    )

    wait_condition(
        lambda: int(node.count_in_log(FLUSHED)),
        lambda flushed: flushed > flushed_before,
        max_attempts=60,
        delay=0.5,
    )
    assert node.grep_in_log(f"{{{query_id}}}.*{FLUSHED}") == ""
