import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)

# The server runs with `max_server_memory_usage` of 1.5 GB, which an ASan build
# fills up at startup already: the export of the system logs to the CI Logs
# cluster (see helpers/ci_logs_export.py) does not fit in.
node = cluster.add_instance(
    "node",
    main_configs=["configs/global_overcommit_tracker.xml"],
    user_configs=[
        "configs/users.xml",
    ],
    with_ci_logs_export=False,
    # The tasks run under the empty user, so the overcommit ratio of the user does not protect them:
    # https://github.com/ClickHouse/ClickHouse/issues/141894
    use_make_distributed_plan=False,
)


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


# Fills about 870 MB, then keeps reading and checks the server limit after every block,
# so it holds this memory until it is stopped.
GLOBAL_TEST_QUERY_A = "SELECT groupArrayIf(repeat('a', 100), number < 7000000) FROM system.numbers SETTINGS memory_overcommit_ratio_denominator_for_user=1, max_execution_time=300"
# Needs 720 MB in one allocation, which fits in the server limit only without A.
GLOBAL_TEST_QUERY_B = "SELECT max(number) FROM numbers(90000000) SETTINGS memory_overcommit_ratio_denominator_for_user=80000000, max_block_size=90000000, memory_usage_overcommit_max_wait_microseconds=60000000"


def test_global_overcommit():
    if (
        node.is_built_with_thread_sanitizer()
        or node.is_built_with_address_sanitizer()
        or node.is_built_with_memory_sanitizer()
        or node.is_built_with_llvm_coverage()
    ):
        pytest.skip("doesn't fit in memory limits")

    node.query("CREATE USER IF NOT EXISTS A")
    node.query("GRANT ALL ON *.* TO A")
    node.query("CREATE USER IF NOT EXISTS B")
    node.query("GRANT ALL ON *.* TO B")

    for _ in range(10):
        request_A = node.get_query_request(GLOBAL_TEST_QUERY_A, user="A")
        assert_eq_with_retry(
            node,
            "SELECT count() FROM system.processes WHERE user = 'A' AND memory_usage > 800000000",
            "1",
            retry_count=120,
        )

        answer_B, err_B = node.query_and_get_answer_with_error(GLOBAL_TEST_QUERY_B, user="B")
        # B can be refused when A ends before B wakes up, so it is enough that B finishes in one round.
        assert not err_B or "Memory overcommit has not freed enough memory" in err_B, err_B

        _, err_A = request_A.get_answer_and_error()
        assert "Query was selected to stop by OvercommitTracker" in err_A

        if not err_B:
            break

    assert not err_B, "all tasks are killed"
    assert answer_B.strip() == "89999999"

    node.query("DROP USER IF EXISTS A")
    node.query("DROP USER IF EXISTS B")
