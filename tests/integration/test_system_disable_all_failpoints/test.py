from contextlib import ExitStack

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", with_remote_database_disk=False)

DISABLE_ALL = "SYSTEM DISABLE ALL FAILPOINTS"
QUERY_TIMEOUT = 30
BACKGROUND_TIMEOUT = 120


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield
    finally:
        cluster.shutdown()


@pytest.fixture(scope="module")
def require_failpoints(started_cluster):
    if (
        node.query("SELECT count() FROM system.fail_points", timeout=QUERY_TIMEOUT)
        == "0\n"
    ):
        assert "SUPPORT_IS_DISABLED" in node.query_and_get_error(
            "SYSTEM ENABLE FAILPOINT dummy_failpoint", timeout=QUERY_TIMEOUT
        )
        pytest.skip("Server built without libfiu")


def failpoint_state(*names):
    quoted_names = ", ".join(f"'{name}'" for name in names)
    return node.query(
        f"SELECT name, enabled FROM system.fail_points WHERE name IN ({quoted_names}) ORDER BY name",
        timeout=QUERY_TIMEOUT,
    )


def start_query_at_failpoint(results, name, sql, query_id):
    node.query(f"SYSTEM ENABLE FAILPOINT {name}", timeout=QUERY_TIMEOUT)
    assert failpoint_state(name) == f"{name}\t1\n"
    request = node.get_query_request(sql, query_id=query_id, timeout=BACKGROUND_TIMEOUT)
    results.callback(request.get_answer)
    return request


def test_requires_system_failpoint_privilege():
    user = "disable_all_failpoints_user"
    node.query(f"CREATE USER {user}", timeout=QUERY_TIMEOUT)
    try:
        assert "ACCESS_DENIED" in node.query_and_get_error(
            DISABLE_ALL, user=user, timeout=QUERY_TIMEOUT
        )

        node.query(f"GRANT SYSTEM FAILPOINT ON *.* TO {user}", timeout=QUERY_TIMEOUT)
        node.query(DISABLE_ALL, user=user, timeout=QUERY_TIMEOUT)

        node.query(
            f"REVOKE SYSTEM FAILPOINT ON *.* FROM {user}; "
            f"GRANT SYSTEM DROP CACHE ON *.* TO {user}",
            timeout=QUERY_TIMEOUT,
        )
        assert "ACCESS_DENIED" in node.query_and_get_error(
            DISABLE_ALL, user=user, timeout=QUERY_TIMEOUT
        )
    finally:
        node.query(f"DROP USER {user}", timeout=QUERY_TIMEOUT)


def test_releases_parked_queries_and_allows_reenable(require_failpoints):
    # On failure, release the failpoints before collecting background results.
    with ExitStack() as results, ExitStack() as cleanup:
        pause_failpoints = ("dummy_pausable_failpoint", "infinite_sleep")
        for name in pause_failpoints:
            cleanup.callback(
                node.query, f"SYSTEM DISABLE FAILPOINT {name}", timeout=QUERY_TIMEOUT
            )

        parked = start_query_at_failpoint(
            results,
            "infinite_sleep",
            "SELECT sleep(0) FORMAT Null",
            "disable_all_parked",
        )
        node.query("SYSTEM WAIT FAILPOINT infinite_sleep PAUSE", timeout=QUERY_TIMEOUT)

        waiter_id = "disable_all_waiter"
        waiter = start_query_at_failpoint(
            results,
            "dummy_pausable_failpoint",
            "SYSTEM WAIT FAILPOINT dummy_pausable_failpoint PAUSE",
            waiter_id,
        )
        # The dummy failpoint is never hit. Observe its `WAIT` query inside the
        # condition-variable wait, since a late `WAIT` can succeed after removal.
        assert_eq_with_retry(
            node,
            f"""
            WITH arrayMap(address -> demangle(addressToSymbol(address)), trace) AS frames
            SELECT count() FROM system.stack_trace
            WHERE query_id = '{waiter_id}'
              AND arrayExists(frame -> position(frame, 'FailPointInjection::waitForPause') > 0, frames)
              AND arrayExists(frame -> position(frame, 'condition_variable::wait') > 0, frames)
            SETTINGS allow_introspection_functions = 1
            """,
            "1",
            timeout=QUERY_TIMEOUT,
        )
        node.query(DISABLE_ALL, timeout=QUERY_TIMEOUT)
        parked.process.wait(timeout=QUERY_TIMEOUT)
        waiter.process.wait(timeout=QUERY_TIMEOUT)
        assert (
            failpoint_state(*pause_failpoints)
            == "dummy_pausable_failpoint\t0\ninfinite_sleep\t0\n"
        )

        # A stale channel would accept `SYSTEM NOTIFY FAILPOINT` even with the
        # failpoint disabled. Check before re-enabling or running cleanup.
        for name in pause_failpoints:
            error = node.query_and_get_error(
                f"SYSTEM NOTIFY FAILPOINT {name}", timeout=QUERY_TIMEOUT
            )
            assert "BAD_ARGUMENTS" in error
            assert f"Cannot find channel for fail point {name}" in error

        parked_again = start_query_at_failpoint(
            results,
            "infinite_sleep",
            "SELECT sleep(0) FORMAT Null",
            "disable_all_parked_again",
        )
        node.query("SYSTEM WAIT FAILPOINT infinite_sleep PAUSE", timeout=QUERY_TIMEOUT)
        # `WAIT ... PAUSE` also succeeds when there is no channel. `NOTIFY`
        # verifies that re-enabling created one and releases the parked query.
        node.query("SYSTEM NOTIFY FAILPOINT infinite_sleep", timeout=QUERY_TIMEOUT)
        parked_again.process.wait(timeout=QUERY_TIMEOUT)

        # Park another query on the re-enabled channel for the second bulk reset.
        parked_for_reset = node.get_query_request(
            "SELECT sleep(0) FORMAT Null",
            query_id="disable_all_parked_for_second_reset",
            timeout=BACKGROUND_TIMEOUT,
        )
        results.callback(parked_for_reset.get_answer)
        node.query("SYSTEM WAIT FAILPOINT infinite_sleep PAUSE", timeout=QUERY_TIMEOUT)
        assert parked_for_reset.process.poll() is None
        node.query(DISABLE_ALL, timeout=QUERY_TIMEOUT)
        parked_for_reset.process.wait(timeout=QUERY_TIMEOUT)
