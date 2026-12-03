from contextlib import ExitStack, contextmanager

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


@contextmanager
def query_at_enabled_failpoint(name, sql, query_id):
    with ExitStack() as results:
        try:
            node.query(f"SYSTEM ENABLE FAILPOINT {name}", timeout=QUERY_TIMEOUT)
            assert failpoint_state(name) == f"{name}\t1\n"
            request = node.get_query_request(
                sql, query_id=query_id, timeout=BACKGROUND_TIMEOUT
            )
            results.callback(request.get_answer)
            yield request
        finally:
            # Release the query even if the disable-all statement or an assertion fails.
            node.query(f"SYSTEM DISABLE FAILPOINT {name}", timeout=QUERY_TIMEOUT)


def test_disables_regular_and_pauseable_failpoints(require_failpoints):
    names = ("dummy_failpoint", "dummy_pausable_failpoint")
    try:
        for name in names:
            node.query(f"SYSTEM ENABLE FAILPOINT {name}", timeout=QUERY_TIMEOUT)
        assert (
            failpoint_state(*names)
            == "dummy_failpoint\t1\ndummy_pausable_failpoint\t1\n"
        )

        node.query(DISABLE_ALL, timeout=QUERY_TIMEOUT)
        assert (
            failpoint_state(*names)
            == "dummy_failpoint\t0\ndummy_pausable_failpoint\t0\n"
        )

        # Disabling an already disarmed server also succeeds.
        node.query(DISABLE_ALL, timeout=QUERY_TIMEOUT)
    finally:
        node.query(
            "; ".join(f"SYSTEM DISABLE FAILPOINT {name}" for name in names),
            timeout=QUERY_TIMEOUT,
        )


def test_syntax():
    assert (
        node.query(
            f"SELECT formatQuerySingleLine('{DISABLE_ALL}')", timeout=QUERY_TIMEOUT
        )
        == f"{DISABLE_ALL}\n"
    )

    for suffix in ("dummy_failpoint", "ON CLUSTER test_shard_localhost"):
        assert "SYNTAX_ERROR" in node.query_and_get_error(
            f"SELECT formatQuerySingleLine('{DISABLE_ALL} {suffix}')",
            timeout=QUERY_TIMEOUT,
        )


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
    with query_at_enabled_failpoint(
        "infinite_sleep", "SELECT sleep(0) FORMAT Null", "disable_all_parked"
    ) as parked:
        node.query("SYSTEM WAIT FAILPOINT infinite_sleep PAUSE", timeout=QUERY_TIMEOUT)

        waiter_id = "disable_all_waiter"
        with query_at_enabled_failpoint(
            "dummy_pausable_failpoint",
            "SYSTEM WAIT FAILPOINT dummy_pausable_failpoint PAUSE",
            waiter_id,
        ) as waiter:
            # The dummy failpoint is never hit. Observe its WAIT client inside the
            # condition-variable wait, since a late WAIT can succeed after removal.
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
                failpoint_state("dummy_pausable_failpoint", "infinite_sleep")
                == "dummy_pausable_failpoint\t0\ninfinite_sleep\t0\n"
            )

    with query_at_enabled_failpoint(
        "infinite_sleep", "SELECT sleep(0) FORMAT Null", "disable_all_parked_again"
    ) as parked:
        node.query("SYSTEM WAIT FAILPOINT infinite_sleep PAUSE", timeout=QUERY_TIMEOUT)
        node.query(DISABLE_ALL, timeout=QUERY_TIMEOUT)
        parked.process.wait(timeout=QUERY_TIMEOUT)
