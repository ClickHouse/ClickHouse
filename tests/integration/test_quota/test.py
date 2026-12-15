import os
import re
import time

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV, assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=["configs/remote_servers.xml"],
    user_configs=[
        "configs/users.d/assign_myquota_to_default_user.xml",
        "configs/users.d/drop_default_quota.xml",
        "configs/users.d/myquota.xml",
        "configs/users.d/user_with_no_quota.xml",
    ],
)
# A server of its own, so that a distributed query of `instance` reaches it as another user: a server
# refuses a connection to itself that authenticates as a user other than the user of the query.
remote_instance = cluster.add_instance("remote_instance")


def check_system_quotas(canonical):
    canonical_tsv = TSV(canonical)
    r = TSV(instance.query("SELECT name, id, storage, keys, durations, apply_to_all, apply_to_list, apply_to_except FROM system.quotas ORDER BY name"))
    print(("system_quotas: {},\ncanonical: {}".format(r, TSV(canonical_tsv))))
    assert r == canonical_tsv


def system_quota_limits(canonical):
    canonical_tsv = TSV(canonical)
    r = TSV(
        instance.query(
            "SELECT quota_name, duration, is_randomized_interval, max_queries, max_query_selects, max_query_inserts, max_errors, max_result_rows, max_result_bytes, max_read_rows, max_read_bytes, max_execution_time, max_written_bytes, max_failed_sequential_authentications FROM system.quota_limits ORDER BY quota_name, duration"
        )
    )
    print(("system_quota_limits: {},\ncanonical: {}".format(r, TSV(canonical_tsv))))
    assert r == canonical_tsv


def system_quota_usage(canonical):
    canonical_tsv = TSV(canonical)
    query = (
        "SELECT quota_name, quota_key, duration, queries, max_queries, query_selects, max_query_selects, query_inserts, max_query_inserts, errors, max_errors, result_rows, max_result_rows,"
        "result_bytes, max_result_bytes, read_rows, max_read_rows, read_bytes, max_read_bytes, max_execution_time, max_failed_sequential_authentications "
        "FROM system.quota_usage ORDER BY duration"
    )
    r = TSV(instance.query(query))
    print(("system_quota_usage: {},\ncanonical: {}".format(r, TSV(canonical_tsv))))
    assert r == canonical_tsv


def system_quotas_usage(canonical):
    canonical_tsv = TSV(canonical)
    query = (
        "SELECT quota_name, quota_key, is_current, duration, queries, max_queries, query_selects, max_query_selects, query_inserts, max_query_inserts, errors, max_errors, result_rows, max_result_rows, "
        "result_bytes, max_result_bytes, read_rows, max_read_rows, read_bytes, max_read_bytes, max_execution_time, max_failed_sequential_authentications "
        "FROM system.quotas_usage ORDER BY quota_name, quota_key, duration"
    )
    r = TSV(instance.query(query))
    print(("system_quotas_usage: {},\ncanonical: {}".format(r, TSV(canonical_tsv))))
    assert r == canonical_tsv


def copy_quota_xml(local_file_name, reload_immediately=True):
    script_dir = os.path.dirname(os.path.realpath(__file__))
    instance.copy_file_to_container(
        os.path.join(script_dir, local_file_name),
        "/etc/clickhouse-server/users.d/myquota.xml",
    )
    if reload_immediately:
        # We use the special user 'user_with_no_quota' here because
        # we don't want SYSTEM RELOAD CONFIG to mess our quota consuming checks.
        instance.query("SYSTEM RELOAD CONFIG", user="user_with_no_quota")


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        instance.query("DROP TABLE IF EXISTS test_table")
        instance.query(
            "CREATE TABLE test_table(x UInt32) ENGINE = MergeTree ORDER BY tuple()"
        )
        # Not as `default`: the queries run at the cluster start can already
        # exceed its read quota, and the reads of INSERT SELECT are charged.
        instance.query(
            "INSERT INTO test_table SELECT number FROM numbers(50)",
            user="user_with_no_quota",
        )

        yield cluster

    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def reset_quotas_and_usage_info():
    try:
        instance.query("DROP QUOTA IF EXISTS qA, qB")
        copy_quota_xml("simpliest.xml")  # To reset usage info.
        copy_quota_xml("normal_limits.xml")
        yield
    finally:
        pass


def test_quota_from_users_xml():
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                [31556952],
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits(
        [
            [
                "myQuota",
                31556952,
                0,
                1000,
                500,
                500,
                "\\N",
                "\\N",
                "\\N",
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                0,
                1000,
                0,
                500,
                0,
                500,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                1000,
                0,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )
    system_quotas_usage(
        [
            [
                "myQuota",
                "default",
                1,
                31556952,
                0,
                1000,
                0,
                500,
                0,
                500,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                1000,
                0,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    instance.query("SELECT * from test_table")
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                1,
                1000,
                1,
                500,
                0,
                500,
                0,
                "\\N",
                50,
                "\\N",
                200,
                "\\N",
                50,
                1000,
                200,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    instance.query("SELECT SUM(x) from test_table SETTINGS use_statistics_for_sum_avg_aggregation = 0")
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                2,
                1000,
                2,
                500,
                0,
                500,
                0,
                "\\N",
                51,
                "\\N",
                208,
                "\\N",
                100,
                1000,
                400,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )


def test_simpliest_quota():
    # Simpliest quota doesn't even track usage.
    copy_quota_xml("simpliest.xml")
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                "[]",
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits("")
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    instance.query("SELECT * from test_table")
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )


def test_tracking_quota():
    # Now we're tracking usage.
    copy_quota_xml("tracking.xml")
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                "[31556952]",
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits(
        [
            [
                "myQuota",
                31556952,
                0,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    instance.query("SELECT * from test_table")
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                1,
                "\\N",
                1,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                50,
                "\\N",
                200,
                "\\N",
                50,
                "\\N",
                200,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    instance.query("SELECT SUM(x) from test_table SETTINGS use_statistics_for_sum_avg_aggregation = 0")
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                2,
                "\\N",
                2,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                51,
                "\\N",
                208,
                "\\N",
                100,
                "\\N",
                400,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )


def test_exceed_quota():
    try:
        # Change quota, now the limits are tiny so we will exceed the quota.
        copy_quota_xml("tiny_limits.xml")
        check_system_quotas(
            [
                [
                    "myQuota",
                    "e651da9c-a748-8703-061a-7e5e5096dae7",
                    "users_xml",
                    "['user_name']",
                    "[31556952]",
                    0,
                    "['default']",
                    "[]",
                ]
            ]
        )
        system_quota_limits(
            [["myQuota", 31556952, 0, 1, 1, 1, 1, 1, "\\N", 1, "\\N", "\\N", "\\N", "1"]]
        )
        system_quota_usage(
            [
                [
                    "myQuota",
                    "default",
                    31556952,
                    0,
                    1,
                    0,
                    1,
                    0,
                    1,
                    0,
                    1,
                    0,
                    1,
                    0,
                    "\\N",
                    0,
                    1,
                    0,
                    "\\N",
                    "\\N",
                    "1",
                ]
            ]
        )

        assert re.search(
            "Quota.*has been exceeded",
            instance.query_and_get_error("SELECT * from test_table"),
        )
        # `read_rows` and `read_bytes` are accounted by the same call, and all the counters of one call
        # are accounted before any of them is checked, so the 200 bytes of the 50 read rows are recorded
        # even though it is the `read_rows` limit that rejects the query.
        system_quota_usage(
            [
                [
                    "myQuota",
                    "default",
                    31556952,
                    1,
                    1,
                    1,
                    1,
                    0,
                    1,
                    1,
                    1,
                    0,
                    1,
                    0,
                    "\\N",
                    50,
                    1,
                    200,
                    "\\N",
                    "\\N",
                    "1",
                ]
            ]
        )
    finally:
        # Change quota, now the limits are enough to execute queries.
        copy_quota_xml("normal_limits.xml")

    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                "[31556952]",
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits(
        [
            [
                "myQuota",
                31556952,
                0,
                1000,
                500,
                500,
                "\\N",
                "\\N",
                "\\N",
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                1,
                1000,
                1,
                500,
                0,
                500,
                1,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                50,
                1000,
                200,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    instance.query("SELECT * from test_table")
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                2,
                1000,
                2,
                500,
                0,
                500,
                1,
                "\\N",
                50,
                "\\N",
                200,
                "\\N",
                100,
                1000,
                400,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )


def test_add_remove_interval():
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                [31556952],
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits(
        [
            [
                "myQuota",
                31556952,
                0,
                1000,
                500,
                500,
                "\\N",
                "\\N",
                "\\N",
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                0,
                1000,
                0,
                500,
                0,
                500,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                1000,
                0,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    # Add interval.
    copy_quota_xml("two_intervals.xml")
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                "[31556952,63113904]",
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits(
        [
            [
                "myQuota",
                31556952,
                0,
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ],
            [
                "myQuota",
                63113904,
                1,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                30000,
                "\\N",
                20000,
                120,
                "\\N",
                "\\N",
            ],
        ]
    )
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                0,
                1000,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                1000,
                0,
                "\\N",
                "\\N",
                "\\N",
            ],
            [
                "myQuota",
                "default",
                63113904,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                30000,
                0,
                "\\N",
                0,
                20000,
                120,
                "\\N",
            ],
        ]
    )

    instance.query("SELECT * from test_table")
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                1,
                1000,
                1,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                50,
                "\\N",
                200,
                "\\N",
                50,
                1000,
                200,
                "\\N",
                "\\N",
                "\\N",
            ],
            [
                "myQuota",
                "default",
                63113904,
                1,
                "\\N",
                1,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                50,
                "\\N",
                200,
                30000,
                50,
                "\\N",
                200,
                20000,
                120,
                "\\N",
            ],
        ]
    )

    # Remove interval.
    copy_quota_xml("normal_limits.xml")
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                [31556952],
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits(
        [
            [
                "myQuota",
                31556952,
                0,
                1000,
                500,
                500,
                "\\N",
                "\\N",
                "\\N",
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                1,
                1000,
                1,
                500,
                0,
                500,
                0,
                "\\N",
                50,
                "\\N",
                200,
                "\\N",
                50,
                1000,
                200,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    instance.query("SELECT * from test_table")
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                2,
                1000,
                2,
                500,
                0,
                500,
                0,
                "\\N",
                100,
                "\\N",
                400,
                "\\N",
                100,
                1000,
                400,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    # Remove all intervals.
    copy_quota_xml("simpliest.xml")
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                "[]",
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits("")
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    instance.query("SELECT * from test_table")
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    # Add one interval back.
    copy_quota_xml("normal_limits.xml")
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                [31556952],
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits(
        [
            [
                "myQuota",
                31556952,
                0,
                1000,
                500,
                500,
                "\\N",
                "\\N",
                "\\N",
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                0,
                1000,
                0,
                500,
                0,
                500,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                1000,
                0,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )


def test_add_remove_quota():
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                [31556952],
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits(
        [
            [
                "myQuota",
                31556952,
                0,
                1000,
                500,
                500,
                "\\N",
                "\\N",
                "\\N",
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )
    system_quotas_usage(
        [
            [
                "myQuota",
                "default",
                1,
                31556952,
                0,
                1000,
                0,
                500,
                0,
                500,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                1000,
                0,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    # Add quota.
    copy_quota_xml("two_quotas.xml")
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                "[31556952]",
                0,
                "['default']",
                "[]",
            ],
            [
                "myQuota2",
                "4590510c-4d13-bf21-ec8a-c2187b092e73",
                "users_xml",
                "['client_key','user_name']",
                "[3600,2629746]",
                0,
                "[]",
                "[]",
            ],
        ]
    )
    system_quota_limits(
        [
            [
                "myQuota",
                31556952,
                0,
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ],
            [
                "myQuota2",
                3600,
                1,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                4000,
                400000,
                4000,
                400000,
                60,
                "\\N",
                "3",
            ],
            [
                "myQuota2",
                2629746,
                0,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                "\\N",
                1800,
                "\\N",
                "\\N",
            ],
        ]
    )
    system_quotas_usage(
        [
            [
                "myQuota",
                "default",
                1,
                31556952,
                0,
                1000,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                1000,
                0,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    # Drop quota.
    copy_quota_xml("normal_limits.xml")
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                "[31556952]",
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits(
        [
            [
                "myQuota",
                31556952,
                0,
                1000,
                500,
                500,
                "\\N",
                "\\N",
                "\\N",
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )
    system_quotas_usage(
        [
            [
                "myQuota",
                "default",
                1,
                31556952,
                0,
                1000,
                0,
                500,
                0,
                500,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                1000,
                0,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    # Drop all quotas.
    copy_quota_xml("no_quotas.xml")
    check_system_quotas("")
    system_quota_limits("")
    system_quotas_usage("")

    # Add one quota back.
    copy_quota_xml("normal_limits.xml")
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                "[31556952]",
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits(
        [
            [
                "myQuota",
                31556952,
                0,
                1000,
                500,
                500,
                "\\N",
                "\\N",
                "\\N",
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )
    system_quotas_usage(
        [
            [
                "myQuota",
                "default",
                1,
                31556952,
                0,
                1000,
                0,
                500,
                0,
                500,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                1000,
                0,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )


def test_reload_users_xml_by_timer():
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                "[31556952]",
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits(
        [
            [
                "myQuota",
                31556952,
                0,
                1000,
                500,
                500,
                "\\N",
                "\\N",
                "\\N",
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    time.sleep(1)  # The modification time of the 'quota.xml' file should be different,
    # because config files are reload by timer only when the modification time is changed.
    try:
        copy_quota_xml("tiny_limits.xml", reload_immediately=False)
        assert_eq_with_retry(
            instance,
            "SELECT name, id, storage, keys, durations, apply_to_all, apply_to_list, apply_to_except FROM system.quotas",
            [
                [
                    "myQuota",
                    "e651da9c-a748-8703-061a-7e5e5096dae7",
                    "users_xml",
                    ["user_name"],
                    "[31556952]",
                    0,
                    "['default']",
                    "[]",
                ]
            ],
            user="user_with_no_quota",
        )
        assert_eq_with_retry(
            instance,
            "SELECT quota_name, duration, is_randomized_interval, max_queries, max_query_selects, max_query_inserts, max_errors, max_result_rows, max_result_bytes, max_read_rows, max_read_bytes, max_execution_time, max_written_bytes, max_failed_sequential_authentications FROM system.quota_limits",
            [["myQuota", 31556952, 0, 1, 1, 1, 1, 1, "\\N", 1, "\\N", "\\N", "\\N", "1"]],
            user="user_with_no_quota",
        )
    finally:
        # Restore a clean config so later periodic reloads do not fail.
        copy_quota_xml("no_quotas.xml")

    check_system_quotas("")


def test_dcl_introspection():
    assert instance.query("SHOW QUOTAS") == "myQuota\n"
    assert (
        instance.query("SHOW CREATE QUOTA")
        == "CREATE QUOTA myQuota KEYED BY user_name FOR INTERVAL 1 year MAX queries = 1000, query_selects = 500, query_inserts = 500, read_rows = 1000 TO default\n"
    )
    assert (
        instance.query("SHOW CREATE QUOTAS")
        == "CREATE QUOTA myQuota KEYED BY user_name FOR INTERVAL 1 year MAX queries = 1000, query_selects = 500, query_inserts = 500, read_rows = 1000 TO default\n"
    )
    assert re.match(
        "myQuota\\tdefault\\t.*\\t31556952\\t0\\t1000\\t0\\t500\\t0\\t500\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t1000\\t0\\t\\\\N\\t.*\\t\\\\N\\t0\\t\\\\N\\t\\{\\}\\t\\{\\}\n",
        instance.query("SHOW QUOTA"),
    )

    instance.query("SELECT * from test_table")
    assert re.match(
        "myQuota\\tdefault\\t.*\\t31556952\\t1\\t1000\\t1\\t500\\t0\\t500\\t0\\t\\\\N\\t50\\t\\\\N\\t200\\t\\\\N\\t50\\t1000\\t200\\t\\\\N\\t.*\\t\\\\N\\t\\d+\\t\\\\N\\t\\{\\}\\t\\{\\}\n",
        instance.query("SHOW QUOTA"),
    )

    expected_access = "CREATE QUOTA myQuota KEYED BY user_name FOR INTERVAL 1 year MAX queries = 1000, query_selects = 500, query_inserts = 500, read_rows = 1000 TO default\n"
    assert expected_access in instance.query("SHOW ACCESS")

    # Add interval.
    copy_quota_xml("two_intervals.xml")
    assert instance.query("SHOW QUOTAS") == "myQuota\n"
    assert (
        instance.query("SHOW CREATE QUOTA")
        == "CREATE QUOTA myQuota KEYED BY user_name FOR INTERVAL 1 year MAX queries = 1000, read_rows = 1000, FOR RANDOMIZED INTERVAL 2 year MAX result_bytes = 30000, read_bytes = 20000, execution_time = 120 TO default\n"
    )
    assert re.match(
        "myQuota\\tdefault\\t.*\\t31556952\\t1\\t1000\\t1\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t50\\t\\\\N\\t200\\t\\\\N\\t50\\t1000\\t200\\t\\\\N\\t.*\\t\\\\N\\t\\d+\\t\\\\N\\t\\{\\}\\t\\{\\}\n"
        "myQuota\\tdefault\\t.*\\t63113904\\t0\\t\\\\N\t0\\t\\\\N\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t30000\\t0\\t\\\\N\\t0\\t20000\\t.*\\t120\\t0\\t\\\\N",
        instance.query("SHOW QUOTA"),
    )

    # Drop interval, add quota.
    copy_quota_xml("two_quotas.xml")
    assert instance.query("SHOW QUOTAS") == "myQuota\nmyQuota2\n"
    assert (
        instance.query("SHOW CREATE QUOTA myQuota")
        == "CREATE QUOTA myQuota KEYED BY user_name FOR INTERVAL 1 year MAX queries = 1000, read_rows = 1000 TO default\n"
    )
    assert (
        instance.query("SHOW CREATE QUOTA myQuota2")
        == "CREATE QUOTA myQuota2 KEYED BY client_key, user_name FOR RANDOMIZED INTERVAL 1 hour MAX result_rows = 4000, result_bytes = 400000, read_rows = 4000, read_bytes = 400000, execution_time = 60, failed_sequential_authentications = 3, FOR INTERVAL 1 month MAX execution_time = 1800\n"
    )
    assert (
        instance.query("SHOW CREATE QUOTAS")
        == "CREATE QUOTA myQuota KEYED BY user_name FOR INTERVAL 1 year MAX queries = 1000, read_rows = 1000 TO default\n"
        "CREATE QUOTA myQuota2 KEYED BY client_key, user_name FOR RANDOMIZED INTERVAL 1 hour MAX result_rows = 4000, result_bytes = 400000, read_rows = 4000, read_bytes = 400000, execution_time = 60, failed_sequential_authentications = 3, FOR INTERVAL 1 month MAX execution_time = 1800\n"
    )
    assert re.match(
        "myQuota\\tdefault\\t.*\\t31556952\\t1\\t1000\\t1\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t50\\t\\\\N\\t200\\t\\\\N\\t50\\t1000\\t200\\t\\\\N\\t.*\\t\\\\N\\t\\d+\\t\\\\N\\t\\{\\}\\t\\{\\}\n",
        instance.query("SHOW QUOTA"),
    )

    # Drop all quotas.
    copy_quota_xml("no_quotas.xml")
    assert instance.query("SHOW QUOTAS") == ""
    assert instance.query("SHOW CREATE QUOTA") == ""
    assert instance.query("SHOW QUOTA") == ""


def test_dcl_management():
    copy_quota_xml("no_quotas.xml")
    assert instance.query("SHOW QUOTA") == ""

    instance.query(
        "CREATE QUOTA qA FOR INTERVAL 15 MONTH MAX QUERIES 123 TO CURRENT_USER"
    )
    assert (
        instance.query("SHOW CREATE QUOTA qA")
        == "CREATE QUOTA qA FOR INTERVAL 5 quarter MAX queries = 123 TO default\n"
    )
    assert re.match(
        "qA\\t\\t.*\\t39446190\\t0\\t123\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t.*\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t\\{\\}\\t\\{\\}\n",
        instance.query("SHOW QUOTA"),
    )

    instance.query("SELECT * from test_table")
    # Counters may be 0 if the quota interval boundary is crossed between SELECT and SHOW QUOTA.
    assert re.match(
        "qA\\t\\t.*\\t39446190\\t\\d+\\t123\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t.*\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\{\\}\\t\\{\\}\n",
        instance.query("SHOW QUOTA"),
    )

    instance.query(
        "ALTER QUOTA qA FOR INTERVAL 15 MONTH MAX QUERIES 321, MAX ERRORS 10, FOR INTERVAL 0.5 HOUR MAX EXECUTION TIME 0.5"
    )
    assert (
        instance.query("SHOW CREATE QUOTA qA")
        == "CREATE QUOTA qA FOR INTERVAL 30 minute MAX execution_time = 0.5, FOR INTERVAL 5 quarter MAX queries = 321, errors = 10 TO default\n"
    )
    assert re.match(
        "qA\\t\\t.*\\t1800\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t.*\\t0.5\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t\\{\\}\\t\\{\\}\n"
        "qA\\t\\t.*\\t39446190\\t\\d+\\t321\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t10\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t.*\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\{\\}\\t\\{\\}\n",
        instance.query("SHOW QUOTA"),
    )

    instance.query("SELECT * from test_table")
    # Counters may be 0 if the quota interval boundary is crossed between SELECT and SHOW QUOTA.
    assert re.match(
        "qA\\t\\t.*\\t1800\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t.*\\t0.5\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\{\\}\\t\\{\\}\n"
        "qA\\t\\t.*\\t39446190\\t\\d+\\t321\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t10\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t.*\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\{\\}\\t\\{\\}\n",
        instance.query("SHOW QUOTA"),
    )

    instance.query(
        "ALTER QUOTA qA FOR INTERVAL 15 MONTH NO LIMITS, FOR RANDOMIZED INTERVAL 16 MONTH TRACKING ONLY, FOR INTERVAL 1800 SECOND NO LIMITS"
    )
    assert re.match(
        "qA\\t\\t.*\\t42075936\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t.*\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t0\\t\\\\N\\t\\{\\}\\t\\{\\}\n",
        instance.query("SHOW QUOTA"),
    )

    instance.query("SELECT * from test_table")
    # Counters may be 0 if the quota interval boundary is crossed between SELECT and SHOW QUOTA.
    assert re.match(
        "qA\\t\\t.*\\t42075936\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t.*\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\{\\}\\t\\{\\}\n",
        instance.query("SHOW QUOTA"),
    )

    instance.query("ALTER QUOTA qA RENAME TO qB")
    assert (
        instance.query("SHOW CREATE QUOTA qB")
        == "CREATE QUOTA qB FOR RANDOMIZED INTERVAL 16 month TRACKING ONLY TO default\n"
    )
    # Counters may be 0 if the quota interval boundary is crossed between SELECT and SHOW QUOTA.
    assert re.match(
        "qB\\t\\t.*\\t42075936\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t.*\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\{\\}\\t\\{\\}\n",
        instance.query("SHOW QUOTA"),
    )

    instance.query("SELECT * from test_table")
    # Counters may be 0 if the quota interval boundary is crossed between SELECT and SHOW QUOTA.
    assert re.match(
        "qB\\t\\t.*\\t42075936\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t.*\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\d+\\t\\\\N\\t\\{\\}\\t\\{\\}\n",
        instance.query("SHOW QUOTA"),
    )

    instance.query("DROP QUOTA qB")
    assert instance.query("SHOW QUOTA") == ""


def test_users_xml_is_readonly():
    assert re.search(
        "storage is readonly", instance.query_and_get_error("DROP QUOTA myQuota")
    )


def test_query_inserts():
    check_system_quotas(
        [
            [
                "myQuota",
                "e651da9c-a748-8703-061a-7e5e5096dae7",
                "users_xml",
                "['user_name']",
                [31556952],
                0,
                "['default']",
                "[]",
            ]
        ]
    )
    system_quota_limits(
        [
            [
                "myQuota",
                31556952,
                0,
                1000,
                500,
                500,
                "\\N",
                "\\N",
                "\\N",
                1000,
                "\\N",
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                0,
                1000,
                0,
                500,
                0,
                500,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                1000,
                0,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )
    system_quotas_usage(
        [
            [
                "myQuota",
                "default",
                1,
                31556952,
                0,
                1000,
                0,
                500,
                0,
                500,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                1000,
                0,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    instance.query("DROP TABLE IF EXISTS test_table_ins")
    instance.query(
        "CREATE TABLE test_table_ins(x UInt32) ENGINE = MergeTree ORDER BY tuple()"
    )
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                2,
                1000,
                0,
                500,
                0,
                500,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                1000,
                0,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )

    instance.query("INSERT INTO test_table_ins values(1)")
    system_quota_usage(
        [
            [
                "myQuota",
                "default",
                31556952,
                3,
                1000,
                0,
                500,
                1,
                500,
                0,
                "\\N",
                0,
                "\\N",
                0,
                "\\N",
                0,
                1000,
                0,
                "\\N",
                "\\N",
                "\\N",
            ]
        ]
    )
    instance.query("DROP TABLE test_table_ins")


def test_consumption_of_show_tables():
    assert instance.query("SHOW TABLES") == "test_table\n"
    assert re.match(
        "myQuota\\tdefault\\t.*\\t31556952\\t1\\t1000\\t1\\t500\\t0\\t500\\t0\\t\\\\N\\t1\\t\\\\N.*",
        instance.query("SHOW QUOTA"),
    )


def test_consumption_of_show_databases():
    assert (
        instance.query("SHOW DATABASES")
        == "INFORMATION_SCHEMA\ndefault\ninformation_schema\nsystem\n"
    )
    assert re.match(
        "myQuota\\tdefault\\t.*\\t31556952\\t1\\t1000\\t1\\t500\\t0\\t500\\t0\\t\\\\N\\t4\\t\\\\N.*",
        instance.query("SHOW QUOTA"),
    )


def test_consumption_of_show_clusters():
    assert len(instance.query("SHOW CLUSTERS")) > 0
    assert re.match(
        "myQuota\\tdefault\\t.*\\t31556952\\t1\\t1000\\t1\\t500\\t0\\t500\\t0\\t\\\\N.*",
        instance.query("SHOW QUOTA"),
    )


def test_consumption_of_show_processlist():
    instance.query("SHOW PROCESSLIST")
    assert re.match(
        "myQuota\\tdefault\\t.*\\t31556952\\t1\\t1000\\t1\\t500\\t0\\t500\\t0\\t\\\\N\\t1\\t\\\\N.*",
        instance.query("SHOW QUOTA"),
    )


def test_consumption_of_show_privileges():
    assert len(instance.query("SHOW PRIVILEGES")) > 0
    assert re.match(
        "myQuota\\tdefault\\t.*\\t31556952\\t1\\t1000\\t1\\t500\\t0\\t500\\t0\\t\\\\N.*",
        instance.query("SHOW QUOTA"),
    )


def test_quota_with_ip_prefix_bits_from_users_xml():
    # A valid quota keyed by ip_address with prefix bits must load and expose
    # the masking settings via system.quotas.
    copy_quota_xml("keyed_by_ip_with_prefix.xml")
    assert instance.query(
        "SELECT keys, ipv4_prefix_bits, ipv6_prefix_bits FROM system.quotas WHERE name = 'myQuota'"
    ) == "['ip_address']\t24\t64\n"

    # The forwarded-IP XML branch is a separate config path from keyed_by_ip and
    # must also load prefix bits and expose them via system.quotas.
    copy_quota_xml("keyed_by_forwarded_ip_with_prefix.xml")
    assert instance.query(
        "SELECT keys, ipv4_prefix_bits, ipv6_prefix_bits FROM system.quotas WHERE name = 'myQuota'"
    ) == "['forwarded_ip_address']\t24\t64\n"

    # Prefix bits on a non-IP key must be rejected on config load instead of
    # being silently ignored, mirroring the SQL path.
    copy_quota_xml("keyed_with_prefix_invalid.xml", reload_immediately=False)
    error = instance.query_and_get_error("SYSTEM RELOAD CONFIG", user="user_with_no_quota")
    assert "keyed_by_ip or keyed_by_forwarded_ip" in error

    # Restore a clean config so later periodic reloads do not fail.
    copy_quota_xml("no_quotas.xml")


def test_quota_keyed_by_normalized_query_hash_from_users_xml():
    # A quota keyed by normalized_query_hash must load from static config and
    # expose the key type via system.quotas, mirroring the SQL path which
    # supports KEYED BY normalized_query_hash.
    copy_quota_xml("keyed_by_normalized_query_hash.xml")
    assert (
        instance.query("SELECT keys FROM system.quotas WHERE name = 'myQuota'")
        == "['normalized_query_hash']\n"
    )

    # Restore a clean config so later periodic reloads do not fail.
    copy_quota_xml("no_quotas.xml")


def test_quota_on_profile_events_from_users_xml():
    # Any tag inside <interval> which names a profile event defines a limit over it.
    # The value is parsed with the same rules as in `CREATE QUOTA`, so size suffixes work,
    # and an explicitly written 0 means "track this event but do not limit it" - the same
    # as for the predefined resource types.
    copy_quota_xml("profile_events_limits.xml")
    assert (
        instance.query(
            "SELECT max_profile_events FROM system.quota_limits WHERE quota_name = 'myQuota'"
        )
        == "{'NetworkSendBytes':1000000000,'SelectQuery':0}\n"
    )

    # An unknown name is ignored (it only produces a warning in the log), so that a typo
    # cannot break the server startup.
    assert (
        instance.query(
            "SELECT mapContains(max_profile_events, 'NoSuchProfileEvent') FROM system.quota_limits WHERE quota_name = 'myQuota'"
        )
        == "0\n"
    )

    # The tracked events are reported in the usage tables even when they are not limited.
    assert (
        instance.query(
            "SELECT mapKeys(max_profile_events) FROM system.quota_usage WHERE quota_name = 'myQuota'"
        )
        == "['NetworkSendBytes','SelectQuery']\n"
    )

    # Restore a clean config so later periodic reloads do not fail.
    copy_quota_xml("no_quotas.xml")


def test_quota_on_profile_events_charges_remote_reports_clamped_by_remote_user():
    # The settings of a secondary query are clamped to the constraints of the user under which the
    # remote server runs it, so a `send_profile_events = 0 CONST` constraint of that user turns the
    # setting off. The remote server still reports its profile events to the initiator, which charges
    # them to the quota of the initiating user.
    remote_instance.query("CREATE TABLE src (a UInt32) ENGINE = MergeTree ORDER BY a")
    remote_instance.query("INSERT INTO src SELECT number FROM numbers(10)")
    remote_instance.query("OPTIMIZE TABLE src FINAL")
    remote_instance.query("CREATE TABLE dst (a UInt32) ENGINE = MergeTree ORDER BY a")
    remote_instance.query("CREATE USER remote_user SETTINGS send_profile_events = 0 CONST")
    remote_instance.query("GRANT SELECT ON default.src TO remote_user")
    remote_instance.query("GRANT INSERT ON default.dst TO remote_user")

    instance.query("CREATE USER initiator")
    instance.query("GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO initiator")
    # The quota is assigned only to the initiating user, so only the reports of the remote server charge it.
    instance.query(
        "CREATE QUOTA q_remote_reports FOR INTERVAL 100 year MAX SelectedParts = 1000, MergeTreeDataWriterRows = 1000 TO initiator"
    )

    try:
        assert (
            instance.query(
                "SELECT sum(a) FROM remote('remote_instance:9000', default.src, 'remote_user', '') "
                "SETTINGS use_statistics_for_sum_avg_aggregation = 0",
                user="initiator",
            )
            == "45\n"
        )
        instance.query(
            "INSERT INTO FUNCTION remote('remote_instance:9000', default.dst, 'remote_user', '') VALUES (1), (2), (3)",
            user="initiator",
            settings={"async_insert": 0},
        )
        assert remote_instance.query("SELECT count() FROM dst") == "3\n"
        assert (
            instance.query(
                "SELECT profile_events['SelectedParts'], profile_events['MergeTreeDataWriterRows'] "
                "FROM system.quotas_usage WHERE quota_name = 'q_remote_reports'"
            )
            == "1\t3\n"
        )
    finally:
        instance.query("DROP QUOTA IF EXISTS q_remote_reports")
        instance.query("DROP USER IF EXISTS initiator")
        remote_instance.query("DROP USER IF EXISTS remote_user")
        remote_instance.query("DROP TABLE IF EXISTS src")
        remote_instance.query("DROP TABLE IF EXISTS dst")
