# A replica of a parallel replicas read must plan its part with the parallel replicas settings of the initiator. When the
# settings constraints of its user do not allow them, it fails the query instead of reading with other settings.
# The replicas of every cluster are this server itself, reached as 127.0.0.2 and 127.0.0.3 by another user.

import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", main_configs=["configs/remote_servers.xml"])

USERS = {
    "rw_user": "",
    "ro_user": "SETTINGS readonly = 1",
    "const_user": "SETTINGS enable_parallel_replicas = 0 CONST",
    "max1_user": "SETTINGS max_parallel_replicas = 1",
    "lp_user": "SETTINGS parallel_replicas_local_plan = 1 CONST",
    "inq_user": "SETTINGS parallel_replicas_allow_in_with_subquery = 0 CONST",
    "prof_user": "SETTINGS enable_parallel_replicas = 1, parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 0",
    "ck_user": "SETTINGS parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'k'",
    "ckc_user": "SETTINGS parallel_replicas_custom_key = 'k' CONST",
}

PARALLEL_REPLICAS = {
    "enable_parallel_replicas": 1,
    "parallel_replicas_for_non_replicated_merge_tree": 1,
    "parallel_replicas_mode": "read_tasks",
    "parallel_replicas_local_plan": 0,
}

COUNT_AND_SUM = "SELECT count(), sum(k) FROM t"
IN_SUBQUERY = "SELECT count(), sum(k) FROM t WHERE k IN (SELECT number FROM numbers(500))"
JOIN = "SELECT count(), sum(a.k) FROM t AS a INNER JOIN t AS b ON a.k = b.k"


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        node.query("CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k")
        node.query("INSERT INTO t SELECT number FROM numbers(1000)")
        node.query("CREATE TABLE ice (c1 Int64) ENGINE = IcebergLocal('/var/lib/clickhouse/user_files/ice/')")
        for first in (0, 100):
            node.query(f"INSERT INTO ice SELECT number + {first} FROM numbers(100)", settings={"allow_insert_into_iceberg": 1})
        for user, settings in USERS.items():
            node.query(f"CREATE USER {user} IDENTIFIED WITH no_password {settings}")
        node.query(f"GRANT SELECT ON default.* TO {', '.join(USERS)}")
        node.query("CREATE SETTINGS PROFILE local_plan SETTINGS parallel_replicas_local_plan = 1")
        node.query("CREATE VIEW v AS SELECT k FROM t SETTINGS parallel_replicas_local_plan = 1")
        node.query("CREATE VIEW v_definer DEFINER = lp_user SQL SECURITY DEFINER AS SELECT k FROM t")
        node.query("CREATE VIEW v_none SQL SECURITY NONE AS SELECT k FROM t")
        yield cluster
    finally:
        cluster.shutdown()


def run(query, cluster_name, query_id=None, **settings):
    return node.query(
        query,
        settings={**PARALLEL_REPLICAS, "max_parallel_replicas": 2, "cluster_for_parallel_replicas": cluster_name, **settings},
        query_id=query_id or str(uuid.uuid4()),
    )


# The replicas that finished `query_id`. The initiator cancels a replica that is left when the read of the one-part table `t`
# is complete, so a coordinated read of `t` has 1 or 2. The body of a view with a definer is logged as a query of the definer:
# `user`, the user of the replicas, leaves it out.
def followers(query_id, user="%"):
    node.query("SYSTEM FLUSH LOGS query_log")
    return int(
        node.query(
            f"SELECT count() FROM system.query_log WHERE initial_query_id = '{query_id}' AND NOT is_initial_query AND type = 'QueryFinish' "
            f"AND user LIKE '{user}'"
        )
    )


def assert_refused(query, cluster_name, user, lost_settings, **settings):
    error = node.query_and_get_error(
        query, settings={**PARALLEL_REPLICAS, "max_parallel_replicas": 2, "cluster_for_parallel_replicas": cluster_name, **settings}
    )
    assert "SETTING_CONSTRAINT_VIOLATION" in error, error
    assert f"user '{user}' on this server do not allow the parallel replicas settings {lost_settings} that" in error, error


@pytest.mark.parametrize("plan_based", [0, 1])
def test_readonly_replica_user(plan_based):
    assert_refused(
        COUNT_AND_SUM,
        "ro_pr",
        "ro_user",
        "enable_parallel_replicas, parallel_replicas_for_non_replicated_merge_tree, parallel_replicas_local_plan",
        parallel_replicas_plan_based=plan_based,
    )


@pytest.mark.parametrize("plan_based", [0, 1])
def test_const_disabled_replica_user(plan_based):
    assert_refused(COUNT_AND_SUM, "const_pr", "const_user", "enable_parallel_replicas", parallel_replicas_plan_based=plan_based)


def test_const_local_plan_replica_user():
    # The replica would leave the answer from the column statistics to a local plan of the initiator that does not exist.
    assert_refused(COUNT_AND_SUM, "lp_pr", "lp_user", "parallel_replicas_local_plan")
    assert_refused("SELECT min(k), max(k), count() FROM t", "lp_pr", "lp_user", "parallel_replicas_local_plan")


def test_const_in_with_subquery_replica_user():
    assert_refused(IN_SUBQUERY, "inq_pr", "inq_user", "parallel_replicas_allow_in_with_subquery")


def test_readonly_replica_user_with_local_plan():
    error = node.query_and_get_error(
        COUNT_AND_SUM,
        settings={
            "enable_parallel_replicas": 1,
            "parallel_replicas_for_non_replicated_merge_tree": 1,
            "max_parallel_replicas": 3,
            "cluster_for_parallel_replicas": "ro_lp",
        },
    )
    assert "SETTING_CONSTRAINT_VIOLATION" in error, error
    assert (
        "user 'ro_user' on this server do not allow the parallel replicas settings "
        "enable_parallel_replicas, parallel_replicas_for_non_replicated_merge_tree that" in error
    ), error


@pytest.mark.parametrize("plan_based", [0, 1])
def test_replica_takes_initiator_defaults(plan_based):
    # The initiator does not change `max_parallel_replicas`, the profile of the replica user does.
    query_id = str(uuid.uuid4())
    settings = {**PARALLEL_REPLICAS, "cluster_for_parallel_replicas": "max1_pr", "parallel_replicas_plan_based": plan_based}
    assert node.query(COUNT_AND_SUM, settings=settings, query_id=query_id) == "1000\t499500\n"
    assert followers(query_id) in (1, 2)


@pytest.mark.parametrize(
    "source",
    [
        "(SELECT k FROM t SETTINGS parallel_replicas_local_plan = 1)",
        "(SELECT k FROM t SETTINGS profile = 'local_plan')",
        "v",
        "v_definer",
        "(SELECT k FROM v_none SETTINGS parallel_replicas_local_plan = 1)",
    ],
)
def test_nested_settings_do_not_change_topology(source):
    # With plan-based parallel replicas the replicas do not see the nested settings: they get a plan, not the query text.
    query_id = str(uuid.uuid4())
    query = f"SELECT count(), sum(k) FROM {source}"
    settings = {"parallel_replicas_plan_based": 0, "parallel_replicas_allow_view_over_mergetree": 1}
    assert run(query, "rw_pr", query_id=query_id, **settings) == "1000\t499500\n"
    assert followers(query_id, user="rw_user") in (1, 2)


@pytest.mark.parametrize("plan_based", [0, 1])
def test_plain_replica_user(plan_based):
    for query, result in ((COUNT_AND_SUM, "1000\t499500\n"), (IN_SUBQUERY, "500\t124750\n")):
        query_id = str(uuid.uuid4())
        assert run(query, "rw_pr", query_id=query_id, parallel_replicas_plan_based=plan_based) == result
        assert followers(query_id) in (1, 2)


@pytest.mark.parametrize("plan_based", [0, 1])
def test_replica_user_profile_with_initiator_values(plan_based):
    # The initiator does not send a value equal to one that the replica sent in its Hello.
    query_id = str(uuid.uuid4())
    assert run(COUNT_AND_SUM, "prof_pr", query_id=query_id, parallel_replicas_plan_based=plan_based) == "1000\t499500\n"
    assert followers(query_id) in (1, 2)


@pytest.mark.parametrize("plan_based", [0, 1])
def test_replica_user_profile_with_custom_key(plan_based):
    # A replica with a custom key reads both tables of a JOIN without the coordinator.
    query_id = str(uuid.uuid4())
    assert run(JOIN, "ck_pr", query_id=query_id, parallel_replicas_plan_based=plan_based) == "1000\t499500\n"
    assert followers(query_id) in (1, 2)
    assert_refused(JOIN, "ckc_pr", "ckc_user", "parallel_replicas_custom_key", parallel_replicas_plan_based=plan_based)


def test_readonly_replica_user_without_parallel_replicas():
    query_id = str(uuid.uuid4())
    assert run(COUNT_AND_SUM, "ro_pr", query_id=query_id, enable_parallel_replicas=0) == "1000\t499500\n"
    assert followers(query_id) == 0


def test_readonly_replica_user_reads_object_storage_tasks():
    # The replicas of a cluster table function take tasks from the initiator, not from a coordinator: they are not checked.
    query_id = str(uuid.uuid4())
    assert (
        node.query(
            "SELECT count(), sum(c1) FROM ice",
            settings={
                "enable_parallel_replicas": 1,
                "max_parallel_replicas": 2,
                "parallel_replicas_mode": "read_tasks",
                "parallel_replicas_local_plan": 0,
                "cluster_for_parallel_replicas": "ro_pr",
            },
            query_id=query_id,
        )
        == "200\t19900\n"
    )
    assert followers(query_id) == 2
