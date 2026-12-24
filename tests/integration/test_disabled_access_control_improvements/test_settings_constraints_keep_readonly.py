import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/config.d/disable_access_control_improvements.xml"],
)


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


# https://github.com/ClickHouse/ClickHouse/issues/142729
# Without `settings_constraints_replace_previous` a child profile that adds a `MAX` keeps the `READONLY` of its parent.
def test_child_profile_keeps_parent_readonly():
    node.query(
        "CREATE SETTINGS PROFILE p_readonly SETTINGS max_threads READONLY;"
        "CREATE SETTINGS PROFILE p_max SETTINGS PROFILE p_readonly, max_threads MAX 100;"
        "CREATE USER u_readonly SETTINGS PROFILE p_readonly;"
        "CREATE USER u_max SETTINGS PROFILE p_max;"
    )

    try:
        for user in ["u_readonly", "u_max"]:
            assert (
                node.query(
                    "SELECT readonly FROM system.settings WHERE name = 'max_threads'",
                    user=user,
                )
                == "1\n"
            )
            assert "SETTING_CONSTRAINT_VIOLATION" in node.query_and_get_error(
                "SET max_threads = 3", user=user
            )
    finally:
        node.query(
            "DROP USER IF EXISTS u_readonly, u_max;"
            "DROP SETTINGS PROFILE IF EXISTS p_max, p_readonly;"
        )
