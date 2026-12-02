# pylint: disable=unused-argument
# pylint: disable=redefined-outer-name
# pylint: disable=line-too-long

import time
import uuid

import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)


def make_instance(name, *args, **kwargs):
    main_configs = kwargs.pop("main_configs", [])
    main_configs.append("configs/remote_servers.xml")
    user_configs = kwargs.pop("user_configs", [])
    user_configs.append("configs/users.xml")
    return cluster.add_instance(
        name,
        with_zookeeper=True,
        main_configs=main_configs,
        user_configs=user_configs,
        *args,
        **kwargs,
    )


# _n1/_n2 contains cluster with different <secret> -- should fail
# only n1 contains new_user
n1 = make_instance(
    "n1",
    main_configs=["configs/remote_servers_n1.xml"],
    user_configs=["configs/users.d/new_user.xml"],
)
n2 = make_instance("n2", main_configs=["configs/remote_servers_n2.xml"])

users = pytest.mark.parametrize(
    "user,password",
    [
        ("default", ""),
        ("nopass", ""),
        ("pass", "foo"),
    ],
)

users_with_remote_default = pytest.mark.parametrize(
    "user,password",
    [
        ("nopass", ""),
        ("pass", "foo"),
    ],
)


def generate_query_id():
    return str(uuid.uuid4())


def bootstrap():
    for n in list(cluster.instances.values()):
        n.query("DROP TABLE IF EXISTS data")
        n.query("DROP TABLE IF EXISTS data_from_buffer")
        n.query("DROP TABLE IF EXISTS dist")
        n.query("CREATE TABLE data (key Int) Engine=Memory()")
        n.query("CREATE TABLE data_from_buffer (key Int) Engine=Memory()")
        n.query(
            """
        CREATE TABLE dist_insecure AS data
        Engine=Distributed(insecure, currentDatabase(), data, key)
        """
        )
        n.query(
            """
        CREATE TABLE dist_secure AS data
        Engine=Distributed(secure, currentDatabase(), data, key)
        """
        )
        n.query(
            """
        CREATE TABLE dist_secure_from_buffer AS data_from_buffer
        Engine=Distributed(secure, currentDatabase(), data_from_buffer, key)
        """
        )
        n.query(
            """
        CREATE TABLE dist_secure_disagree AS data
        Engine=Distributed(secure_disagree, currentDatabase(), data, key)
        """
        )
        n.query(
            """
        CREATE TABLE dist_secure_buffer AS dist_secure_from_buffer
        Engine=Buffer(currentDatabase(), dist_secure_from_buffer,
            /* settings for manual flush only */
            1, /* num_layers */
            0, /* min_time, placeholder */
            0, /* max_time, placeholder */
            0, /* min_rows   */
            0, /* max_rows   */
            0, /* min_bytes  */
            0  /* max_bytes  */
        )
        """
        )
        n.query(
            """
        CREATE TABLE dist_over_dist_secure AS data
        Engine=Distributed(secure, currentDatabase(), dist_secure, key)
        """
        )


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        bootstrap()
        yield cluster
    finally:
        cluster.shutdown()


# @return -- [[user, initial_user]]
def get_query_user_info(node, query_pattern):
    node.query("SYSTEM FLUSH LOGS")
    lines = (
        node.query(
            """
    SELECT user, initial_user
    FROM system.query_log
    WHERE
        query LIKE '%{}%' AND
        query NOT LIKE '%system.query_log%' AND
        type = 'QueryFinish'
    """.format(
                query_pattern
            )
        )
        .strip()
        .split("\n")
    )
    lines = map(lambda x: x.split("\t"), lines)
    return list(lines)


# @return -- [user, initial_user]
def get_query_user_info_by_id(node, query_id):
    node.query("SYSTEM FLUSH LOGS")
    return (
        node.query(
            """
    SELECT user, initial_user
    FROM system.query_log
    WHERE
        query_id = '{}' AND
        type = 'QueryFinish'
    """.format(
                query_id
            )
        )
        .strip()
        .split("\t")
    )


def get_user_query_log_count_by_id(node, query_id, user, password=""):
    node.query("SYSTEM FLUSH LOGS")
    return int(
        node.query(
            """
    SELECT count()
    FROM system.user_query_log
    WHERE
        (query_id = '{query_id}' OR initial_query_id = '{query_id}') AND
        type = 'QueryFinish'
    """.format(
                query_id=query_id
            ),
            user=user,
            password=password,
        )
    )


# @return -- settings
def get_query_setting_on_shard(node, query_pattern, setting):
    node.query("SYSTEM FLUSH LOGS")
    return node.query(
        """
    SELECT Settings['{}']
    FROM system.query_log
    WHERE
        query LIKE '%{}%' AND
        NOT is_initial_query AND
        query NOT LIKE '%system.query_log%' AND
        type = 'QueryFinish'
    LIMIT 1
    """.format(
            setting, query_pattern
        )
    ).strip()


def test_insecure():
    n1.query("SELECT * FROM dist_insecure")


def test_insecure_insert_async():
    n1.query("TRUNCATE TABLE data")
    n1.query("INSERT INTO dist_insecure SELECT * FROM numbers(2)")
    n1.query("SYSTEM FLUSH DISTRIBUTED ON CLUSTER insecure dist_insecure")
    assert int(n1.query("SELECT count() FROM dist_insecure")) == 2
    n1.query("TRUNCATE TABLE data ON CLUSTER insecure")


def test_insecure_insert_sync():
    n1.query("TRUNCATE TABLE data")
    n1.query(
        "INSERT INTO dist_insecure SELECT * FROM numbers(2)",
        settings={"distributed_foreground_insert": 1},
    )
    assert int(n1.query("SELECT count() FROM dist_insecure")) == 2
    n1.query("TRUNCATE TABLE data ON CLUSTER secure")


def test_secure():
    n1.query("SELECT * FROM dist_secure")


def test_secure_insert_async():
    n1.query("TRUNCATE TABLE data")
    n1.query("INSERT INTO dist_secure SELECT * FROM numbers(2)")
    n1.query("SYSTEM FLUSH DISTRIBUTED ON CLUSTER secure dist_secure")
    assert int(n1.query("SELECT count() FROM dist_secure")) == 2
    n1.query("TRUNCATE TABLE data ON CLUSTER secure")


def test_secure_insert_sync():
    n1.query("TRUNCATE TABLE data")
    n1.query(
        "INSERT INTO dist_secure SELECT * FROM numbers(2)",
        settings={"distributed_foreground_insert": 1},
    )
    assert int(n1.query("SELECT count() FROM dist_secure")) == 2
    n1.query("TRUNCATE TABLE data ON CLUSTER secure")


# INSERT without initial_user
#
# Buffer() flush happens with global context, that does not have user
# And so Context::user/ClientInfo::current_user/ClientInfo::initial_user will be empty
#
# This is the regression test for the subsequent query that it
# will not use user from the previous query.
#
# The test a little bit complex, but I will try to explain:
# - first, we need to execute query with the readonly user (regualar SELECT),
#   and then we will execute INSERT, and if the bug is there, then INSERT will
#   use the user from SELECT and will fail (since you cannot do INSERT with
#   readonly=1/2)
#
# - the trick with generating random priority (via sed) is to avoid reusing
#   connection from n1 to n2 from another test (and we cannot simply use
#   another pool after ConnectionPoolFactory had been added [1].
#
#     [1]: https://github.com/ClickHouse/ClickHouse/pull/26318
#
#   We need at least one change in one of fields of the node/shard definition,
#   and this "priorirty" for us in this test.
#
# - after we will ensure that connection is really established from the context
#   of SELECT query, and that the connection will not be established from the
#   context of the INSERT query (but actually it is a no-op since the INSERT
#   will be done in background, due to distributed_foreground_insert=false by
#   default)
#
# - if the bug is there, then FLUSH DISTRIBUTED will fail, because it will go
#   from n1 to n2 using previous user.
#
# I hope that this will clarify something for the reader.
def test_secure_insert_buffer_async():
    # Change cluster definition so that the SELECT will always creates new connection
    priority = int(time.time())
    n1.exec_in_container(
        [
            "bash",
            "-c",
            f'sed -i "s#<priority>.*</priority>#<priority>{priority}</priority>#" /etc/clickhouse-server/config.d/remote_servers.xml',
        ]
    )
    n1.query("SYSTEM RELOAD CONFIG")
    # ensure that SELECT creates new connection (we need separate table for
    # this, so that separate distributed pool will be used)
    query_id = generate_query_id()
    n1.query("SELECT * FROM dist_secure_from_buffer", user="ro", query_id=query_id)
    assert n1.contains_in_log(
        "{" + query_id + "} <Trace> Connection (n2:9000): Connecting."
    )

    query_id = generate_query_id()
    n1.query(
        "INSERT INTO dist_secure_buffer SELECT * FROM numbers(2)", query_id=query_id
    )
    # ensure that INSERT does not creates new connection, so that it will use
    # previous connection that was instantiated with "ro" user (using
    # interserver secret)
    assert not n1.contains_in_log(
        "{" + query_id + "} <Trace> Connection (n2:9000): Connecting."
    )
    assert get_query_user_info_by_id(n1, query_id) == ["default", "default"]

    # And before the bug was fixed this query will fail with the following error:
    #
    #     Code: 164. DB::Exception: Received from 172.16.2.5:9000. DB::Exception: There was an error on [n1:9000]: Code: 164. DB::Exception: Received from n2:9000. DB::Exception: ro: Cannot execute query in readonly mode. (READONLY)
    n1.query("SYSTEM FLUSH DISTRIBUTED ON CLUSTER secure dist_secure_from_buffer")
    n1.query("OPTIMIZE TABLE dist_secure_buffer")
    n1.query("SYSTEM FLUSH DISTRIBUTED ON CLUSTER secure dist_secure_from_buffer")

    # Check user from which the INSERT on the remote node will be executed
    #
    # Incorrect example:
    #
    #    {2c55669f-71ad-48fe-98fa-7b475b80718e} <Debug> executeQuery: (from 172.16.1.1:44636, user: ro) INSERT INTO default.data_from_buffer (key) VALUES
    #
    # Correct example:
    #
    #    {2c55669f-71ad-48fe-98fa-7b475b80718e} <Debug> executeQuery: (from 0.0.0.0:0, user: ) INSERT INTO default.data_from_buffer (key) VALUES
    #
    assert n2.contains_in_log(
        "executeQuery: (from 0.0.0.0:0, user: ) INSERT INTO default.data_from_buffer (key) VALUES"
    )

    assert int(n1.query("SELECT count() FROM dist_secure_from_buffer")) == 2
    n1.query("TRUNCATE TABLE data_from_buffer ON CLUSTER secure")


def test_secure_disagree():
    with pytest.raises(QueryRuntimeException):
        n1.query("SELECT * FROM dist_secure_disagree")


def test_secure_disagree_insert():
    n1.query("TRUNCATE TABLE data")
    n1.query("INSERT INTO dist_secure_disagree SELECT * FROM numbers(2)")
    with pytest.raises(QueryRuntimeException):
        n1.query(
            "SYSTEM FLUSH DISTRIBUTED ON CLUSTER secure_disagree dist_secure_disagree"
        )
    # check that the connection will be re-established
    # IOW that we will not get "Unknown BlockInfo field"
    with pytest.raises(QueryRuntimeException):
        assert int(n1.query("SELECT count() FROM dist_secure_disagree")) == 0


def test_secret_added_on_reload_async_insert():
    """
    https://github.com/ClickHouse/ClickHouse/issues/136247: after a reload of remote_servers
    that adds a <secret>, background sends of an existing Distributed table use it, both for
    files queued before the reload and for rows inserted after it, once `default` is removed.
    """
    cluster_config = (
        "/etc/clickhouse-server/config.d/remote_servers_secret_on_reload.xml"
    )
    # Sorted after users.xml of this test, which defines `default`.
    remove_default_config = "/etc/clickhouse-server/users.d/zz_remove_default.xml"
    # The queued files carry the initial user, and the shard runs them as that user with the secret.
    auth = {"user": "pass", "password": "foo"}
    # Distributed table -> offset of its keys; odd keys go to the second shard, n2.
    tables = {"dist_secret_on_reload": 0, "dist_secret_on_reload_batch": 100}

    def set_cluster(secret):
        for n in (n1, n2):
            n.replace_config(
                cluster_config,
                f"<clickhouse><remote_servers><secret_on_reload>{secret}"
                "<node><host>n1</host><port>9000</port></node>"
                "<node><host>n2</host><port>9000</port></node>"
                "</secret_on_reload></remote_servers></clickhouse>",
            )

    def insert(table, start):
        n1.query(
            f"INSERT INTO {table} SELECT number + {start} FROM numbers(2)",
            settings={"distributed_foreground_insert": 0},
            **auth,
        )

    try:
        set_cluster("")
        for n in (n1, n2):
            n.query("SYSTEM RELOAD CONFIG", **auth)
            n.query(
                "CREATE TABLE data_secret_on_reload (key Int) ENGINE = Memory", **auth
            )
        for table in tables:
            n1.query(
                f"""
                CREATE TABLE {table} AS data_secret_on_reload
                ENGINE = Distributed(secret_on_reload, currentDatabase(), data_secret_on_reload, key)
                SETTINGS background_insert_batch = {int(table.endswith("_batch"))}
                """,
                **auth,
            )

        for table, offset in tables.items():
            insert(table, offset)
            n1.query(f"SYSTEM FLUSH DISTRIBUTED {table}", **auth)
            n1.query(f"SYSTEM STOP DISTRIBUTED SENDS {table}", **auth)
            insert(table, offset + 2)

        set_cluster("<secret>secret_on_reload</secret>")
        for n in (n1, n2):
            n.replace_config(
                remove_default_config,
                '<clickhouse><users><default remove="remove"/></users></clickhouse>',
            )
            n.query("SYSTEM RELOAD CONFIG", **auth)
            assert (
                n.query(
                    "SELECT count() FROM system.users WHERE name = 'default'", **auth
                )
                == "0\n"
            )

        for table, offset in tables.items():
            n1.query(f"SYSTEM START DISTRIBUTED SENDS {table}", **auth)
            n1.query(f"SYSTEM FLUSH DISTRIBUTED {table}", **auth)
            insert(table, offset + 4)
            n1.query(f"SYSTEM FLUSH DISTRIBUTED {table}", **auth)

        assert (
            n2.query("SELECT key FROM data_secret_on_reload ORDER BY key", **auth)
            == "1\n3\n5\n101\n103\n105\n"
        )
        assert (
            n1.query(
                "SELECT sum(data_files) FROM system.distribution_queue WHERE table LIKE 'dist_secret_on_reload%'",
                **auth,
            )
            == "0\n"
        )
    finally:
        for table in tables:
            n1.query(f"DROP TABLE IF EXISTS {table} SYNC", **auth)
        for n in (n1, n2):
            n.query("DROP TABLE IF EXISTS data_secret_on_reload SYNC", **auth)
            n.exec_in_container(["rm", "-f", remove_default_config, cluster_config])
            n.query("SYSTEM RELOAD CONFIG", **auth)


@users
def test_user_insecure_cluster(user, password):
    id_ = "query-dist_insecure-" + user + "-" + generate_query_id()
    n1.query(f"SELECT *, '{id_}' FROM dist_insecure", user=user, password=password)
    assert get_query_user_info(n1, id_)[0] == [
        user,
        user,
    ]  # due to prefer_localhost_replica
    assert get_query_user_info(n2, id_)[0] == ["default", user]


@users_with_remote_default
def test_user_query_log_insecure_cluster_uses_initial_user(user, password):
    id_ = "query-user_query_log-dist_insecure-" + user + "-" + generate_query_id()
    n1.query(
        f"SELECT *, '{id_}' FROM dist_insecure",
        user=user,
        password=password,
        query_id=id_,
    )

    # The forwarded query is a SECONDARY_QUERY on n2. Keep its operator attribution in
    # system.query_log, but do not expose that child row through the user's top-level query log.
    assert get_query_user_info(n2, id_)[0] == ["default", user]
    assert get_user_query_log_count_by_id(n2, id_, user, password) == 0
    assert get_user_query_log_count_by_id(n2, id_, "default") == 0

    # Read through the `insecure` cluster, n2 runs the query as `default` with `initial_user` = `user`,
    # so it must not return the top-level rows of `user`. The seed exists only on n2.
    seed_id = "query-user_query_log-seed-" + user + "-" + generate_query_id()
    n2.query("SELECT 1", user=user, password=password, query_id=seed_id)
    assert get_user_query_log_count_by_id(n2, seed_id, user, password) == 1
    assert (
        int(
            n1.query(
                f"SELECT count() FROM cluster('insecure', system.user_query_log) WHERE query_id = '{seed_id}' AND type = 'QueryFinish'",
                user=user,
                password=password,
            )
        )
        == 0
    )


@users
def test_user_secure_cluster(user, password):
    id_ = "query-dist_secure-" + user + "-" + generate_query_id()
    n1.query(f"SELECT *, '{id_}' FROM dist_secure", user=user, password=password)
    assert get_query_user_info(n1, id_)[0] == [user, user]
    assert get_query_user_info(n2, id_)[0] == [user, user]


@users
def test_per_user_inline_settings_insecure_cluster(user, password):
    id_ = "query-ddl-settings-dist_insecure-" + user + "-" + generate_query_id()
    n1.query(
        f"""
        SELECT *, '{id_}' FROM dist_insecure
        SETTINGS
            prefer_localhost_replica=0,
            max_memory_usage_for_user=1e9,
            max_untracked_memory=0
        """,
        user=user,
        password=password,
    )
    assert get_query_setting_on_shard(n1, id_, "max_memory_usage_for_user") == ""


@users
def test_per_user_inline_settings_secure_cluster(user, password):
    id_ = "query-ddl-settings-dist_secure-" + user + "-" + generate_query_id()
    n1.query(
        f"""
        SELECT *, '{id_}' FROM dist_secure
        SETTINGS
            prefer_localhost_replica=0,
            max_memory_usage_for_user=1e9,
            max_untracked_memory=0
        """,
        user=user,
        password=password,
    )
    assert int(get_query_setting_on_shard(n1, id_, "max_memory_usage_for_user")) == int(
        1e9
    )


@users
def test_per_user_protocol_settings_insecure_cluster(user, password):
    id_ = "query-protocol-settings-dist_insecure-" + user + "-" + generate_query_id()
    n1.query(
        f"SELECT *, '{id_}' FROM dist_insecure",
        user=user,
        password=password,
        settings={
            "prefer_localhost_replica": 0,
            "max_memory_usage_for_user": int(1e9),
            "max_untracked_memory": 0,
        },
    )
    assert get_query_setting_on_shard(n1, id_, "max_memory_usage_for_user") == ""


@users
def test_per_user_protocol_settings_secure_cluster(user, password):
    id_ = "query-protocol-settings-dist_secure-" + user + "-" + generate_query_id()
    n1.query(
        f"SELECT *, '{id_}' FROM dist_secure",
        user=user,
        password=password,
        settings={
            "prefer_localhost_replica": 0,
            "max_memory_usage_for_user": int(1e9),
            "max_untracked_memory": 0,
        },
    )
    assert int(get_query_setting_on_shard(n1, id_, "max_memory_usage_for_user")) == int(
        1e9
    )


def test_secure_cluster_distributed_over_distributed_different_users_remote():
    # With the local-replica optimization the read runs in new_user's session while remote()
    # stamps initial_user='default', so forwarding it over the cluster secret is rejected.
    error = n1.query_and_get_error(
        "SELECT * FROM remote('n1', currentDatabase(), dist_secure)",
        user="new_user",
        settings={"prefer_localhost_replica": 1},
    )
    assert "Refusing to forward a query over the cluster secret" in error

    # With the optimization off, remote() opens a real connection that authenticates 'default',
    # so initial_user==current_user=='default' and the query runs as 'default'.
    n1.query(
        "SELECT * FROM remote('n1', currentDatabase(), dist_secure)",
        user="new_user",
        settings={"prefer_localhost_replica": 0},
    )

    # new_user exists only on n1, so the secret forward to n2 fails there -- deeper than our
    # guard, with no stable error text, so only assert the query is rejected.
    assert n2.query_and_get_error(
        "SELECT * FROM remote('n1', currentDatabase(), dist_secure, 'new_user')"
    )

    # Also rejected: dist-over-dist on the secure cluster (new_user is still missing on n2).
    assert n1.query_and_get_error(
        "SELECT * FROM dist_over_dist_secure", user="new_user"
    )


def test_secure_cluster_distributed_over_distributed_different_users_cluster():
    id_ = "cluster-user" + "-" + generate_query_id()
    # serialize_query_plan is disabled because every replica is treated as local
    n1.query(
        f"SELECT *, '{id_}' FROM cluster(secure, currentDatabase(), dist_secure) settings serialize_query_plan = 0",
        user="nopass",
        settings={
            "prefer_localhost_replica": 0,
        },
    )
    assert get_query_user_info(n1, id_) == [["nopass", "nopass"]] * 4
    assert get_query_user_info(n2, id_) == [["nopass", "nopass"]] * 3
