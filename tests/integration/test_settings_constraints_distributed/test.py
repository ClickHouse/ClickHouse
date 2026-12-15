import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/config.d/remote_servers.xml"],
    user_configs=[
        "configs/users.d/allow_introspection_functions.xml",
        "configs/users.d/users.xml",
    ],
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/config.d/remote_servers.xml"],
    user_configs=[
        "configs/users.d/allow_introspection_functions.xml",
        "configs/users.d/users.xml",
    ],
)
distributed = cluster.add_instance(
    "distributed",
    main_configs=["configs/config.d/remote_servers.xml"],
    user_configs=[
        "configs/users.d/allow_introspection_functions.xml",
        "configs/users.d/users.xml",
    ],
    stay_alive=True,
)


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        for node in [node1, node2]:
            node.query("CREATE USER shard")
            node.query("GRANT ALL ON *.* TO shard")

        distributed.query("CREATE ROLE admin")
        distributed.query("GRANT ALL ON *.* TO admin")
        distributed.query(
            "CREATE TABLE shard_settings (name String, value String) ENGINE = Distributed(test_cluster, system, settings);"
        )

        yield cluster

    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def restart_distributed():
    # Magic: Distributed table tries to keep connections to shards open, and after changing shards' default settings
    # we need to reset connections to force the shards to reset sessions and therefore to reset current settings
    # to their new defaults.
    distributed.restart_clickhouse()


def test_select_clamps_settings():
    for node in [node1, node2]:
        node.query(
            "CREATE TABLE sometable_select (date Date, id UInt32, value Int32) ENGINE = MergeTree() ORDER BY id;"
        )
        node.query("INSERT INTO sometable_select VALUES (toDate('2010-01-10'), 1, 1)")

    distributed.query(
        "CREATE TABLE sometable_select (date Date, id UInt32, value Int32) ENGINE = MergeTree() ORDER BY id;"
    )
    distributed.query(
        "CREATE TABLE proxy_select (date Date, id UInt32, value Int32) ENGINE = Distributed(test_cluster, default, sometable_select, toUInt64(date));"
    )

    distributed.query(
        "CREATE USER normal DEFAULT ROLE admin SETTINGS max_memory_usage = 80000000"
    )
    distributed.query(
        "CREATE USER wasteful DEFAULT ROLE admin SETTINGS max_memory_usage = 2000000000"
    )
    distributed.query("CREATE USER readonly DEFAULT ROLE admin SETTINGS readonly = 1")
    node1.query(
        "ALTER USER shard SETTINGS max_memory_usage = 50000000 MIN 11111111 MAX 99999999"
    )
    node2.query("ALTER USER shard SETTINGS readonly = 1")

    # Check that shards doesn't throw exceptions on constraints violation
    query = "SELECT COUNT() FROM proxy_select"
    assert distributed.query(query) == "2\n"
    assert distributed.query(query, user="normal") == "2\n"
    assert distributed.query(query, user="wasteful") == "2\n"
    assert distributed.query(query, user="readonly") == "2\n"

    assert (
        distributed.query(query, settings={"max_memory_usage": 40000000, "readonly": 2})
        == "2\n"
    )
    assert (
        distributed.query(
            query, settings={"max_memory_usage": 3000000000, "readonly": 2}
        )
        == "2\n"
    )

    query = "SELECT COUNT() FROM remote('node{1,2}', 'default', 'sometable_select')"
    assert distributed.query(query) == "2\n"
    assert distributed.query(query, user="normal") == "2\n"
    assert distributed.query(query, user="wasteful") == "2\n"

    # Check that shards clamp passed settings.
    query = "SELECT hostName() as host, name, value FROM shard_settings WHERE name = 'max_memory_usage' OR name = 'readonly' ORDER BY host, name, value"
    assert (
        distributed.query(query) == "node1\tmax_memory_usage\t50000000\n"
        "node1\treadonly\t0\n"
        "node2\tmax_memory_usage\t0\n"
        "node2\treadonly\t1\n"
    )
    assert (
        distributed.query(query, user="normal") == "node1\tmax_memory_usage\t80000000\n"
        "node1\treadonly\t0\n"
        "node2\tmax_memory_usage\t0\n"
        "node2\treadonly\t1\n"
    )
    assert (
        distributed.query(query, user="wasteful")
        == "node1\tmax_memory_usage\t99999999\n"
        "node1\treadonly\t0\n"
        "node2\tmax_memory_usage\t0\n"
        "node2\treadonly\t1\n"
    )
    assert (
        distributed.query(query, user="readonly")
        == "node1\tmax_memory_usage\t50000000\n"
        "node1\treadonly\t1\n"
        "node2\tmax_memory_usage\t0\n"
        "node2\treadonly\t1\n"
    )

    # Value below node1's MIN constraint (11111111) so the shard clamps it to MIN;
    # must still leave the initiator enough headroom to run the system.settings
    # query itself (~1-2 MiB peak).
    assert (
        distributed.query(query, settings={"max_memory_usage": 10000000})
        == "node1\tmax_memory_usage\t11111111\n"
        "node1\treadonly\t0\n"
        "node2\tmax_memory_usage\t0\n"
        "node2\treadonly\t1\n"
    )
    assert (
        distributed.query(query, settings={"max_memory_usage": 40000000, "readonly": 2})
        == "node1\tmax_memory_usage\t40000000\n"
        "node1\treadonly\t2\n"
        "node2\tmax_memory_usage\t0\n"
        "node2\treadonly\t1\n"
    )
    assert (
        distributed.query(
            query, settings={"max_memory_usage": 3000000000, "readonly": 2}
        )
        == "node1\tmax_memory_usage\t99999999\n"
        "node1\treadonly\t2\n"
        "node2\tmax_memory_usage\t0\n"
        "node2\treadonly\t1\n"
    )


def test_insert_clamps_settings():
    for node in [node1, node2]:
        node.query(
            "CREATE TABLE sometable_insert (date Date, id UInt32, value Int32) ENGINE = MergeTree() ORDER BY id;"
        )
        node.query("INSERT INTO sometable_insert VALUES (toDate('2010-01-10'), 1, 1)")

    distributed.query(
        "CREATE TABLE proxy_insert (date Date, id UInt32, value Int32) ENGINE = Distributed(test_cluster, default, sometable_insert, toUInt64(date));"
    )

    node1.query(
        "ALTER USER shard SETTINGS max_memory_usage = 50000000 MIN 11111111 MAX 99999999"
    )
    node2.query(
        "ALTER USER shard SETTINGS max_memory_usage = 50000000 MIN 11111111 MAX 99999999"
    )

    distributed.query("INSERT INTO proxy_insert VALUES (toDate('2020-02-20'), 2, 2)")
    distributed.query(
        "INSERT INTO proxy_insert VALUES (toDate('2020-02-21'), 2, 2)",
        settings={"max_memory_usage": 5000000},
    )
    distributed.query("SYSTEM FLUSH DISTRIBUTED proxy_insert")
    # settings serialize_query_plan=0 because default.sometable_insert does not exist on distributed node.
    assert_eq_with_retry(distributed, "SELECT COUNT() FROM proxy_insert settings serialize_query_plan=0", "4")


def test_aggregation_method_pinned_by_remote_user():
    # Two-level aggregation numbers its buckets by the hash of the method of the key, and the initiator of a
    # distributed query merges the buckets of all servers by their numbers. The initiator passes the settings that
    # choose the method, `enable_packed_string_keys_in_aggregation` and
    # `enable_fixed_and_packed_string_keys_in_aggregation`, to the remote servers. A remote server whose settings
    # constraints keep another value disables two-level aggregation for the query: it sends single-level blocks,
    # and the initiator splits them into buckets with its own method.
    #
    # The shard 127.0.0.1 runs in the process of the initiator, with its settings. The shard `node1` runs as a
    # user whose profile pins both settings to 0 as `READONLY`. The strings take 12 bytes, a length at which the
    # packed and the legacy methods of a single `String` key put a key into different buckets. The two methods of
    # fixed-width keys and one `String` key do so at any length. Each of the first two queries enables one of the
    # settings, which the remote user cannot follow, and passes the pinned value of the other; the third one
    # passes the pinned values of both. A key split between two buckets would be counted twice, so a query would
    # return about 8000 groups instead of 4000. The remote server aggregates in one level only when its
    # constraints changed a value.
    user = "user_05623"
    profile = "profile_05623"
    try:
        node1.query(
            f"CREATE SETTINGS PROFILE {profile} SETTINGS "
            "enable_packed_string_keys_in_aggregation = 0 READONLY, enable_fixed_and_packed_string_keys_in_aggregation = 0 READONLY"
        )
        node1.query(f"CREATE USER {user} SETTINGS PROFILE '{profile}'")
        for node in [distributed, node1]:
            node.query("CREATE TABLE t_05623 (k UInt32, s String) ENGINE = Memory")
            node.query(
                "INSERT INTO t_05623 SELECT number % 4000, leftPad(toString(number % 4000), 12, '0') FROM numbers(100000)"
            )
        node1.query(f"GRANT SELECT ON default.t_05623 TO {user}")

        cases = [
            (
                "single String key",
                "s",
                "enable_packed_string_keys_in_aggregation = 1, enable_fixed_and_packed_string_keys_in_aggregation = 0",
                "0",
            ),
            (
                "fixed-width keys and a String key",
                "k, s",
                "enable_packed_string_keys_in_aggregation = 0, enable_fixed_and_packed_string_keys_in_aggregation = 1",
                "0",
            ),
            (
                "settings agree",
                "k, s",
                "enable_packed_string_keys_in_aggregation = 0, enable_fixed_and_packed_string_keys_in_aggregation = 0",
                "1",
            ),
        ]
        query_ids = []
        for label, keys, method_settings, _ in cases:
            query_id = f"test_05623_{uuid.uuid4().hex}"
            query_ids.append(query_id)
            # The tables convert to two levels at the first key, and `max_bytes_before_external_group_by` lets the
            # aggregation of a single stream convert too.
            assert (
                distributed.query(
                    f"""
                    SELECT count(), sum(c)
                    FROM (SELECT {keys}, count() AS c FROM remote('127.0.0.1:9000,node1:9000', default, t_05623, '{user}') GROUP BY {keys})
                    SETTINGS {method_settings}, prefer_localhost_replica = 1, serialize_query_plan = 0,
                        distributed_aggregation_memory_efficient = 1, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1,
                        max_bytes_before_external_group_by = 1000000000, max_bytes_ratio_before_external_group_by = 0
                    """,
                    query_id=query_id,
                )
                == "4000\t200000\n"
            ), label

        # Whether the aggregations of the initiator and of the remote server converted their tables to two levels.
        distributed.query("SYSTEM FLUSH LOGS query_log")
        node1.query("SYSTEM FLUSH LOGS query_log")
        for (label, _, _, remote_converted), query_id in zip(cases, query_ids):
            assert (
                distributed.query(
                    "SELECT ProfileEvents['AggregationConvertedToTwoLevel'] > 0 FROM system.query_log "
                    f"WHERE type = 'QueryFinish' AND is_initial_query AND query_id = '{query_id}'"
                )
                == "1\n"
            ), label
            assert (
                node1.query(
                    "SELECT countIf(ProfileEvents['AggregationConvertedToTwoLevel'] > 0) > 0 FROM system.query_log "
                    f"WHERE type = 'QueryFinish' AND query_kind = 'Select' AND NOT is_initial_query AND initial_query_id = '{query_id}'"
                )
                == f"{remote_converted}\n"
            ), label
    finally:
        distributed.query("DROP TABLE IF EXISTS t_05623")
        node1.query("DROP TABLE IF EXISTS t_05623")
        node1.query(f"DROP USER IF EXISTS {user}")
        node1.query(f"DROP SETTINGS PROFILE IF EXISTS {profile}")


def test_distributed_group_by_two_level_disabled_shard_spill():
    # The constraint of the user of the remote shard changes an aggregation method setting of the initiator, so a
    # secondary query of this user disables two-level aggregation and must send single-level blocks. The local shard
    # (127.0.0.1) runs inside the initial query, with the packed method and two-level aggregation, and spills by the
    # soft limit of the workload. The remote shard (`node1`) runs under a workload with the same limits, and neither
    # writes a part nor reports reclaimable memory.
    user = "u_05899"
    workload = "w_05899"
    created_resources = []
    try:
        for node in [distributed, node1]:
            # A server has a single memory reservation resource: reuse an existing one.
            if not node.query(
                "SELECT name FROM system.resources WHERE unit = 'MemoryByte'"
            ).strip():
                node.query("CREATE RESOURCE memory_05899 (MEMORY RESERVATION)")
                created_resources.append(node)
            # `t_05899` is read in its four stored blocks: a spill request is served between blocks, and few blocks
            # keep the spills few. The first part of `tp_05899` has no projection, the others have it.
            # With larger granules each part of `tp_05899` is read as one block, so the spill request may come too late.
            node.query(
                """
                CREATE TABLE t_05899 (k UInt32, s String) ENGINE = Memory;
                INSERT INTO t_05899 SELECT number % 20000, if(number % 5 = 0, '', concat('s', toString(number % 7))) FROM numbers(100000)
                    SETTINGS max_block_size = 25000, max_insert_threads = 1;
                CREATE TABLE tp_05899 (k UInt32, s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
                SYSTEM STOP MERGES tp_05899;
                INSERT INTO tp_05899 SELECT * FROM t_05899;
                ALTER TABLE tp_05899 ADD PROJECTION p (SELECT k, s, count() GROUP BY k, s);
                INSERT INTO tp_05899 SELECT k, s FROM t_05899, numbers(3) AS n
                    SETTINGS max_insert_threads = 1, min_insert_block_size_rows = 400000, min_insert_block_size_bytes = 0;
                """
            )
            node.query(
                f"CREATE WORKLOAD {workload} SETTINGS max_memory = '1Gi', max_memory_before_spill = '4Mi'"
            )
        node1.query(
            f"CREATE USER {user} IDENTIFIED WITH no_password SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0 CONST"
        )
        node1.query(f"GRANT SELECT ON default.t_05899 TO {user}")
        node1.query(f"GRANT SELECT ON default.tp_05899 TO {user}")

        # The only spill trigger is the workload soft limit. The memory scheduler requests a spill asynchronously:
        # a pause between the blocks lets the request arrive before an aggregation consumes its last block.
        common_settings = """prefer_localhost_replica = 1, serialize_query_plan = 0,
            enable_fixed_and_packed_string_keys_in_aggregation = 1, group_by_two_level_threshold = 1,
            group_by_two_level_threshold_bytes = 1, max_bytes_before_external_group_by = 0,
            max_bytes_ratio_before_external_group_by = 0, enable_adaptive_aggregator = 0,
            enable_adaptive_memory_spill_scheduler = 0, collect_hash_table_stats_during_aggregation = 0,
            min_bytes_to_spill = 1048576, max_threads = 2"""
        comment_prefix = f"test_05899_{uuid.uuid4().hex}"

        def run(run_name, table, settings):
            return distributed.query(
                f"""
                SELECT count(), sum(c), min(c), max(c) FROM (SELECT k, s, count() AS c
                    FROM remote('127.0.0.1:9000,node1:9000', default, {table}, '{user}', '')
                    WHERE NOT sleepEachRow(0.00001) GROUP BY k, s)
                SETTINGS {common_settings}, {settings}
                """,
                settings={
                    "workload": workload,
                    "log_comment": f"{comment_prefix}_{run_name}",
                },
            )

        for m in [0, 1]:
            assert (
                run(
                    f"dist{m}",
                    "t_05899",
                    f"distributed_aggregation_memory_efficient = {m}, max_block_size = 2000",
                )
                == "84000\t200000\t2\t10\n"
            )
        # The aggregate projection step.
        assert (
            run(
                "proj",
                "tp_05899",
                "distributed_aggregation_memory_efficient = 0, optimize_use_projections = 1, "
                "force_optimize_projection = 1, max_block_size = 65536",
            )
            == "84000\t800000\t8\t40\n"
        )

        distributed.query("SYSTEM FLUSH LOGS query_log")
        node1.query("SYSTEM FLUSH LOGS query_log")

        # Every initial query spilled.
        assert (
            distributed.query(
                f"""
                SELECT substring(log_comment, length('{comment_prefix}') + 2) AS run, ProfileEvents['ExternalAggregationWritePart'] > 0
                FROM system.query_log
                WHERE log_comment LIKE '{comment_prefix}\\_%' AND is_initial_query AND type = 'QueryFinish'
                ORDER BY run
                """
            )
            == "dist0\t1\ndist1\t1\nproj\t1\n"
        )

        # The remote shard ran as the constrained user, with two-level aggregation disabled, and neither wrote a part
        # nor reported reclaimable memory.
        assert (
            node1.query(
                f"""
                SELECT substring(log_comment, length('{comment_prefix}') + 2) AS run, user = '{user}',
                    Settings['group_by_two_level_threshold'], ProfileEvents['ExternalAggregationWritePart'],
                    ProfileEvents['MemoryReservationReclaimableBytes']
                FROM system.query_log
                WHERE log_comment LIKE '{comment_prefix}\\_%' AND NOT is_initial_query AND type = 'QueryFinish'
                ORDER BY run
                """
            )
            == "dist0\t1\t0\t0\t0\ndist1\t1\t0\t0\t0\nproj\t1\t0\t0\t0\n"
        )

        assert (
            node1.query(
                "SELECT count() > 0 FROM (EXPLAIN SELECT k, s, count() FROM tp_05899 GROUP BY k, s SETTINGS optimize_use_projections = 1) "
                "WHERE explain ILIKE '%AggregatingProjection%'"
            )
            == "1\n"
        )
    finally:
        for node in [distributed, node1]:
            node.query(f"DROP WORKLOAD IF EXISTS {workload}")
            node.query("DROP TABLE IF EXISTS t_05899")
            node.query("DROP TABLE IF EXISTS tp_05899")
        node1.query(f"DROP USER IF EXISTS {user}")
        for node in created_resources:
            node.query("DROP RESOURCE IF EXISTS memory_05899")


def test_async_insert_reset_setting_on_remote_user():
    # A materialized view pushes to `remote` tables that insert into `node1` as two users, whose profiles set
    # `async_insert` to 0 and to 1. An `async_insert = DEFAULT` of the initial insert resets the setting, so each
    # remote user runs its insert with the value of its own profile.
    sync_user = "sync_user_03748"
    async_user = "async_user_03748"
    try:
        node1.query(
            f"CREATE USER {sync_user} HOST ANY IDENTIFIED WITH NO_PASSWORD SETTINGS async_insert = 0"
        )
        node1.query(
            f"CREATE USER {async_user} HOST ANY IDENTIFIED WITH NO_PASSWORD SETTINGS async_insert = 1"
        )
        node1.query(
            "CREATE TABLE target_table_03748 (id UInt64, data String) ENGINE = MergeTree ORDER BY id"
        )
        node1.query(f"GRANT ALL ON default.target_table_03748 TO {sync_user}")
        node1.query(f"GRANT ALL ON default.target_table_03748 TO {async_user}")

        distributed.query(
            f"""
            CREATE TABLE source_table_03748 (id UInt64, data String) ENGINE = MergeTree ORDER BY id;
            CREATE TABLE target_table_remote_sync_03748 (id UInt64, data String)
                AS remote('node1:9000', default, 'target_table_03748', '{sync_user}');
            CREATE TABLE target_table_remote_async_03748 (id UInt64, data String)
                AS remote('node1:9000', default, 'target_table_03748', '{async_user}');
            CREATE MATERIALIZED VIEW async_insert_mv_03748 TO target_table_remote_async_03748 AS SELECT * FROM source_table_03748;
            CREATE MATERIALIZED VIEW sync_insert_mv_03748 TO target_table_remote_sync_03748 AS SELECT * FROM source_table_03748;
            """
        )

        # Pin the busy wait: the test checks which inserts end up asynchronous, not how long they are batched.
        settings = {
            "handshake_timeout_ms": 60000,
            "async_insert_use_adaptive_busy_timeout": 0,
            "async_insert_busy_timeout_ms": 1,
        }
        # One insert of each type.
        distributed.query(
            "INSERT INTO source_table_03748 (id, data) SETTINGS async_insert = DEFAULT VALUES (1, 'test1'), (2, 'test2'), (3, 'test3')",
            settings=settings,
        )
        # One insert of each type.
        distributed.query(
            "INSERT INTO source_table_03748 (id, data) SETTINGS async_insert = 1 VALUES (4, 'test4'), (5, 'test5'), (6, 'test6')",
            settings=settings,
        )
        # Both inserts are synchronous, so 2 asynchronous and 4 synchronous inserts in total.
        distributed.query(
            "INSERT INTO source_table_03748 (id, data) SETTINGS async_insert = 0 VALUES (7, 'test7'), (8, 'test8'), (9, 'test9')",
            settings=settings,
        )

        node1.query("SYSTEM FLUSH LOGS query_log")
        assert (
            node1.query(
                f"""
                SELECT count() FROM system.query_log
                WHERE query_kind = 'Insert' AND type = 'QueryFinish'
                    AND user IN ('{sync_user}', '{async_user}') AND tables = ['default.target_table_03748']
                GROUP BY Settings['async_insert']
                ORDER BY count() ASC
                """
            )
            == "2\n4\n"
        )
        assert node1.query("SELECT * FROM target_table_03748 ORDER BY id") == "".join(
            f"{i}\ttest{i}\n{i}\ttest{i}\n" for i in range(1, 10)
        )
    finally:
        distributed.query(
            """
            DROP TABLE IF EXISTS async_insert_mv_03748;
            DROP TABLE IF EXISTS sync_insert_mv_03748;
            DROP TABLE IF EXISTS target_table_remote_sync_03748;
            DROP TABLE IF EXISTS target_table_remote_async_03748;
            DROP TABLE IF EXISTS source_table_03748;
            """
        )
        node1.query("DROP TABLE IF EXISTS target_table_03748")
        node1.query(f"DROP USER IF EXISTS {sync_user}, {async_user}")
