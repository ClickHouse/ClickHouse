import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance("node1")
node2 = cluster.add_instance("node2")
node256 = cluster.add_instance(
    "node256",
    image="clickhouse/clickhouse-server",
    tag="25.6",
    with_installed_binary=True,
)
# A release that has `enable_packed_string_keys_in_aggregation` (revision 54489 or above) but predates
# `enable_fixed_and_packed_string_keys_in_aggregation` (below revision 54497).
node268 = cluster.add_instance(
    "node268",
    image="clickhouse/clickhouse-server",
    tag="26.8",
    with_installed_binary=True,
)
# A release that serializes the `String` values inside the keys of `GROUP BY` with a zero byte at the end
# (its `serialize_string_in_memory_with_zero_byte` setting is on by default) and is at revision 54497:
# the last boundary of `DBMS_MIN_REVISION_WITH_CURRENT_AGGREGATION_VARIANT_SELECTION_METHOD` before
# the one of the keys without the byte. It also uses `nullable_prealloc_serialized` for a nullable key
# (below revision 54512).
node2611 = cluster.add_instance(
    "node2611",
    image="clickhouse/clickhouse-server",
    tag="26.11",
    with_installed_binary=True,
)
# A current server whose `default` profile disables the setting - the value is not
# compiled-in, not sent with any query, and exists only as a server-side default.
node_disabled_by_profile = cluster.add_instance(
    "node_disabled_by_profile",
    user_configs=["configs/users_packed_keys_disabled.xml"],
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def test_string_aggregation_compatibility(started_cluster):
    # A number and two strings: the keys of the serialized method on every server. A current server
    # serializes the strings inside such a key without a zero byte at the end, and the older ones with
    # it: the 25.6 node keeps the byte after every value of a `String` column, and the 26.11 node adds
    # it because of its `serialize_string_in_memory_with_zero_byte` setting. The hash of the serialized
    # key numbers the two-level buckets, so servers below revision 54500 are fenced off by
    # `DBMS_MIN_REVISION_WITH_CURRENT_AGGREGATION_VARIANT_SELECTION_METHOD`: the initiator zeroes the
    # two-level thresholds for them, and a current shard answering an older initiator disables
    # two-level aggregation itself. Without the fence, the same key lands in different buckets on the
    # two servers and comes back twice (20000 instead of 10000). The 26.11 node is at revision 54497,
    # the previous boundary, so revision 54500 alone fences it off. The 25.6 node is below the previous
    # boundaries as well, so it would pass without that revision.
    def create_tables(table, node, other_node_name):
        node.query(
            f"DROP TABLE IF EXISTS {table} SYNC; CREATE TABLE {table} (id UInt64, s1 String, s2 LowCardinality(String)) ENGINE = MergeTree ORDER BY id"
        )
        node.query(
            f"INSERT INTO {table} SELECT number, 'somestring', 'somestring' FROM numbers(10000)"
        )
        node.query(
            f"CREATE TABLE IF NOT EXISTS dist_{table} (id UInt64, s1 String, s2 LowCardinality(String)) AS remote('{other_node_name}', 'default.{table}', 'default', '')"
        )
        node.query(
            f"CREATE TABLE IF NOT EXISTS global_{table} (id UInt64, s1 String, s2 LowCardinality(String)) ENGINE = Merge('default', '.*{table}')"
        )

    def run_query(table, node):
        return int(
            node.query(
                f"""
        SELECT count()
        FROM
        (
            SELECT
                id,
                s1,
                s2
            FROM global_{table}
            GROUP BY ALL
        )""",
                settings={"group_by_two_level_threshold": 1},
            )
        )

    for old_node in (node256, node2611):
        table = f"repro1_{old_node.name}"
        create_tables(table, node1, other_node_name=old_node.name)
        create_tables(table, old_node, other_node_name=node1.name)
        assert run_query(table, node1) == 10000
        assert run_query(table, old_node) == 10000


def test_string_aggregation_compatibility_with_spill(started_cluster):
    # The fence of the test above zeroes the two-level thresholds, but a spill to disk by the memory
    # reservation of a workload converts the table to two-level regardless of them, and the external
    # merge sends numbered buckets. A current shard answering an older initiator drops these numbers,
    # and a current initiator drops them from the blocks of an older shard: both sides split such
    # blocks into buckets themselves. Without that, the same key comes back twice.
    def prepare(node, other_node_name):
        node.query(
            "DROP TABLE IF EXISTS repro_spill SYNC; CREATE TABLE repro_spill (id UInt64, s1 String, s2 String) ENGINE = MergeTree ORDER BY tuple()"
        )
        node.query(
            "INSERT INTO repro_spill SELECT number, repeat('x', 64), repeat('y', 64) FROM numbers(100000)"
        )
        node.query(
            f"CREATE TABLE IF NOT EXISTS dist_repro_spill (id UInt64, s1 String, s2 String) AS remote('{other_node_name}', 'default.repro_spill', 'default', '')"
        )
        node.query(
            "CREATE TABLE IF NOT EXISTS global_repro_spill (id UInt64, s1 String, s2 String) ENGINE = Merge('default', '.*repro_spill')"
        )
        node.query("CREATE RESOURCE IF NOT EXISTS memory_spill (MEMORY RESERVATION)")
        node.query(
            "CREATE WORKLOAD IF NOT EXISTS spill_workload SETTINGS max_memory = '2Gi', max_memory_before_spill = '1Mi'"
        )

    prepare(node1, other_node_name=node2611.name)
    prepare(node2611, other_node_name=node1.name)

    for initiator in (node1, node2611):
        for memory_efficient in (0, 1):
            result = initiator.query(
                "SELECT count(), sum(c) FROM (SELECT id, s1, s2, count() AS c FROM global_repro_spill GROUP BY id, s1, s2)",
                settings={
                    "workload": "spill_workload",
                    "group_by_two_level_threshold": 1,
                    "group_by_two_level_threshold_bytes": 1,
                    "max_bytes_before_external_group_by": 0,
                    "max_bytes_ratio_before_external_group_by": 0,
                    "min_bytes_to_spill": 1048576,
                    "max_threads": 2,
                    "distributed_aggregation_memory_efficient": memory_efficient,
                },
            )
            assert result == "100000\t200000\n", (initiator.name, memory_efficient)


def test_single_string_key_aggregation_compatibility(started_cluster):
    # Unlike the test above, which groups by `(id, s1, s2)` and therefore goes through the
    # multi-key serialized aggregation path, this test groups by a single plain `String`
    # key. That is exactly the path `PackedStringRef` replaces (the `key_string` /
    # `key_string_two_level` variants), so it directly exercises the code this PR changes.
    #
    # The column mixes short keys that fit inline in a `PackedStringRef` (<= 11 bytes) with
    # longer keys that spill to an out-of-line pointer (> 11 bytes), covering both
    # representations. There are 1000 distinct keys, duplicated on both the new and the old
    # (25.6) server; correct cross-version two-level aggregation must deduplicate them to
    # 1000. A bucketing mismatch between versions would inflate the result (e.g. to 2000).
    def create_tables(node, other_node_name):
        node.query(
            "DROP TABLE IF EXISTS repro3 SYNC; CREATE TABLE repro3 (s String) ENGINE = MergeTree ORDER BY s"
        )
        node.query(
            "INSERT INTO repro3 SELECT concat('k', toString(number % 500)) FROM numbers(5000)"
        )
        node.query(
            "INSERT INTO repro3 SELECT concat('long_string_key_', toString(number % 500)) FROM numbers(5000)"
        )
        node.query(
            f"CREATE TABLE IF NOT EXISTS dist_repro3 (s String) AS remote('{other_node_name}', 'default.repro3', 'default', '')"
        )
        node.query(
            "CREATE TABLE IF NOT EXISTS global_repro3 (s String) ENGINE = Merge('default', '.*repro3')"
        )

    create_tables(node1, other_node_name=node256.name)
    create_tables(node256, other_node_name=node1.name)

    def run_query(node):
        return int(
            node.query(
                """
        SELECT count()
        FROM
        (
            SELECT s
            FROM global_repro3
            GROUP BY s
        )""",
                settings={"group_by_two_level_threshold": 1},
            )
        )

    assert run_query(node1) == 1000
    assert run_query(node256) == 1000


def test_packed_string_keys_setting(started_cluster):
    # `enable_packed_string_keys_in_aggregation=0` falls back to the legacy
    # `StringHashTable`-based method for a single `String` key. The setting propagates
    # with the query, so distributed two-level aggregation must stay self-consistent:
    # remote shards bucket with the legacy hash and the initiator splits any stray
    # single-level blocks the same way (the merge-only `Aggregator::Params` wiring).
    def create_tables(table, node, other_node_name):
        node.query(
            f"DROP TABLE IF EXISTS {table} SYNC; CREATE TABLE {table} (s String) ENGINE = MergeTree ORDER BY s"
        )
        node.query(
            f"INSERT INTO {table} SELECT concat('k', toString(number % 500)) FROM numbers(5000)"
        )
        node.query(
            f"INSERT INTO {table} SELECT concat('long_string_key_', toString(number % 500)) FROM numbers(5000)"
        )
        node.query(
            f"CREATE TABLE IF NOT EXISTS dist_{table} (s String) AS remote('{other_node_name}', 'default.{table}', 'default', '')"
        )
        node.query(
            f"CREATE TABLE IF NOT EXISTS global_{table} (s String) ENGINE = Merge('default', '.*{table}')"
        )

    def run_query(table, node, extra_settings={}):
        return int(
            node.query(
                f"""
        SELECT count()
        FROM
        (
            SELECT s
            FROM global_{table}
            GROUP BY s
        )""",
                settings={"group_by_two_level_threshold": 1} | extra_settings,
            )
        )

    # Both servers are current: legacy two-level bucketing must agree between the
    # remote shard and the initiator.
    create_tables("repro4", node1, other_node_name=node2.name)
    create_tables("repro4", node2, other_node_name=node1.name)
    for initiator in (node1, node2):
        assert (
            run_query(
                "repro4",
                initiator,
                extra_settings={"enable_packed_string_keys_in_aggregation": 0},
            )
            == 1000
        )

    # Mixed with an old (25.6) server that does not know the setting: it is not
    # IMPORTANT, so the old server skips it with a warning, uses its own (legacy)
    # method, and the result must still be correct. Initiate from the new server
    # only - the old one would reject the unknown setting coming from the client.
    #
    # An old server cannot follow the setting, so servers below revision 54489 are
    # fenced off by DBMS_MIN_REVISION_WITH_CURRENT_AGGREGATION_VARIANT_SELECTION_METHOD:
    # the initiator zeroes the two-level thresholds for them and re-buckets their
    # single-level blocks itself. The 25.6 node exercises that path for both setting
    # values. A peer that has the packed method but not the setting (a 26.8 master
    # snapshot between #110573 and this change, advertising revision 54488) takes the
    # same fenced path, but no released image pins that state, so it cannot be tested
    # directly here.
    create_tables("repro5", node1, other_node_name=node256.name)
    create_tables("repro5", node256, other_node_name=node1.name)
    for packed in (0, 1):
        assert (
            run_query(
                "repro5",
                node1,
                extra_settings={"enable_packed_string_keys_in_aggregation": packed},
            )
            == 1000
        )


def test_packed_string_keys_default_propagation(started_cluster):
    # The initiator's *effective* value of `enable_packed_string_keys_in_aggregation`
    # must reach the remote servers even when nobody mentions the setting in the query:
    # two current peers whose server-side defaults disagree would otherwise silently
    # pick different hash methods and mis-merge two-level buckets under
    # `distributed_aggregation_memory_efficient`. `MultiplexedConnections::sendQuery`
    # and `HedgedConnections::sendQuery` therefore force the setting into the changed
    # set before sending it.
    #
    # This arm discriminates exactly that path: the initiator (node1) sits on the
    # compiled-in default, which is *unchanged*, so the ordinary changed-settings
    # serialization would send nothing, while the shard's own `default` profile turns
    # the setting off (a profile default is marked changed and would propagate through
    # the ordinary path on its own, so putting the `0` on the initiator would not
    # discriminate). With the forced propagation the shard executes the secondary
    # query with the initiator's effective value (1); without it, the shard would
    # silently keep its own profile default (0). The shard-side `system.query_log`
    # entry contains the key either way, because the shard's own profile default marks
    # it changed locally, so the recorded *value* is the oracle, not the key presence.

    # Guard: the profile default is in effect on the shard.
    assert (
        node_disabled_by_profile.query(
            "SELECT value FROM system.settings WHERE name = 'enable_packed_string_keys_in_aggregation'"
        ).strip()
        == "0"
    )

    node_disabled_by_profile.query(
        "DROP TABLE IF EXISTS repro6 SYNC; CREATE TABLE repro6 (s String) ENGINE = MergeTree ORDER BY s"
    )
    node_disabled_by_profile.query(
        "INSERT INTO repro6 SELECT concat('k', toString(number % 500)) FROM numbers(5000)"
    )

    query_id = "packed_string_keys_default_propagation"
    assert (
        int(
            node1.query(
                f"""
        SELECT count()
        FROM
        (
            SELECT s
            FROM remote('{node_disabled_by_profile.name}', 'default.repro6', 'default', '')
            GROUP BY s
        )""",
                settings={"group_by_two_level_threshold": 1},
                query_id=query_id,
            )
        )
        == 500
    )

    node_disabled_by_profile.query("SYSTEM FLUSH LOGS")
    shard_side_values = node_disabled_by_profile.query(
        f"""
        SELECT DISTINCT Settings['enable_packed_string_keys_in_aggregation']
        FROM system.query_log
        WHERE type = 'QueryFinish' AND is_initial_query = 0 AND initial_query_id = '{query_id}'
        """
    ).strip()
    assert shard_side_values == "1"


def create_fixed_and_string_tables(table, node, other_node_name):
    # `UInt64` and `String` keys: the `keys64_packed_string` method on a current server, the serialized
    # method on a server that predates it. A third of the strings are empty, which `keys64_packed_string`
    # stores by the number alone.
    node.query(
        f"DROP TABLE IF EXISTS {table} SYNC; CREATE TABLE {table} (k UInt64, s String) ENGINE = MergeTree ORDER BY k"
    )
    node.query(
        f"INSERT INTO {table} SELECT number % 500, if(number % 3 = 0, '', concat('string_', toString(number % 7))) FROM numbers(5000)"
    )
    node.query(
        f"CREATE TABLE IF NOT EXISTS dist_{table} (k UInt64, s String) AS remote('{other_node_name}', 'default.{table}', 'default', '')"
    )
    node.query(
        f"CREATE TABLE IF NOT EXISTS global_{table} (k UInt64, s String) ENGINE = Merge('default', '.*{table}')"
    )


def count_fixed_and_string_groups(source, node):
    return int(
        node.query(
            f"SELECT count() FROM (SELECT k, s FROM {source} GROUP BY k, s)",
            settings={"group_by_two_level_threshold": 1},
        )
    )


def test_fixed_and_string_keys_aggregation_compatibility(started_cluster):
    # Both servers hold the same rows, so the distributed `GROUP BY` must return as many groups as one
    # server's table. A server that predates `enable_fixed_and_packed_string_keys_in_aggregation` always
    # uses the serialized method, so servers below revision 54497 are fenced off by
    # `DBMS_MIN_REVISION_WITH_CURRENT_AGGREGATION_VARIANT_SELECTION_METHOD`: the initiator zeroes the
    # two-level thresholds for them, and a current shard answering an older initiator disables two-level
    # aggregation itself. Without the fence, the same key lands in different buckets on the two servers
    # and comes back twice. The 26.8 node knows `enable_packed_string_keys_in_aggregation` (revision 54489)
    # but predates this setting, so revision 54497 alone fences it off. The 25.6 node is below 54489 as
    # well, so it would pass without that revision.
    create_fixed_and_string_tables("repro7", node1, other_node_name=node268.name)
    create_fixed_and_string_tables("repro7", node268, other_node_name=node1.name)
    expected = count_fixed_and_string_groups("repro7", node1)
    assert count_fixed_and_string_groups("global_repro7", node1) == expected
    assert count_fixed_and_string_groups("global_repro7", node268) == expected


def test_nullable_fixed_and_string_keys_aggregation_compatibility(started_cluster):
    # As `test_fixed_and_string_keys_aggregation_compatibility`, with a `Nullable(String)` key: a current server
    # takes `keys64_packed_string` with a byte of null flags, while the 26.11 node, at revision 54497, uses
    # `nullable_prealloc_serialized`, so revision 54512 fences it off.
    def create_tables(table, node, other_node_name):
        node.query(
            f"DROP TABLE IF EXISTS {table} SYNC; CREATE TABLE {table} (k UInt64, s Nullable(String)) ENGINE = MergeTree ORDER BY k"
        )
        node.query(
            f"INSERT INTO {table} SELECT number % 500, multiIf(number % 5 = 0, NULL, number % 3 = 0, '', concat('string_', toString(number % 7))) FROM numbers(5000)"
        )
        node.query(
            f"CREATE TABLE IF NOT EXISTS dist_{table} (k UInt64, s Nullable(String)) AS remote('{other_node_name}', 'default.{table}', 'default', '')"
        )
        node.query(
            f"CREATE TABLE IF NOT EXISTS global_{table} (k UInt64, s Nullable(String)) ENGINE = Merge('default', '.*{table}')"
        )

    create_tables("repro9", node1, other_node_name=node2611.name)
    create_tables("repro9", node2611, other_node_name=node1.name)
    expected = count_fixed_and_string_groups("repro9", node1)
    assert count_fixed_and_string_groups("global_repro9", node1) == expected
    assert count_fixed_and_string_groups("global_repro9", node2611) == expected


def test_fixed_and_packed_string_keys_default_propagation(started_cluster):
    # As in `test_packed_string_keys_default_propagation`: the initiator sits on the compiled-in default,
    # while the shard's own `default` profile turns `enable_fixed_and_packed_string_keys_in_aggregation`
    # off. The initiator's effective value must reach the shard, or the two would aggregate with
    # different methods.
    assert (
        node_disabled_by_profile.query(
            "SELECT value FROM system.settings WHERE name = 'enable_fixed_and_packed_string_keys_in_aggregation'"
        ).strip()
        == "0"
    )

    create_fixed_and_string_tables("repro8", node1, other_node_name=node_disabled_by_profile.name)
    create_fixed_and_string_tables("repro8", node_disabled_by_profile, other_node_name=node1.name)
    expected = count_fixed_and_string_groups("repro8", node1)

    query_id = "fixed_and_string_keys_default_propagation"
    assert (
        int(
            node1.query(
                "SELECT count() FROM (SELECT k, s FROM global_repro8 GROUP BY k, s)",
                settings={"group_by_two_level_threshold": 1},
                query_id=query_id,
            )
        )
        == expected
    )

    node_disabled_by_profile.query("SYSTEM FLUSH LOGS")
    shard_side_values = node_disabled_by_profile.query(
        f"""
        SELECT DISTINCT Settings['enable_fixed_and_packed_string_keys_in_aggregation']
        FROM system.query_log
        WHERE type = 'QueryFinish' AND is_initial_query = 0 AND initial_query_id = '{query_id}'
        """
    ).strip()
    assert shard_side_values == "1"
