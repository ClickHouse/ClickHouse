import pytest

from helpers.cluster import ClickHouseCluster
from helpers.database_disk import get_database_disk_name, read_metadata, replace_text_in_metadata
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance("node1", with_zookeeper=True)
node_with_compatibility = cluster.add_instance(
    "node2", with_zookeeper=True, user_configs=["configs/compatibility.xml"]
)
node_with_compatibility_and_mt_setings = cluster.add_instance(
    "node3",
    with_zookeeper=True,
    main_configs=["configs/mt_settings.xml"],
    user_configs=["configs/compatibility.xml"],
)
node_with_optimize_row_order_disabled = cluster.add_instance(
    "node4", main_configs=["configs/optimize_row_order_disabled.xml"]
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()

        yield cluster

    finally:
        cluster.shutdown()


def test_check_projections_compatibility(started_cluster):
    create_with_invalid_projection = """
        CREATE TABLE tp (type Int32, eventcnt UInt64, PROJECTION p (SELECT sum(eventcnt), type GROUP BY type))
        ENGINE = {} ORDER BY type;
    """

    create_without_projection = """
        CREATE TABLE tp (type Int32, eventcnt UInt64)
        ENGINE = {} ORDER BY type;
    """

    alter_add_projection = """
        ALTER TABLE tp ADD PROJECTION p (SELECT sum(eventcnt), type GROUP BY type);
    """

    # Create with invalid projection is not supported by default

    assert "Projections are not supported" in node.query_and_get_error(
        create_with_invalid_projection.format("ReplacingMergeTree")
    )
    assert "Projections are not supported" in node.query_and_get_error(
        create_with_invalid_projection.format(
            "ReplicatedReplacingMergeTree('/tables/tp', '0')"
        )
    )

    # Adding invalid projection is not supported by default

    node.query(create_without_projection.format("ReplacingMergeTree"))
    assert "ADD PROJECTION is not supported" in node.query_and_get_error(
        alter_add_projection
    )
    node.query("DROP TABLE tp SYNC")

    node.query(
        create_without_projection.format("ReplicatedReplacingMergeTree('/tables/tp', '0')")
    )
    assert "ADD PROJECTION is not supported" in node.query_and_get_error(
        alter_add_projection
    )
    node.query("DROP TABLE tp SYNC")

    # Create with invalid projection is supported with compatibility

    node_with_compatibility.query(
        create_with_invalid_projection.format("ReplacingMergeTree")
    )
    node_with_compatibility.query("DROP TABLE tp SYNC")
    node_with_compatibility.query(
        create_with_invalid_projection.format(
            "ReplicatedReplacingMergeTree('/tables/tp2', '0')"
        )
    )
    node_with_compatibility.query("DROP TABLE tp SYNC")

    # Adding invalid projection is supported with compatibility

    node_with_compatibility.query(create_without_projection.format("ReplacingMergeTree"))
    node_with_compatibility.query(alter_add_projection)
    node_with_compatibility.query("DROP TABLE tp SYNC")

    node_with_compatibility.query(
        create_without_projection.format("ReplicatedReplacingMergeTree('/tables/tp3', '0')")
    )
    node_with_compatibility.query(alter_add_projection)
    node_with_compatibility.query("DROP TABLE tp SYNC")


def test_config_overrides_compatibility(started_cluster):
    create_with_invalid_projection = """
        CREATE TABLE tp (type Int32, eventcnt UInt64, PROJECTION p (select sum(eventcnt), type group by type))
        engine = {} order by type;
    """

    assert (
        "Projections are not supported"
        in node_with_compatibility_and_mt_setings.query_and_get_error(
            create_with_invalid_projection.format("ReplacingMergeTree")
        )
    )
    assert (
        "Projections are not supported"
        in node_with_compatibility_and_mt_setings.query_and_get_error(
            create_with_invalid_projection.format(
                "ReplicatedReplacingMergeTree('/tables/tp', '0')"
            )
        )
    )


# Rows whose optimized row order differs from their insertion order (same data as
# 04146_merge_tree_optimize_row_order_if_no_order_by).
ROW_ORDER_ROWS = (
    "('Bob', 4, 100, '1'), ('Nikita', 2, 54, '1'), ('Nikita', 1, 228, '1'), "
    "('Alex', 4, 83, '1'), ('Alex', 4, 134, '1'), ('Alex', 1, 65, '0'), "
    "('Alex', 4, 134, '1'), ('Bob', 2, 53, '0'), ('Alex', 4, 83, '0'), "
    "('Alex', 1, 63, '1'), ('Bob', 2, 53, '1'), ('Alex', 4, 192, '1'), "
    "('Alex', 2, 128, '1'), ('Nikita', 2, 148, '0'), ('Bob', 4, 177, '0'), "
    "('Nikita', 1, 173, '0'), ('Alex', 1, 239, '0'), ('Alex', 1, 63, '0'), "
    "('Alex', 2, 224, '1'), ('Bob', 4, 177, '0'), ('Alex', 2, 128, '1'), "
    "('Alex', 4, 134, '0'), ('Alex', 4, 83, '1'), ('Bob', 4, 100, '0'), "
    "('Nikita', 2, 54, '1'), ('Alex', 1, 239, '1'), ('Bob', 2, 187, '1'), "
    "('Alex', 1, 65, '1'), ('Bob', 2, 53, '1'), ('Alex', 2, 224, '0'), "
    "('Alex', 4, 192, '0'), ('Nikita', 1, 173, '1'), ('Nikita', 2, 148, '1'), "
    "('Bob', 2, 187, '1'), ('Nikita', 2, 208, '1'), ('Nikita', 2, 208, '0'), "
    "('Nikita', 1, 228, '0'), ('Nikita', 2, 148, '0')"
)


def _on_disk_order(instance, table):
    return instance.query(
        f"SELECT groupArray((name, timestamp, money, flag)) "
        f"FROM (SELECT * FROM {table}) SETTINGS max_threads = 1"
    )


def _create_row_order_table(instance, table, extra_settings=""):
    settings = "add_minmax_index_for_numeric_columns = 0"
    if extra_settings:
        settings = f"{extra_settings}, {settings}"
    instance.query(f"DROP TABLE IF EXISTS {table} SYNC")
    instance.query(
        f"""
        CREATE TABLE {table} (
            name String,
            timestamp Int64,
            money UInt8,
            flag String
        ) ENGINE = MergeTree
        ORDER BY ()
        SETTINGS {settings}
        """
    )
    instance.query(
        f"INSERT INTO {table} VALUES {ROW_ORDER_ROWS}",
        settings={"max_insert_threads": 1},
    )


def test_optimize_row_order_if_no_order_by_compatibility(started_cluster):
    # Under an old `compatibility` setting, `optimize_row_order_if_no_order_by` must
    # default to its previous value (off), so the on-disk order of an `ORDER BY ()`
    # table with no explicit setting matches the insertion order.
    _create_row_order_table(node_with_compatibility, "t_compat_default")
    _create_row_order_table(
        node_with_compatibility, "t_compat_off", "optimize_row_order_if_no_order_by = 0"
    )
    _create_row_order_table(
        node_with_compatibility, "t_compat_on", "optimize_row_order_if_no_order_by = 1"
    )

    # With the old compatibility the default behaves like the disabled setting ...
    assert _on_disk_order(node_with_compatibility, "t_compat_default") == _on_disk_order(
        node_with_compatibility, "t_compat_off"
    )
    # ... and differs from the explicitly enabled optimization.
    assert _on_disk_order(node_with_compatibility, "t_compat_default") != _on_disk_order(
        node_with_compatibility, "t_compat_on"
    )

    for table in ("t_compat_default", "t_compat_off", "t_compat_on"):
        node_with_compatibility.query(f"DROP TABLE {table} SYNC")

    # Without any compatibility, the default remains off, so the table preserves
    # insertion order (matching the explicitly disabled setting, differing from
    # the explicitly enabled optimization).
    _create_row_order_table(node, "t_default")
    _create_row_order_table(node, "t_off", "optimize_row_order_if_no_order_by = 0")
    _create_row_order_table(node, "t_on", "optimize_row_order_if_no_order_by = 1")

    assert _on_disk_order(node, "t_default") == _on_disk_order(node, "t_off")
    assert _on_disk_order(node, "t_default") != _on_disk_order(node, "t_on")

    for table in ("t_default", "t_off", "t_on"):
        node.query(f"DROP TABLE {table} SYNC")


def test_optimize_row_order_if_no_order_by_overrides_config_opt_out(started_cluster):
    # A server-level `optimize_row_order = 0` is a default, not a table-local opt-out.
    # An explicit automatic opt-in must still reorder rows in this case.
    _create_row_order_table(
        node_with_optimize_row_order_disabled,
        "t_config_optimize_row_order_off",
        "optimize_row_order_if_no_order_by = 1",
    )
    _create_row_order_table(
        node_with_optimize_row_order_disabled,
        "t_config_optimize_row_order_off_baseline",
        "optimize_row_order_if_no_order_by = 0",
    )

    assert _on_disk_order(
        node_with_optimize_row_order_disabled, "t_config_optimize_row_order_off"
    ) != _on_disk_order(
        node_with_optimize_row_order_disabled,
        "t_config_optimize_row_order_off_baseline",
    )

    for table in (
        "t_config_optimize_row_order_off",
        "t_config_optimize_row_order_off_baseline",
    ):
        node_with_optimize_row_order_disabled.query(f"DROP TABLE {table} SYNC")


def test_replicated_legacy_explicit_auto_minmax_index_attach(started_cluster):
    # A table may declare an index of its own that happens to be named `auto_minmax_index_<column>`
    # while the implicit-index policy is off. When the table does not store the policy in its own
    # `SETTINGS` clause and the policy is on now, the local loader keeps the index explicit. The
    # normalization of the ZooKeeper metadata must apply the same rule: stripping the index there made
    # the strict comparison on attach fail with `METADATA_MISMATCH` and left the replica read-only.
    # A new definition cannot carry such an index while the policy is on, so the table is created with
    # the policy off and the setting is then removed from its stored definition.
    table = "t_legacy_explicit_auto_minmax_index"
    node.query(f"DROP TABLE IF EXISTS {table} SYNC")
    node.query(
        f"CREATE TABLE {table} (x UInt64, INDEX auto_minmax_index_x x TYPE minmax GRANULARITY 3) "
        f"ENGINE = ReplicatedMergeTree('/clickhouse/tables/{table}', 'r1') ORDER BY tuple() "
        "SETTINGS add_minmax_index_for_numeric_columns = 0"
    )
    node.query(f"DETACH TABLE {table}")
    # The metadata may be on a remote database disk, so it is edited through `clickhouse disks`.
    metadata_path = node.query(
        f"SELECT metadata_path FROM system.detached_tables WHERE database = 'default' AND table = '{table}'"
    ).strip()
    replace_text_in_metadata(
        node, metadata_path, "SETTINGS add_minmax_index_for_numeric_columns = 0, ", "SETTINGS "
    )
    db_disk_name = get_database_disk_name(node)
    if db_disk_name != "default":
        node.query(f"SYSTEM CLEAR DISK METADATA CACHE {db_disk_name}")
    assert "add_minmax_index_for_numeric_columns" not in read_metadata(node, metadata_path)
    node.query(f"ATTACH TABLE {table}")

    assert (
        node.query(
            f"SELECT name, creation FROM system.data_skipping_indices "
            f"WHERE database = 'default' AND table = '{table}' ORDER BY name"
        )
        == "auto_minmax_index_x\tExplicit\n"
    )
    assert_eq_with_retry(
        node,
        f"SELECT is_readonly FROM system.replicas WHERE database = 'default' AND table = '{table}'",
        "0",
    )
    node.query(f"INSERT INTO {table} SELECT number FROM numbers(10)")
    assert node.query(f"SELECT count() FROM {table} WHERE x = 5") == "1\n"
    node.query(f"DROP TABLE {table} SYNC")
