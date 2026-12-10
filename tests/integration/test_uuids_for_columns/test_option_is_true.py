import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)


def create_params_in_zk(zk):
    zk.ensure_path("/clickhouse")


def zero_uuids(result):
    for uuid in result.rstrip().split("\n"):
        assert uuid == "00000000-0000-0000-0000-000000000000"


def non_zero_uuids(result):
    for uuid in result.rstrip().split("\n"):
        assert uuid != "00000000-0000-0000-0000-000000000000"


node_1 = cluster.add_instance(
    "node_1",
    main_configs=[
        "configs/clusters.xml",
        "configs/enable_uuids_for_columns_is_true.xml",
    ],
    with_zookeeper=True,
    macros={"shard": 1, "replica": 1},
)

node_2 = cluster.add_instance(
    "node_2",
    main_configs=[
        "configs/clusters.xml",
        "configs/enable_uuids_for_columns_is_true.xml",
    ],
    with_zookeeper=True,
    macros={"shard": 1, "replica": 2},
)

# node_3 does not belong to cluster
node_3 = cluster.add_instance(
    "node_3",
    main_configs=[
        "configs/clusters.xml",
        "configs/enable_uuids_for_columns_is_true.xml",
    ],
    with_zookeeper=True,
    macros={"shard": 1, "replica": 2},
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.add_zookeeper_startup_command(create_params_in_zk)
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def column_uuid(node, table, column, database="default"):
    return node.query(
        f"SELECT uuid FROM system.columns WHERE database = '{database}' AND table = '{table}' AND name = '{column}'"
    ).strip()


@pytest.mark.parametrize(
    "node",
    [node_1, node_3],
)
def test_atomic_create_table_on_cluster(started_cluster, node):
    """
    In Atomic database the columns created ON CLUSTER have the same non-zero UUIDs for CREATE TABLE and ADD COLUMN queries
    """
    node.query("DROP TABLE IF EXISTS atomic_cluster_table ON CLUSTER 'cluster'")
    node.query(
        "CREATE TABLE atomic_cluster_table ON CLUSTER 'cluster' (id UInt64, first_name String) ENGINE=MergeTree ORDER BY id"
    )
    node.query(
        "ALTER TABLE atomic_cluster_table ON CLUSTER 'cluster' ADD COLUMN address String"
    )
    result1 = node_1.query(
        "SELECT uuid FROM system.columns WHERE table='atomic_cluster_table' ORDER BY name"
    )
    result2 = node_2.query(
        "SELECT uuid FROM system.columns WHERE table='atomic_cluster_table' ORDER BY name"
    )
    non_zero_uuids(result1)
    assert result1 == result2


def test_memory_create_table_on_cluster(started_cluster):
    """
    In Memory database the columns created ON CLUSTER have the same zero UUIDs for CREATE TABLE and ADD COLUMN queries
    """
    node_1.query("DROP DATABASE IF EXISTS db1 ON CLUSTER 'cluster'")
    node_1.query("CREATE DATABASE db1 ENGINE = Memory")
    node_2.query("CREATE DATABASE db1 ENGINE = Memory")
    node_1.query(
        "CREATE TABLE db1.memory_cluster_table ON CLUSTER 'cluster' (id UInt64, first_name String) ENGINE=MergeTree ORDER BY id"
    )
    node_1.query(
        "ALTER TABLE db1.memory_cluster_table ON CLUSTER 'cluster' ADD COLUMN address String"
    )
    result1 = node_1.query(
        "SELECT uuid FROM system.columns WHERE table='memory_cluster_table' ORDER BY name"
    )
    result2 = node_2.query(
        "SELECT uuid FROM system.columns WHERE table='memory_cluster_table' ORDER BY name"
    )
    zero_uuids(result1)
    assert result1 == result2


def test_atomic_create_table_on_single_node(started_cluster):
    """
    On non cluster queries in Atomic database the columns have non-zero UUIDs
    """
    node_1.query("DROP TABLE IF EXISTS atomic_single_table")
    node_1.query(
        "CREATE TABLE atomic_single_table (id UInt64, first_name String) ENGINE=MergeTree ORDER BY id"
    )
    node_1.query("ALTER TABLE atomic_single_table ADD COLUMN address String")
    result = node_1.query(
        "SELECT uuid FROM system.columns WHERE table='atomic_single_table'"
    )
    non_zero_uuids(result)

    # COLUMN_UUID is not displayed in create_table_query of system.tables
    result = node_1.query(
        "SELECT create_table_query FROM system.tables WHERE table='atomic_single_table'"
    )
    assert "COLUMN_UUID" not in result

    # COLUMN_UUID is not displayed in SHOW CREATE TABLE query
    result = node_1.query("SHOW CREATE TABLE atomic_single_table")
    assert "COLUMN_UUID" not in result

    # COLUMN_UUID is not displayed in DESCRIBE TABLE query
    result = node_1.query("DESCRIBE TABLE atomic_single_table")
    assert "COLUMN_UUID" not in result


def test_memory_create_table_on_single_node(started_cluster):
    """
    On non cluster queries in Memory database the columns have zero UUIDs
    """
    node_1.query("DROP DATABASE IF EXISTS db2")
    node_1.query("CREATE DATABASE db2 ENGINE = Memory")
    node_1.query(
        "CREATE TABLE db2.memory_single_table (id UInt64, first_name String) ENGINE=MergeTree ORDER BY id"
    )
    node_1.query("ALTER TABLE db2.memory_single_table ADD COLUMN address String")
    result = node_1.query(
        "SELECT uuid FROM system.columns WHERE table='memory_single_table'"
    )
    zero_uuids(result)


def test_flatten_nested_columns_have_distinct_uuids(started_cluster):
    """
    `flatten_nested` turns one `Nested` declaration into several physical columns; each of them gets
    its own UUID, because an identity has to be unique inside a table.
    """
    node_1.query("DROP TABLE IF EXISTS uuid_nested_table")
    node_1.query(
        "CREATE TABLE uuid_nested_table (id UInt64, n Nested(a UInt8, b UInt8)) ENGINE=MergeTree ORDER BY id"
    )
    uuids = node_1.query(
        "SELECT uuid FROM system.columns WHERE table='uuid_nested_table'"
    ).split()
    assert len(uuids) == 3
    assert len(set(uuids)) == 3
    assert "00000000-0000-0000-0000-000000000000" not in uuids


def test_show_table_system_columns(started_cluster):
    """
    uuid is displayed in the list of columns of system.columns
    """
    result = node_1.query("SHOW CREATE TABLE system.columns")
    assert "`uuid` UUID" in result


def test_uuid_survives_rename_and_modify(started_cluster):
    """
    The UUID identifies the column: it does not change on RENAME COLUMN or MODIFY COLUMN,
    and a column added by ALTER gets its own UUID.
    """
    node_1.query("DROP TABLE IF EXISTS uuid_stable_table")
    node_1.query(
        "CREATE TABLE uuid_stable_table (id UInt64, first_name String) ENGINE=MergeTree ORDER BY id"
    )
    node_1.query("ALTER TABLE uuid_stable_table ADD COLUMN address String")
    uuid_before = column_uuid(node_1, "uuid_stable_table", "address")
    id_before = column_uuid(node_1, "uuid_stable_table", "id")
    assert uuid_before != "00000000-0000-0000-0000-000000000000"
    assert len({uuid_before, id_before}) == 2

    node_1.query("ALTER TABLE uuid_stable_table RENAME COLUMN first_name TO name")
    node_1.query("ALTER TABLE uuid_stable_table MODIFY COLUMN address LowCardinality(String)")

    assert column_uuid(node_1, "uuid_stable_table", "address") == uuid_before
    assert column_uuid(node_1, "uuid_stable_table", "id") == id_before
    renamed_uuid = column_uuid(node_1, "uuid_stable_table", "name")
    assert renamed_uuid != "00000000-0000-0000-0000-000000000000"
    assert renamed_uuid not in {uuid_before, id_before}


def test_uuid_survives_restart(started_cluster):
    """
    The UUIDs are stored in the table metadata, so they survive a server restart.
    """
    node_1.query("DROP TABLE IF EXISTS uuid_restart_table")
    node_1.query(
        "CREATE TABLE uuid_restart_table (id UInt64, value String) ENGINE=MergeTree ORDER BY id"
    )
    uuid_before = column_uuid(node_1, "uuid_restart_table", "value")
    assert uuid_before != "00000000-0000-0000-0000-000000000000"

    node_1.restart()

    assert column_uuid(node_1, "uuid_restart_table", "value") == uuid_before


def test_explicit_column_uuid(started_cluster):
    """
    With the setting enabled an explicit COLUMN_UUID is accepted and stored as is,
    and it is persisted in the table metadata file.
    """
    explicit_uuid = "11111111-2222-3333-4444-555555555555"
    node_1.query("DROP TABLE IF EXISTS uuid_explicit_table")
    node_1.query(
        f"CREATE TABLE uuid_explicit_table (id UInt64 COLUMN_UUID '{explicit_uuid}', value String) "
        "ENGINE=MergeTree ORDER BY id"
    )
    assert column_uuid(node_1, "uuid_explicit_table", "id") == explicit_uuid

    metadata = node_1.exec_in_container(
        ["cat", "/var/lib/clickhouse/metadata/default/uuid_explicit_table.sql"]
    )
    assert f"COLUMN_UUID '{explicit_uuid}'" in metadata

    # `SHOW CREATE TABLE` still hides it.
    assert "COLUMN_UUID" not in node_1.query("SHOW CREATE TABLE uuid_explicit_table")
