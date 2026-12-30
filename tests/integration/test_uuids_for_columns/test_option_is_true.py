import uuid

import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)


def create_params_in_zk(zk):
    zk.ensure_path("/clickhouse")


def zero_uuids(result):
    for value in result.rstrip().split("\n"):
        assert value == "00000000-0000-0000-0000-000000000000"


def non_zero_uuids(result):
    for value in result.rstrip().split("\n"):
        assert value != "00000000-0000-0000-0000-000000000000"


node_1 = cluster.add_instance(
    "node_1",
    main_configs=[
        "configs/clusters.xml",
        "configs/enable_uuids_for_columns_is_true.xml",
        "configs/backups_disk.xml",
        "configs/allow_default_disk.xml",
    ],
    with_zookeeper=True,
    stay_alive=True,
    macros={"shard": 1, "replica": 1},
)

node_2 = cluster.add_instance(
    "node_2",
    main_configs=[
        "configs/clusters.xml",
        "configs/enable_uuids_for_columns_is_true.xml",
        "configs/backups_disk.xml",
        "configs/allow_default_disk.xml",
    ],
    with_zookeeper=True,
    stay_alive=True,
    macros={"shard": 1, "replica": 2},
)

# node_3 does not belong to cluster. Its macros must differ from node_2 so that
# CLICKHOUSE_USE_DATABASE_DISK=1 gives it a separate remote metadata prefix.
node_3 = cluster.add_instance(
    "node_3",
    main_configs=[
        "configs/clusters.xml",
        "configs/enable_uuids_for_columns_is_true.xml",
        "configs/backups_disk.xml",
        "configs/allow_default_disk.xml",
    ],
    with_zookeeper=True,
    stay_alive=True,
    macros={"shard": 2, "replica": 1},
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


def table_column_uuids(node, table, database="default"):
    rows = node.query(
        f"SELECT name, uuid FROM system.columns WHERE database = '{database}' AND table = '{table}' ORDER BY name"
    ).strip().splitlines()
    return dict(row.split("\t") for row in rows)


def time_series_table_names(node, table, database="default"):
    table_uuid = node.query(
        f"SELECT uuid FROM system.tables WHERE database = '{database}' AND table = '{table}'"
    ).strip()
    inner = node.query(
        f"SELECT name FROM system.tables WHERE database = '{database}' "
        f"AND name LIKE '.inner_id.%{table_uuid}' ORDER BY name"
    ).strip().splitlines()
    return [table, *inner]


def table_uuids(node, table_names, database="default"):
    condition = " OR ".join(f"table = '{name}'" for name in table_names)
    rows = node.query(
        f"SELECT table, name, uuid FROM system.columns WHERE database = '{database}' AND ({condition}) "
        f"ORDER BY table, name"
    ).strip().splitlines()
    return [tuple(row.split("\t")) for row in rows]


def materialized_view_timeseries_uuids(node, view, database="default"):
    view_uuid = node.query(
        f"SELECT uuid FROM system.tables WHERE database = '{database}' AND table = '{view}'"
    ).strip()
    target_tables = node.query(
        f"SELECT name FROM system.tables WHERE database = '{database}' AND engine = 'TimeSeries' "
        f"AND name LIKE '.inner_id.%{view_uuid}' ORDER BY name"
    ).strip().splitlines()
    all_tables = set()
    for target in target_tables:
        all_tables.update(time_series_table_names(node, target, database))
    return target_tables, table_uuids(node, sorted(all_tables), database)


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

    node_1.restart_clickhouse()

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

    # The database metadata may live on a separate (even remote) disk, so prove that the explicit identity
    # is stored in the definition by restarting and reading it back from the reloaded table.
    node_1.restart_clickhouse()
    assert column_uuid(node_1, "uuid_explicit_table", "id") == explicit_uuid

    # `SHOW CREATE TABLE` still hides it.
    assert "COLUMN_UUID" not in node_1.query("SHOW CREATE TABLE uuid_explicit_table")


def test_clickhouse_json_uuid_literal_stays_in_default_expression(started_cluster):
    """
    A UUID literal in a column's DEFAULT expression (via clickhouse_json) must not be mistaken for an
    explicit COLUMN_UUID clause.
    """
    formatted = node_1.query(
        "SELECT formatQueryFromJSON(replace("
        "parseQueryToJSON('CREATE TABLE uuid_json_t (x UInt8 DEFAULT 1) ENGINE = Memory'), "
        "'{\"field_type\":\"UInt64\",\"value\":1}', "
        "'{\"field_type\":\"UUID\",\"value\":\"UUID_''11111111-1111-1111-1111-111111111111''\"}'"
        "))"
    ).strip()
    assert "COLUMN_UUID" not in formatted
    assert "11111111-1111-1111-1111-111111111111" in formatted


def test_attach_from_path_validates_column_uuids(started_cluster):
    """
    `ATTACH TABLE ... FROM '<path>'` is a fresh column declaration; the data directory does not carry
    column UUIDs, so duplicates and nil UUIDs must be rejected like on CREATE.
    """
    explicit_uuid = "44444444-4444-4444-4444-444444444444"
    nil_uuid = "00000000-0000-0000-0000-000000000000"
    node_1.query("DROP TABLE IF EXISTS uuid_attach_from_dup")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            f"ATTACH TABLE uuid_attach_from_dup FROM 'nonexistent_attach_uuid/' "
            f"(a UInt8 COLUMN_UUID '{explicit_uuid}', b UInt8 COLUMN_UUID '{explicit_uuid}') "
            "ENGINE = MergeTree ORDER BY tuple()"
        )
    assert "Column UUID" in str(exc.value)
    assert (
        node_1.query(
            "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'uuid_attach_from_dup'"
        ).strip()
        == "0"
    )

    node_1.query("DROP TABLE IF EXISTS uuid_attach_from_nil")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            f"ATTACH TABLE uuid_attach_from_nil FROM 'nonexistent_attach_uuid/' "
            f"(x UInt8 COLUMN_UUID '{nil_uuid}') ENGINE = MergeTree ORDER BY tuple()"
        )
    assert "nil UUID" in str(exc.value)
    assert (
        node_1.query(
            "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'uuid_attach_from_nil'"
        ).strip()
        == "0"
    )


def test_nil_column_uuid_rejected(started_cluster):
    """
    An explicitly written zero COLUMN_UUID must not be treated as if the clause were absent.
    """
    nil_uuid = "00000000-0000-0000-0000-000000000000"
    node_1.query("DROP TABLE IF EXISTS uuid_nil_create")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            f"CREATE TABLE uuid_nil_create (x UInt8 COLUMN_UUID '{nil_uuid}') ENGINE = MergeTree ORDER BY tuple()"
        )
    assert "nil UUID" in str(exc.value)
    assert (
        node_1.query(
            "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'uuid_nil_create'"
        ).strip()
        == "0"
    )

    node_1.query("DROP TABLE IF EXISTS uuid_nil_alter")
    node_1.query("CREATE TABLE uuid_nil_alter (x UInt8) ENGINE = MergeTree ORDER BY tuple()")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(f"ALTER TABLE uuid_nil_alter ADD COLUMN y UInt8 COLUMN_UUID '{nil_uuid}'")
    assert "nil UUID" in str(exc.value)
    assert (
        node_1.query(
            "SELECT count() FROM system.columns WHERE database = currentDatabase() "
            "AND table = 'uuid_nil_alter' AND name = 'y'"
        ).strip()
        == "0"
    )


def test_replicated_metadata_alter_keeps_uuid(started_cluster):
    """
    A replicated metadata ALTER round-trips the columns through `ColumnsDescription::toString`/`parse`
    (the `ALTER_METADATA` entry and the ZooKeeper `/columns` node), so the UUID must survive it.
    """
    for node in (node_1, node_2):
        node.query("DROP TABLE IF EXISTS uuid_replicated SYNC")

    node_1.query(
        "CREATE TABLE uuid_replicated (x UInt8) "
        "ENGINE = ReplicatedMergeTree('/clickhouse/tables/uuid_replicated', 'r1') ORDER BY tuple()"
    )
    node_2.query(
        "CREATE TABLE uuid_replicated (x UInt8) "
        "ENGINE = ReplicatedMergeTree('/clickhouse/tables/uuid_replicated', 'r2') ORDER BY tuple()"
    )

    uuid_before_1 = column_uuid(node_1, "uuid_replicated", "x")
    uuid_before_2 = column_uuid(node_2, "uuid_replicated", "x")
    assert uuid_before_1 != "00000000-0000-0000-0000-000000000000"
    assert uuid_before_1 == uuid_before_2

    # Rename from the second replica: the first replica must keep its own identity too.
    node_2.query("ALTER TABLE uuid_replicated RENAME COLUMN x TO y SETTINGS alter_sync = 2")
    node_1.query("SYSTEM SYNC REPLICA uuid_replicated")

    assert column_uuid(node_1, "uuid_replicated", "y") == uuid_before_1
    assert column_uuid(node_2, "uuid_replicated", "y") == uuid_before_2


def test_replicated_rename_and_reuse_column_name(started_cluster):
    """
    Renaming a column and adding a new column with the old name in one ALTER keeps the renamed
    column's identity and gives the new column a fresh one on every replica.
    """
    keeper_path = "/clickhouse/tables/uuid_replicated_reuse_name"
    for node in (node_1, node_2):
        node.query("DROP TABLE IF EXISTS uuid_replicated_reuse SYNC")

    node_1.query(
        "CREATE TABLE uuid_replicated_reuse (x UInt8) "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r1') ORDER BY tuple()"
    )
    node_2.query(
        "CREATE TABLE uuid_replicated_reuse (x UInt8) "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r2') ORDER BY tuple()"
    )
    old_uuid = column_uuid(node_1, "uuid_replicated_reuse", "x")
    assert old_uuid != "00000000-0000-0000-0000-000000000000"
    assert column_uuid(node_2, "uuid_replicated_reuse", "x") == old_uuid

    node_1.query(
        "ALTER TABLE uuid_replicated_reuse RENAME COLUMN x TO y, ADD COLUMN x String SETTINGS alter_sync = 2"
    )
    node_2.query("SYSTEM SYNC REPLICA uuid_replicated_reuse")

    uuids_1 = table_column_uuids(node_1, "uuid_replicated_reuse")
    uuids_2 = table_column_uuids(node_2, "uuid_replicated_reuse")
    assert uuids_1 == uuids_2
    assert uuids_1["y"] == old_uuid
    assert uuids_1["x"] != "00000000-0000-0000-0000-000000000000"
    assert uuids_1["x"] != old_uuid


def test_replicated_drop_dotted_column_preserves_nested_uuid(started_cluster):
    """
    With `share_nested_offsets = 0`, `n` and `n.a` are independent. Dropping exact `n` from a Memory
    replica must keep the identity of `n.a`, including when `n` is added and dropped in one ALTER.
    """
    keeper_path = "/clickhouse/tables/uuid_replicated_dotted"
    uuid_n = "33333333-3333-3333-3333-333333333331"
    uuid_na = "33333333-3333-3333-3333-333333333332"
    node_1.query("DROP TABLE IF EXISTS default.uuid_dotted_atomic SYNC")
    node_2.query("DROP DATABASE IF EXISTS uuid_dotted_mem_db")
    node_2.query("CREATE DATABASE uuid_dotted_mem_db ENGINE = Memory")
    node_2.query("DROP TABLE IF EXISTS uuid_dotted_mem_db.uuid_dotted_memory SYNC")

    node_1.query(
        f"CREATE TABLE uuid_dotted_atomic (n UInt8 COLUMN_UUID '{uuid_n}', `n.a` UInt8 COLUMN_UUID '{uuid_na}') "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r1') ORDER BY tuple() SETTINGS share_nested_offsets = 0"
    )
    node_2.query(
        "CREATE TABLE uuid_dotted_mem_db.uuid_dotted_memory (n UInt8, `n.a` UInt8) "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r2') ORDER BY tuple() SETTINGS share_nested_offsets = 0"
    )

    node_2.query(
        "ALTER TABLE uuid_dotted_mem_db.uuid_dotted_memory DROP COLUMN n SETTINGS alter_sync = 2"
    )
    node_1.query("SYSTEM SYNC REPLICA uuid_dotted_atomic")
    assert table_column_uuids(node_1, "uuid_dotted_atomic") == {"n.a": uuid_na}
    zero_uuids(node_2.query(
        "SELECT uuid FROM system.columns WHERE database = 'uuid_dotted_mem_db' AND table = 'uuid_dotted_memory'"
    ))

    # Track an exact column added earlier in the same ALTER when deciding what DROP removes.
    node_2.query(
        "ALTER TABLE uuid_dotted_mem_db.uuid_dotted_memory ADD COLUMN n UInt8, DROP COLUMN n SETTINGS alter_sync = 2"
    )
    node_1.query("SYSTEM SYNC REPLICA uuid_dotted_atomic")
    assert table_column_uuids(node_1, "uuid_dotted_atomic") == {"n.a": uuid_na}
    zero_uuids(node_2.query(
        "SELECT uuid FROM system.columns WHERE database = 'uuid_dotted_mem_db' AND table = 'uuid_dotted_memory'"
    ))


def test_replicated_conditional_drop_preserves_nested_uuid(started_cluster):
    """
    A conditional drop of an exact column that no longer exists is a no-op. It must not be
    simulated as dropping the `name.*` group and erase a surviving nested column's identity.
    """
    keeper_path = "/clickhouse/tables/uuid_replicated_conditional_drop"
    uuid_na = "55555555-5555-4555-8555-555555555551"
    uuid_sep = "55555555-5555-4555-8555-555555555552"
    node_1.query("DROP TABLE IF EXISTS default.uuid_conditional_atomic SYNC")
    node_2.query("DROP DATABASE IF EXISTS uuid_conditional_mem_db")
    node_2.query("CREATE DATABASE uuid_conditional_mem_db ENGINE = Memory")
    node_2.query("DROP TABLE IF EXISTS uuid_conditional_mem_db.uuid_conditional_memory SYNC")

    node_1.query(
        f"CREATE TABLE uuid_conditional_atomic (n UInt8, `n.a` UInt8 COLUMN_UUID '{uuid_na}', "
        f"sep UInt8 COLUMN_UUID '{uuid_sep}') "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r1') ORDER BY tuple() SETTINGS share_nested_offsets = 0"
    )
    node_2.query(
        "CREATE TABLE uuid_conditional_mem_db.uuid_conditional_memory (n UInt8, `n.a` UInt8, sep UInt8) "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r2') ORDER BY tuple() SETTINGS share_nested_offsets = 0"
    )

    node_2.query(
        "ALTER TABLE uuid_conditional_mem_db.uuid_conditional_memory "
        "DROP COLUMN n, DROP COLUMN IF EXISTS n SETTINGS alter_sync = 2"
    )
    node_1.query("SYSTEM SYNC REPLICA uuid_conditional_atomic")
    assert table_column_uuids(node_1, "uuid_conditional_atomic") == {"n.a": uuid_na, "sep": uuid_sep}
    zero_uuids(node_2.query(
        "SELECT uuid FROM system.columns WHERE database = 'uuid_conditional_mem_db' "
        "AND table = 'uuid_conditional_memory'"
    ))

    node_2.query(
        "ALTER TABLE uuid_conditional_mem_db.uuid_conditional_memory "
        "DROP COLUMN IF EXISTS n SETTINGS alter_sync = 2"
    )
    node_1.query("SYSTEM SYNC REPLICA uuid_conditional_atomic")
    assert table_column_uuids(node_1, "uuid_conditional_atomic") == {"n.a": uuid_na, "sep": uuid_sep}


def test_replicated_conditional_modify_preserves_nested_uuid(started_cluster):
    """
    Commands are prepared before any of them is applied. After `DROP COLUMN n`, a following
    `MODIFY COLUMN IF EXISTS n` is a no-op and must not move the surviving `name.*` group so
    that the final `DROP COLUMN n` erases its UUID.
    """
    keeper_path = "/clickhouse/tables/uuid_replicated_conditional_modify"
    uuid_na = "66666666-6666-4666-8666-666666666661"
    uuid_sep = "66666666-6666-4666-8666-666666666662"
    uuid_nb = "66666666-6666-4666-8666-666666666663"

    node_1.query("DROP TABLE IF EXISTS default.uuid_conditional_modify SYNC")
    node_2.query("DROP TABLE IF EXISTS uuid_conditional_modify_mem_db.uuid_conditional_modify_memory SYNC")
    node_2.query("DROP DATABASE IF EXISTS uuid_conditional_modify_mem_db")
    node_2.query("CREATE DATABASE uuid_conditional_modify_mem_db ENGINE = Memory")
    node_1.query(
        f"CREATE TABLE uuid_conditional_modify (n UInt8, `n.a` Array(UInt8) COLUMN_UUID '{uuid_na}', "
        f"sep UInt8 COLUMN_UUID '{uuid_sep}', `n.b` Array(UInt8) COLUMN_UUID '{uuid_nb}') "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r1') ORDER BY tuple()"
    )
    node_2.query(
        "CREATE TABLE uuid_conditional_modify_mem_db.uuid_conditional_modify_memory "
        "(n UInt8, `n.a` Array(UInt8), sep UInt8, `n.b` Array(UInt8)) "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r2') ORDER BY tuple()"
    )

    node_2.query(
        "ALTER TABLE uuid_conditional_modify_mem_db.uuid_conditional_modify_memory "
        "DROP COLUMN n, MODIFY COLUMN IF EXISTS n UInt8 AFTER sep, DROP COLUMN n "
        "SETTINGS alter_sync = 2"
    )
    node_1.query("SYSTEM SYNC REPLICA uuid_conditional_modify")
    assert table_column_uuids(node_1, "uuid_conditional_modify") == {"sep": uuid_sep, "n.b": uuid_nb}


def test_replicated_memory_drop_non_contiguous_nested_group(started_cluster):
    """
    `DROP COLUMN n` without an exact `n` removes only the first contiguous `n.*` group, matching
    `ColumnsDescription::remove`; a later non-adjacent `n.b` keeps its shared identity.
    """
    keeper_path = "/clickhouse/tables/uuid_replicated_group"
    uuid_na = "44444444-4444-4444-8444-444444444441"
    uuid_sep = "44444444-4444-4444-8444-444444444442"
    uuid_nb = "44444444-4444-4444-8444-444444444443"
    node_1.query("DROP TABLE IF EXISTS default.uuid_group_atomic SYNC")
    node_2.query("DROP DATABASE IF EXISTS uuid_group_mem_db")
    node_2.query("CREATE DATABASE uuid_group_mem_db ENGINE = Memory")
    node_2.query("DROP TABLE IF EXISTS uuid_group_mem_db.uuid_group_memory SYNC")

    node_1.query(
        f"CREATE TABLE uuid_group_atomic (`n.a` Array(UInt8) COLUMN_UUID '{uuid_na}', "
        f"sep UInt8 COLUMN_UUID '{uuid_sep}', `n.b` Array(UInt8) COLUMN_UUID '{uuid_nb}') "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r1') ORDER BY tuple()"
    )
    node_2.query(
        "CREATE TABLE uuid_group_mem_db.uuid_group_memory "
        "(`n.a` Array(UInt8), sep UInt8, `n.b` Array(UInt8)) "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r2') ORDER BY tuple()"
    )

    node_2.query(
        "ALTER TABLE uuid_group_mem_db.uuid_group_memory DROP COLUMN n SETTINGS alter_sync = 2"
    )
    node_1.query("SYSTEM SYNC REPLICA uuid_group_atomic")
    assert table_column_uuids(node_1, "uuid_group_atomic") == {"sep": uuid_sep, "n.b": uuid_nb}
    zero_uuids(node_2.query(
        "SELECT uuid FROM system.columns WHERE database = 'uuid_group_mem_db' AND table = 'uuid_group_memory'"
    ))


def test_replicated_rename_chain_keeps_identities(started_cluster):
    """
    Sequential renames must move each identity with its column; renaming into another column's old
    name must not assign the old local identity to the incoming column.
    """
    keeper_path = "/clickhouse/tables/uuid_replicated_rename_chain"
    first_uuid = "11111111-2222-3333-4444-555555555551"
    second_uuid = "11111111-2222-3333-4444-555555555552"
    for node in (node_1, node_2):
        node.query("DROP TABLE IF EXISTS uuid_replicated_chain SYNC")

    node_1.query(
        f"CREATE TABLE uuid_replicated_chain (x UInt8 COLUMN_UUID '{first_uuid}', z UInt8 COLUMN_UUID '{second_uuid}') "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r1') ORDER BY tuple()"
    )
    node_2.query(
        f"CREATE TABLE uuid_replicated_chain (x UInt8 COLUMN_UUID '{first_uuid}', z UInt8 COLUMN_UUID '{second_uuid}') "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r2') ORDER BY tuple()"
    )

    node_1.query(
        "ALTER TABLE uuid_replicated_chain "
        "RENAME COLUMN x TO y, RENAME COLUMN z TO x SETTINGS alter_sync = 2"
    )
    node_2.query("SYSTEM SYNC REPLICA uuid_replicated_chain")

    expected = {"x": second_uuid, "y": first_uuid}
    assert table_column_uuids(node_1, "uuid_replicated_chain") == expected
    assert table_column_uuids(node_2, "uuid_replicated_chain") == expected


def test_replicated_memory_database_stays_nil(started_cluster):
    """
    A replica in a Memory database has no place to keep identities; a replicated metadata alter
    must not import nonzero UUIDs into it.
    """
    keeper_path = "/clickhouse/tables/uuid_replicated_memory"
    node_1.query("DROP TABLE IF EXISTS default.uuid_replicated_atomic SYNC")
    node_2.query("DROP DATABASE IF EXISTS uuid_mem_db")
    node_2.query("CREATE DATABASE uuid_mem_db ENGINE = Memory")
    node_2.query("DROP TABLE IF EXISTS uuid_mem_db.uuid_replicated_memory SYNC")

    node_1.query(
        "CREATE TABLE uuid_replicated_atomic (x UInt8) "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r1') ORDER BY tuple()"
    )
    atomic_uuid = column_uuid(node_1, "uuid_replicated_atomic", "x")
    assert atomic_uuid != "00000000-0000-0000-0000-000000000000"

    node_2.query(
        "CREATE TABLE uuid_mem_db.uuid_replicated_memory (x UInt8) "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r2') ORDER BY tuple()"
    )
    zero_uuids(node_2.query(
        "SELECT uuid FROM system.columns WHERE database = 'uuid_mem_db' AND table = 'uuid_replicated_memory'"
    ))
    replica_columns = node_1.query(
        f"SELECT value FROM system.zookeeper WHERE path = '{keeper_path}/replicas/r2' AND name = 'columns'",
        settings={"allow_unrestricted_reads_from_keeper": 1},
    )
    assert atomic_uuid in replica_columns

    node_1.query("ALTER TABLE uuid_replicated_atomic ADD COLUMN y UInt8 SETTINGS alter_sync = 2")
    node_2.query("SYSTEM SYNC REPLICA uuid_mem_db.uuid_replicated_memory")
    zero_uuids(node_2.query(
        "SELECT uuid FROM system.columns WHERE database = 'uuid_mem_db' AND table = 'uuid_replicated_memory'"
    ))

    node_1.query("ALTER TABLE uuid_replicated_atomic RENAME COLUMN y TO z SETTINGS alter_sync = 2")
    node_2.query("SYSTEM SYNC REPLICA uuid_mem_db.uuid_replicated_memory")
    zero_uuids(node_2.query(
        "SELECT uuid FROM system.columns WHERE database = 'uuid_mem_db' AND table = 'uuid_replicated_memory'"
    ))
    z_uuid = column_uuid(node_1, "uuid_replicated_atomic", "z")
    assert column_uuid(node_1, "uuid_replicated_atomic", "x") == atomic_uuid
    assert z_uuid != "00000000-0000-0000-0000-000000000000"

    # An unrelated ALTER submitted on the Memory replica must not erase the existing shared
    # identities on the Atomic replica; the new column stays without an identity.
    node_2.query(
        "ALTER TABLE uuid_mem_db.uuid_replicated_memory ADD COLUMN from_memory UInt8 SETTINGS alter_sync = 2"
    )
    node_1.query("SYSTEM SYNC REPLICA uuid_replicated_atomic")
    atomic_uuids = table_column_uuids(node_1, "uuid_replicated_atomic")
    assert atomic_uuids["x"] == atomic_uuid
    assert atomic_uuids["z"] == z_uuid
    assert atomic_uuids["from_memory"] == "00000000-0000-0000-0000-000000000000"
    zero_uuids(node_2.query(
        "SELECT uuid FROM system.columns WHERE database = 'uuid_mem_db' AND table = 'uuid_replicated_memory'"
    ))
    replica_columns = node_1.query(
        f"SELECT value FROM system.zookeeper WHERE path = '{keeper_path}/replicas/r2' AND name = 'columns'",
        settings={"allow_unrestricted_reads_from_keeper": 1},
    )
    assert atomic_uuid in replica_columns
    assert z_uuid in replica_columns

    # Renaming on the Memory replica still carries the shared identity to the Atomic replica.
    node_2.query(
        "ALTER TABLE uuid_mem_db.uuid_replicated_memory RENAME COLUMN z TO w SETTINGS alter_sync = 2"
    )
    node_1.query("SYSTEM SYNC REPLICA uuid_replicated_atomic")
    atomic_uuids = table_column_uuids(node_1, "uuid_replicated_atomic")
    assert atomic_uuids["x"] == atomic_uuid
    assert atomic_uuids["w"] == z_uuid
    assert "z" not in atomic_uuids
    zero_uuids(node_2.query(
        "SELECT uuid FROM system.columns WHERE database = 'uuid_mem_db' AND table = 'uuid_replicated_memory'"
    ))
    replica_columns = node_1.query(
        f"SELECT value FROM system.zookeeper WHERE path = '{keeper_path}/replicas/r2' AND name = 'columns'",
        settings={"allow_unrestricted_reads_from_keeper": 1},
    )
    assert atomic_uuid in replica_columns
    assert z_uuid in replica_columns


def test_replicated_inferred_schema_keeps_shared_uuid(started_cluster):
    """
    A replica created without a column list takes its schema and identities from Keeper. It must not
    replace those shared identities with hashes of its own local table UUID.
    """
    keeper_path = "/clickhouse/tables/uuid_replicated_inferred_schema"
    explicit_uuid = "11111111-1111-4111-8111-111111111111"
    for node in (node_1, node_2):
        node.query("DROP TABLE IF EXISTS uuid_replicated_inferred SYNC")

    try:
        node_1.query(
            f"CREATE TABLE uuid_replicated_inferred (x UInt8 COLUMN_UUID '{explicit_uuid}') "
            f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r1') ORDER BY tuple()"
        )
        node_2.query(
            "CREATE TABLE uuid_replicated_inferred "
            f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r2') ORDER BY tuple()"
        )

        assert column_uuid(node_2, "uuid_replicated_inferred", "x") == explicit_uuid
        shared_columns = node_1.query(
            f"SELECT value FROM system.zookeeper WHERE path = '{keeper_path}' AND name = 'columns'",
            settings={"allow_unrestricted_reads_from_keeper": 1},
        )
        assert explicit_uuid in shared_columns

        node_2.restart_clickhouse()
        assert column_uuid(node_2, "uuid_replicated_inferred", "x") == explicit_uuid

        node_2.query(
            "ALTER TABLE uuid_replicated_inferred RENAME COLUMN x TO y SETTINGS alter_sync = 2"
        )
        node_1.query("SYSTEM SYNC REPLICA uuid_replicated_inferred")
        assert column_uuid(node_1, "uuid_replicated_inferred", "y") == explicit_uuid
        assert column_uuid(node_2, "uuid_replicated_inferred", "y") == explicit_uuid
    finally:
        for node in (node_1, node_2):
            node.query("DROP TABLE IF EXISTS uuid_replicated_inferred SYNC")


def test_replicated_inferred_schema_keeps_nil_shared_uuid(started_cluster):
    """
    Joining a shared schema without column identities must preserve the nil identities instead of
    filling them with local UUIDs.
    """
    config = "/etc/clickhouse-server/config.d/enable_uuids_for_columns_is_true.xml"
    keeper_path = "/clickhouse/tables/uuid_replicated_inferred_nil"
    for node in (node_1, node_2):
        node.query("DROP TABLE IF EXISTS uuid_replicated_inferred_nil SYNC")

    try:
        try:
            node_1.exec_in_container(["bash", "-c", f"sed -i 's|true|false|' {config}"])
            node_1.restart_clickhouse()
            node_1.query(
                "CREATE TABLE uuid_replicated_inferred_nil (x UInt8) "
                f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r1') ORDER BY tuple()"
            )
        finally:
            node_1.exec_in_container(["bash", "-c", f"sed -i 's|false|true|' {config}"])
            node_1.restart_clickhouse()

        zero_uuids(node_1.query(
            "SELECT uuid FROM system.columns WHERE database = 'default' "
            "AND table = 'uuid_replicated_inferred_nil'"
        ))

        node_2.query(
            "CREATE TABLE uuid_replicated_inferred_nil "
            f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r2') ORDER BY tuple()"
        )
        zero_uuids(node_2.query(
            "SELECT uuid FROM system.columns WHERE database = 'default' "
            "AND table = 'uuid_replicated_inferred_nil'"
        ))

        node_2.query(
            "ALTER TABLE uuid_replicated_inferred_nil RENAME COLUMN x TO y SETTINGS alter_sync = 2"
        )
        node_1.query("SYSTEM SYNC REPLICA uuid_replicated_inferred_nil")
        zero_uuids(node_1.query(
            "SELECT uuid FROM system.columns WHERE database = 'default' "
            "AND table = 'uuid_replicated_inferred_nil'"
        ))
        zero_uuids(node_2.query(
            "SELECT uuid FROM system.columns WHERE database = 'default' "
            "AND table = 'uuid_replicated_inferred_nil'"
        ))
    finally:
        for node in (node_1, node_2):
            node.query("DROP TABLE IF EXISTS uuid_replicated_inferred_nil SYNC")


def test_table_function_duplicate_column_uuid_rejected(started_cluster):
    """
    A static table function with duplicate identities in its structure string is rejected when there
    is no outer column declaration to supply the table's identities.
    """
    duplicate_uuid = "33333333-3333-4333-8333-333333333333"
    node_1.query("DROP TABLE IF EXISTS uuid_tf_duplicate_uuids")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            "CREATE TABLE uuid_tf_duplicate_uuids "
            f"AS generateRandom('x UInt8 COLUMN_UUID ''{duplicate_uuid}'', "
            f"y UInt8 COLUMN_UUID ''{duplicate_uuid}''')"
        )
    assert "Column UUID" in str(exc.value)
    assert (
        node_1.query(
            "SELECT count() FROM system.tables WHERE database = currentDatabase() "
            "AND name = 'uuid_tf_duplicate_uuids'"
        ).strip()
        == "0"
    )


def test_static_table_function_keeps_outer_column_uuid(started_cluster):
    """
    A static table function rebuilds its columns from its structure argument; the table's own column
    declarations are authoritative for identities, and a database without UUIDs still clears them.
    """
    outer_uuid = "11111111-1111-4111-8111-111111111111"
    second_outer_uuid = "22222222-2222-4222-8222-222222222222"
    function_uuid = "33333333-3333-4333-8333-333333333333"
    duplicate_function_uuid = "44444444-4444-4444-8444-444444444444"

    node_1.query("DROP TABLE IF EXISTS uuid_tf_outer_uuid")
    node_1.query(
        f"CREATE TABLE uuid_tf_outer_uuid (x UInt8 COLUMN_UUID '{outer_uuid}') "
        f"AS generateRandom('x UInt8 COLUMN_UUID ''{function_uuid}''')"
    )
    assert column_uuid(node_1, "uuid_tf_outer_uuid", "x") == outer_uuid

    node_1.query("DETACH TABLE uuid_tf_outer_uuid")
    node_1.query("ATTACH TABLE uuid_tf_outer_uuid")
    assert column_uuid(node_1, "uuid_tf_outer_uuid", "x") == outer_uuid
    node_1.query("DROP TABLE uuid_tf_outer_uuid SYNC")

    node_1.query("DROP TABLE IF EXISTS uuid_tf_duplicate_outer_uuids")
    node_1.query(
        "CREATE TABLE uuid_tf_duplicate_outer_uuids "
        f"(x UInt8 COLUMN_UUID '{outer_uuid}', y UInt8 COLUMN_UUID '{second_outer_uuid}') "
        f"AS generateRandom('x UInt8 COLUMN_UUID ''{duplicate_function_uuid}'', "
        f"y UInt8 COLUMN_UUID ''{duplicate_function_uuid}''')"
    )
    assert table_column_uuids(node_1, "uuid_tf_duplicate_outer_uuids") == {
        "x": outer_uuid,
        "y": second_outer_uuid,
    }
    node_1.query("DROP TABLE uuid_tf_duplicate_outer_uuids SYNC")

    node_1.query("DROP TABLE IF EXISTS uuid_tf_file_outer_uuid")
    node_1.query(
        f"CREATE TABLE uuid_tf_file_outer_uuid (x UInt8 COLUMN_UUID '{outer_uuid}') "
        f"AS file('uuid_tf_outer.csv', 'CSV', 'x UInt8 COLUMN_UUID ''{function_uuid}''')"
    )
    assert column_uuid(node_1, "uuid_tf_file_outer_uuid", "x") == outer_uuid
    node_1.query("DROP TABLE uuid_tf_file_outer_uuid SYNC")

    node_1.query("DROP DATABASE IF EXISTS uuid_tf_memory_db")
    node_1.query("CREATE DATABASE uuid_tf_memory_db ENGINE = Memory")
    try:
        node_1.query(
            "CREATE TABLE uuid_tf_memory_db.t (x UInt8) "
            f"AS generateRandom('x UInt8 COLUMN_UUID ''{function_uuid}''')"
        )
        assert (
            column_uuid(node_1, "t", "x", database="uuid_tf_memory_db")
            == "00000000-0000-0000-0000-000000000000"
        )
    finally:
        node_1.query("DROP DATABASE IF EXISTS uuid_tf_memory_db")


def test_table_function_structure_nil_column_uuid_rejected(started_cluster):
    """
    A table-function structure string is user-written declarations: an explicit nil `COLUMN_UUID`
    is rejected with the feature enabled, with and without an outer column list.
    """
    nil_uuid = "00000000-0000-0000-0000-000000000000"

    node_1.query("DROP TABLE IF EXISTS uuid_tf_nil_structure")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            "CREATE TABLE uuid_tf_nil_structure "
            f"AS generateRandom('x UInt8 COLUMN_UUID ''{nil_uuid}''')"
        )
    assert "nil UUID" in str(exc.value)
    assert (
        node_1.query(
            "SELECT count() FROM system.tables WHERE database = currentDatabase() "
            "AND name = 'uuid_tf_nil_structure'"
        ).strip()
        == "0"
    )

    node_1.query("DROP TABLE IF EXISTS uuid_tf_nil_structure_outer")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            "CREATE TABLE uuid_tf_nil_structure_outer (x UInt8) "
            f"AS generateRandom('x UInt8 COLUMN_UUID ''{nil_uuid}''')"
        )
    assert "nil UUID" in str(exc.value)
    assert (
        node_1.query(
            "SELECT count() FROM system.tables WHERE database = currentDatabase() "
            "AND name = 'uuid_tf_nil_structure_outer'"
        ).strip()
        == "0"
    )

    for table, query in (
        (
            "uuid_tf_nil_format_outer",
            f"CREATE TABLE uuid_tf_nil_format_outer (x UInt8) "
            f"AS format('CSV', 'x UInt8 COLUMN_UUID ''{nil_uuid}''', '1')",
        ),
        (
            "uuid_tf_nil_null_outer",
            f"CREATE TABLE uuid_tf_nil_null_outer (x UInt8) "
            f"AS null('x UInt8 COLUMN_UUID ''{nil_uuid}''')",
        ),
        (
            "uuid_tf_nil_values",
            f"CREATE TABLE uuid_tf_nil_values "
            f"AS values('x UInt8 COLUMN_UUID ''{nil_uuid}''', '1')",
        ),
    ):
        node_1.query(f"DROP TABLE IF EXISTS {table}")
        with pytest.raises(QueryRuntimeException) as exc:
            node_1.query(query)
        assert "nil UUID" in str(exc.value)
        assert (
            node_1.query(
                "SELECT count() FROM system.tables WHERE database = currentDatabase() "
                f"AND name = '{table}'"
            ).strip()
            == "0"
        )


def test_replicated_database_rejects_table_function_structure_uuids(started_cluster):
    """
    A Replicated database executes CREATE through its DDL worker, which treats arguments as
    already checked. Explicit outer columns must still validate the table-function structure on
    the initiator, before the query is replicated.
    """
    db = "uuid_tf_replicated_structure"
    nil_uuid = "00000000-0000-0000-0000-000000000000"
    node_1.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    node_1.query(
        f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', 'shard1', 'replica1')"
    )
    try:
        for table, query in (
            (
                "t_generate",
                f"CREATE TABLE {db}.t_generate (x UInt8) "
                f"AS generateRandom('x UInt8 COLUMN_UUID ''{nil_uuid}''')",
            ),
            (
                "t_format",
                f"CREATE TABLE {db}.t_format (x UInt8) "
                f"AS format('CSV', 'x UInt8 COLUMN_UUID ''{nil_uuid}''', '1')",
            ),
            (
                "t_null",
                f"CREATE TABLE {db}.t_null (x UInt8) AS null('x UInt8 COLUMN_UUID ''{nil_uuid}''')",
            ),
        ):
            with pytest.raises(QueryRuntimeException) as exc:
                node_1.query(query)
            assert "nil UUID" in str(exc.value)
            assert (
                node_1.query(
                    f"SELECT count() FROM system.tables WHERE database = '{db}' AND name = '{table}'"
                ).strip()
                == "0"
            )
    finally:
        node_1.query(f"DROP DATABASE IF EXISTS {db} SYNC")


def test_on_cluster_alter_from_host_without_database(started_cluster):
    """
    `ALTER ... ON CLUSTER ADD COLUMN` is generated on the submitting host, which may not have the
    target database at all; every worker must still get the same UUID.
    """
    node_1.query("DROP DATABASE IF EXISTS uuid_remote ON CLUSTER 'cluster'")
    node_1.query("CREATE DATABASE uuid_remote ON CLUSTER 'cluster' ENGINE = Atomic")
    node_1.query(
        "CREATE TABLE uuid_remote.t ON CLUSTER 'cluster' (x UInt8) ENGINE = MergeTree ORDER BY tuple()"
    )

    assert (
        node_3.query("SELECT count() FROM system.databases WHERE name = 'uuid_remote'").strip()
        == "0"
    )

    node_3.query("ALTER TABLE uuid_remote.t ON CLUSTER 'cluster' ADD COLUMN y UInt8")

    uuid_1 = column_uuid(node_1, "t", "y", database="uuid_remote")
    uuid_2 = column_uuid(node_2, "t", "y", database="uuid_remote")
    assert uuid_1 != "00000000-0000-0000-0000-000000000000"
    assert uuid_1 == uuid_2


def test_alter_add_nested_column(started_cluster):
    """
    `ALTER ... ADD COLUMN n Nested(...)` materializes several physical columns; each of them gets its own
    deterministic UUID, so the same ALTER on another host yields the same identities.
    """
    node_1.query("DROP TABLE IF EXISTS uuid_nested_alter")
    node_1.query(
        "CREATE TABLE uuid_nested_alter (x UInt8) ENGINE = MergeTree ORDER BY tuple()"
    )
    node_1.query(
        "ALTER TABLE uuid_nested_alter ADD COLUMN n Nested(a UInt8, b UInt8)"
    )

    result = node_1.query(
        "SELECT name, uuid FROM system.columns WHERE table = 'uuid_nested_alter' "
        "AND name IN ('n.a', 'n.b') ORDER BY name"
    )
    rows = [line.split("\t") for line in result.strip().split("\n")]
    assert len(rows) == 2
    assert all(uuid != "00000000-0000-0000-0000-000000000000" for _, uuid in rows)
    assert rows[0][1] != rows[1][1]


def test_table_function_column_uuid(started_cluster):
    """
    A table created from a table function stores the generated UUIDs, even when the function rebuilds
    its structure from its arguments instead of the cached columns (`filesystem` has a fixed schema).
    """
    node_1.query("DROP TABLE IF EXISTS uuid_function_generate_random")
    node_1.query(
        "CREATE TABLE uuid_function_generate_random AS generateRandom('x UInt8', 1)"
    )
    assert (
        column_uuid(node_1, "uuid_function_generate_random", "x")
        != "00000000-0000-0000-0000-000000000000"
    )

    node_1.query("DROP TABLE IF EXISTS uuid_function_filesystem")
    node_1.query("CREATE TABLE uuid_function_filesystem AS filesystem()")
    result = node_1.query(
        "SELECT uuid FROM system.columns WHERE table = 'uuid_function_filesystem'"
    )
    non_zero_uuids(result)



def test_on_cluster_alter_with_local_database_of_another_engine(started_cluster):
    """
    The submitting host may have a database with the same name but an engine that cannot keep UUIDs
    (e.g. `Memory` after a local test database), while the workers use `Atomic`. The initiator must still
    generate one UUID for every worker.
    """
    node_1.query("DROP DATABASE IF EXISTS uuid_remote_mixed ON CLUSTER 'cluster'")
    node_1.query("CREATE DATABASE uuid_remote_mixed ON CLUSTER 'cluster' ENGINE = Atomic")
    node_1.query(
        "CREATE TABLE uuid_remote_mixed.t ON CLUSTER 'cluster' (x UInt8) ENGINE = MergeTree ORDER BY tuple()"
    )

    node_3.query("DROP DATABASE IF EXISTS uuid_remote_mixed")
    node_3.query("CREATE DATABASE uuid_remote_mixed ENGINE = Memory")

    node_3.query("ALTER TABLE uuid_remote_mixed.t ON CLUSTER 'cluster' ADD COLUMN z UInt8")

    uuid_1 = column_uuid(node_1, "t", "z", database="uuid_remote_mixed")
    uuid_2 = column_uuid(node_2, "t", "z", database="uuid_remote_mixed")
    assert uuid_1 != "00000000-0000-0000-0000-000000000000"
    assert uuid_1 == uuid_2


def test_inferred_engine_columns(started_cluster):
    """
    Engines that infer their columns while they are constructed have to follow the same UUID policy:
    `File` infers from the data and gets identities, while a `Merge` table in a database without UUID
    support must not inherit the identities of its source.
    """
    node_1.exec_in_container(
        ["bash", "-c", "printf 'x\nUInt8\n1\n' > /var/lib/clickhouse/user_files/uuid_schema.csv"]
    )

    node_1.query("DROP TABLE IF EXISTS uuid_inferred_file")
    node_1.query(
        "CREATE TABLE uuid_inferred_file ENGINE = File(CSVWithNamesAndTypes, 'uuid_schema.csv')"
    )
    inferred_uuid = column_uuid(node_1, "uuid_inferred_file", "x")
    assert inferred_uuid != "00000000-0000-0000-0000-000000000000"

    # The inferred schema and its identities are written into the stored definition; a restart reads them
    # back from wherever the database metadata is kept (a local or a remote database disk).
    node_1.restart_clickhouse()
    assert column_uuid(node_1, "uuid_inferred_file", "x") == inferred_uuid

    node_1.query("DROP DATABASE IF EXISTS uuid_memory_db")
    node_1.query("CREATE DATABASE uuid_memory_db ENGINE = Memory")
    node_1.query(
        "CREATE TABLE uuid_memory_db.inferred ENGINE = Merge('default', '^uuid_inferred_file$')"
    )
    result = node_1.query(
        "SELECT uuid FROM system.columns WHERE database = 'uuid_memory_db' AND table = 'inferred'"
    )
    zero_uuids(result)


def test_backup_restore_keeps_uuid(started_cluster):
    """
    A backup of a replicated table taken before its first replicated metadata ALTER rebuilds the
    definition from the ZooKeeper `/columns` node; the column identities must survive it.
    """
    for node in (node_1, node_2):
        node.query("DROP TABLE IF EXISTS uuid_backup SYNC")

    node_1.query(
        "CREATE TABLE uuid_backup (x UInt8) "
        "ENGINE = ReplicatedMergeTree('/clickhouse/tables/uuid_backup', '{replica}') ORDER BY tuple()"
    )
    node_2.query(
        "CREATE TABLE uuid_backup (x UInt8) "
        "ENGINE = ReplicatedMergeTree('/clickhouse/tables/uuid_backup', '{replica}') ORDER BY tuple()"
    )
    uuid_before = column_uuid(node_1, "uuid_backup", "x")
    assert uuid_before != "00000000-0000-0000-0000-000000000000"

    node_1.query("BACKUP TABLE uuid_backup TO Disk('backups', 'uuid_backup.zip')")
    node_1.query("DROP TABLE uuid_backup SYNC")
    node_2.query("DROP TABLE uuid_backup SYNC")
    node_1.query("RESTORE TABLE uuid_backup FROM Disk('backups', 'uuid_backup.zip')")

    assert column_uuid(node_1, "uuid_backup", "x") == uuid_before


def test_backup_restore_memory_first_replica_keeps_nil(started_cluster):
    """
    When the first replica is in a Memory database, the shared schema has no column UUIDs. A second
    Atomic replica must not publish locally generated UUIDs, and a backup must keep nil identities.
    """
    keeper_path = "/clickhouse/tables/uuid_backup_memory_first"
    node_1.query("DROP TABLE IF EXISTS default.uuid_backup_atomic_nil SYNC")
    node_2.query("DROP DATABASE IF EXISTS uuid_backup_mem_db")
    node_2.query("CREATE DATABASE uuid_backup_mem_db ENGINE = Memory")
    node_2.query("DROP TABLE IF EXISTS uuid_backup_mem_db.uuid_backup_mem SYNC")

    node_2.query(
        "CREATE TABLE uuid_backup_mem_db.uuid_backup_mem (x UInt8) "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r1') ORDER BY tuple()"
    )
    node_1.query(
        "CREATE TABLE uuid_backup_atomic_nil (x UInt8) "
        f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r2') ORDER BY tuple()"
    )
    zero_uuids(node_1.query(
        "SELECT uuid FROM system.columns WHERE database = 'default' AND table = 'uuid_backup_atomic_nil'"
    ))

    node_1.query("BACKUP TABLE uuid_backup_atomic_nil TO Disk('backups', 'uuid_backup_nil.zip')")
    node_1.query("DROP TABLE uuid_backup_atomic_nil SYNC")
    node_2.query("DROP TABLE uuid_backup_mem_db.uuid_backup_mem SYNC")
    node_1.query("RESTORE TABLE uuid_backup_atomic_nil FROM Disk('backups', 'uuid_backup_nil.zip')")

    zero_uuids(node_1.query(
        "SELECT uuid FROM system.columns WHERE database = 'default' AND table = 'uuid_backup_atomic_nil'"
    ))
    node_1.query("DROP TABLE uuid_backup_atomic_nil SYNC")


def test_attach_table_function_keeps_uuid(started_cluster):
    """
    A table created from a table function with a static structure (`numbers`) rebuilds its columns from
    its arguments; the identity stored in the definition must be published for `ATTACH` and on restart.
    """
    explicit_uuid = "cccccccc-0000-4000-8000-000000008409"
    node_1.query("DROP TABLE IF EXISTS uuid_attach_numbers")
    node_1.query(
        f"ATTACH TABLE uuid_attach_numbers UUID 'dddddddd-0000-4000-8000-000000008409' "
        f"(number UInt64 COLUMN_UUID '{explicit_uuid}') AS numbers(3)"
    )
    assert column_uuid(node_1, "uuid_attach_numbers", "number") == explicit_uuid

    node_1.restart_clickhouse()

    assert column_uuid(node_1, "uuid_attach_numbers", "number") == explicit_uuid


def test_materialized_view_modify_query_keeps_uuid(started_cluster):
    """
    `ALTER TABLE mv MODIFY QUERY` keeps the identity of an output column that survives the change, and
    gives a new output column a stable one; both survive a restart.
    """
    node_1.query("DROP TABLE IF EXISTS uuid_mv")
    node_1.query("DROP TABLE IF EXISTS uuid_mv_target")
    node_1.query("CREATE TABLE uuid_mv_target (x UInt8, y UInt8) ENGINE = Memory")
    node_1.query(
        "CREATE MATERIALIZED VIEW uuid_mv TO uuid_mv_target AS SELECT toUInt8(1) AS x"
    )
    uuid_before = column_uuid(node_1, "uuid_mv", "x")
    assert uuid_before != "00000000-0000-0000-0000-000000000000"

    node_1.query("ALTER TABLE uuid_mv MODIFY QUERY SELECT toUInt8(2) AS x, toUInt8(3) AS y")
    assert column_uuid(node_1, "uuid_mv", "x") == uuid_before
    uuid_new = column_uuid(node_1, "uuid_mv", "y")
    assert uuid_new != "00000000-0000-0000-0000-000000000000"

    node_1.restart_clickhouse()

    assert column_uuid(node_1, "uuid_mv", "x") == uuid_before
    assert column_uuid(node_1, "uuid_mv", "y") == uuid_new



def test_refreshable_materialized_view_after_disabling(started_cluster):
    """
    A replacement refresh re-creates the target from its stored definition internally. With column
    UUIDs disabled, the stored COLUMN_UUID clauses must stay accepted and the target must keep its
    identities.
    """
    config = "/etc/clickhouse-server/config.d/enable_uuids_for_columns_is_true.xml"
    node_1.query("DROP TABLE IF EXISTS uuid_refresh_mv SYNC")
    node_1.query("DROP TABLE IF EXISTS uuid_refresh_target SYNC")

    try:
        node_1.query(
            "CREATE TABLE uuid_refresh_target (x UInt8) ENGINE = MergeTree ORDER BY tuple()"
        )
        node_1.query(
            "CREATE MATERIALIZED VIEW uuid_refresh_mv "
            "REFRESH EVERY 1 YEAR SETTINGS refresh_retries = 0 "
            "TO uuid_refresh_target EMPTY AS SELECT toUInt8(7) AS x"
        )
        target_uuid = column_uuid(node_1, "uuid_refresh_target", "x")
        assert target_uuid != "00000000-0000-0000-0000-000000000000"

        node_1.query("SYSTEM REFRESH VIEW uuid_refresh_mv")
        node_1.query("SYSTEM WAIT VIEW uuid_refresh_mv")
        assert column_uuid(node_1, "uuid_refresh_target", "x") == target_uuid

        try:
            node_1.exec_in_container(["bash", "-c", f"sed -i 's|true|false|' {config}"])
            node_1.restart_clickhouse()
            node_1.query("SYSTEM REFRESH VIEW uuid_refresh_mv")
            node_1.query("SYSTEM WAIT VIEW uuid_refresh_mv")
        finally:
            node_1.exec_in_container(["bash", "-c", f"sed -i 's|false|true|' {config}"])
            node_1.restart_clickhouse()

        assert column_uuid(node_1, "uuid_refresh_target", "x") == target_uuid
    finally:
        node_1.query("DROP TABLE IF EXISTS uuid_refresh_mv SYNC")
        node_1.query("DROP TABLE IF EXISTS uuid_refresh_target SYNC")


def test_materialized_view_replicated_inner_keeps_view_uuid(started_cluster):
    """
    Altering a materialized view with a replicated inner table must not replace the view's own
    column identities with the inner table's shared Keeper identities.
    """
    keeper_path = "/clickhouse/tables/uuid_mv_replicated_inner"
    first_uuid = "11111111-1111-4111-8111-111111111111"
    second_uuid = "22222222-2222-4222-8222-222222222222"
    node_1.query("DROP TABLE IF EXISTS uuid_mv_replicated_a SYNC")
    node_2.query("DROP TABLE IF EXISTS uuid_mv_replicated_b SYNC")

    try:
        node_1.query(
            f"CREATE MATERIALIZED VIEW uuid_mv_replicated_a "
            f"(x UInt8 COLUMN_UUID '{first_uuid}') "
            f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r1') ORDER BY tuple() "
            f"AS SELECT toUInt8(1) AS x"
        )
        node_2.query(
            f"CREATE MATERIALIZED VIEW uuid_mv_replicated_b "
            f"(x UInt8 COLUMN_UUID '{second_uuid}') "
            f"ENGINE = ReplicatedMergeTree('{keeper_path}', 'r2') ORDER BY tuple() "
            f"AS SELECT toUInt8(1) AS x"
        )
        assert column_uuid(node_1, "uuid_mv_replicated_a", "x") == first_uuid
        assert column_uuid(node_2, "uuid_mv_replicated_b", "x") == second_uuid

        target_uuid = node_2.query(
            "SELECT uuid FROM system.tables WHERE database = 'default' AND table = 'uuid_mv_replicated_b'"
        ).strip()
        inner_name = f".inner_id.{target_uuid}"
        assert column_uuid(node_2, inner_name, "x") == first_uuid

        node_2.query(
            "ALTER TABLE uuid_mv_replicated_b MODIFY QUERY SELECT toUInt8(2) AS x"
        )
        assert column_uuid(node_2, "uuid_mv_replicated_b", "x") == second_uuid

        node_2.query(
            "ALTER TABLE uuid_mv_replicated_b MODIFY COMMENT 'replicated inner view'"
        )
        assert column_uuid(node_2, "uuid_mv_replicated_b", "x") == second_uuid

        node_2.restart_clickhouse()
        assert column_uuid(node_2, "uuid_mv_replicated_b", "x") == second_uuid
        assert column_uuid(node_2, inner_name, "x") == first_uuid
    finally:
        node_1.query("DROP TABLE IF EXISTS uuid_mv_replicated_a SYNC")
        node_2.query("DROP TABLE IF EXISTS uuid_mv_replicated_b SYNC")


def test_on_cluster_create_with_local_database_of_another_engine(started_cluster):
    """
    `CREATE TABLE ... ON CLUSTER` submitted from a host whose same-named database cannot keep UUIDs
    must still give the workers (which use `Atomic`) one shared identity.
    """
    node_1.query("DROP DATABASE IF EXISTS uuid_remote_create ON CLUSTER 'cluster'")
    node_1.query("CREATE DATABASE uuid_remote_create ON CLUSTER 'cluster' ENGINE = Atomic")

    node_3.query("DROP DATABASE IF EXISTS uuid_remote_create")
    node_3.query("CREATE DATABASE uuid_remote_create ENGINE = Memory")

    node_3.query(
        "CREATE TABLE uuid_remote_create.t ON CLUSTER 'cluster' (x UInt8) ENGINE = MergeTree ORDER BY tuple()"
    )

    uuid_1 = column_uuid(node_1, "t", "x", database="uuid_remote_create")
    uuid_2 = column_uuid(node_2, "t", "x", database="uuid_remote_create")
    assert uuid_1 != "00000000-0000-0000-0000-000000000000"
    assert uuid_1 == uuid_2


def test_nested_explicit_uuid_in_create_and_alter(started_cluster):
    """
    An explicit `COLUMN_UUID` on a `Nested` declaration maps deterministically onto the flattened columns,
    so `CREATE` and `ALTER ... ADD COLUMN` produce the same identities for the same input.
    """
    explicit_uuid = "11111111-1111-1111-1111-111111111111"

    node_1.query("DROP TABLE IF EXISTS uuid_nested_explicit_create")
    node_1.query(
        f"CREATE TABLE uuid_nested_explicit_create (x UInt8, n Nested(a UInt8, b UInt8) COLUMN_UUID '{explicit_uuid}') "
        "ENGINE = MergeTree ORDER BY tuple()"
    )

    node_1.query("DROP TABLE IF EXISTS uuid_nested_explicit_alter")
    node_1.query("CREATE TABLE uuid_nested_explicit_alter (x UInt8) ENGINE = MergeTree ORDER BY tuple()")
    node_1.query(
        f"ALTER TABLE uuid_nested_explicit_alter ADD COLUMN n Nested(a UInt8, b UInt8) COLUMN_UUID '{explicit_uuid}'"
    )

    for name in ("n.a", "n.b"):
        created = column_uuid(node_1, "uuid_nested_explicit_create", name)
        altered = column_uuid(node_1, "uuid_nested_explicit_alter", name)
        assert created != "00000000-0000-0000-0000-000000000000"
        assert created == altered



def test_duplicate_column_uuid_rejected(started_cluster):
    """
    One UUID has to identify one column inside a table: reusing an explicit `COLUMN_UUID` on another
    column in `CREATE` or `ALTER ... ADD COLUMN` is rejected.
    """
    explicit_uuid = "12121212-3434-5656-7878-9a9a9a9a9a9a"
    other_uuid = "56565656-7878-9a9a-bcbc-dededededede"

    node_1.query("DROP TABLE IF EXISTS uuid_duplicate_create")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            f"CREATE TABLE uuid_duplicate_create (a UInt8 COLUMN_UUID '{explicit_uuid}', "
            f"b UInt8 COLUMN_UUID '{explicit_uuid}') ENGINE = MergeTree ORDER BY tuple()"
        )
    assert "Column UUID" in str(exc.value)
    assert (
        node_1.query(
            "SELECT count() FROM system.tables WHERE database = currentDatabase() "
            "AND name = 'uuid_duplicate_create'"
        ).strip()
        == "0"
    )

    # A `Nested` declaration competes with its siblings for the same namespace.
    node_1.query("DROP TABLE IF EXISTS uuid_duplicate_nested")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            f"CREATE TABLE uuid_duplicate_nested (a UInt8 COLUMN_UUID '{explicit_uuid}', "
            f"n Nested(x UInt8, y UInt8) COLUMN_UUID '{explicit_uuid}') ENGINE = MergeTree ORDER BY tuple()"
        )
    assert "Column UUID" in str(exc.value)

    # ALTER cannot reuse the UUID of an existing column.
    node_1.query("DROP TABLE IF EXISTS uuid_duplicate_alter")
    node_1.query(
        f"CREATE TABLE uuid_duplicate_alter (a UInt8 COLUMN_UUID '{explicit_uuid}', b UInt8) "
        "ENGINE = MergeTree ORDER BY tuple()"
    )
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            f"ALTER TABLE uuid_duplicate_alter ADD COLUMN c UInt8 COLUMN_UUID '{explicit_uuid}'"
        )
    assert "Column UUID" in str(exc.value)
    assert column_uuid(node_1, "uuid_duplicate_alter", "a") == explicit_uuid
    assert (
        node_1.query(
            "SELECT count() FROM system.columns WHERE table = 'uuid_duplicate_alter' AND name = 'c'"
        ).strip()
        == "0"
    )

    # Two ADD COLUMNs of one statement cannot share a UUID either.
    node_1.query("DROP TABLE IF EXISTS uuid_duplicate_two_adds")
    node_1.query("CREATE TABLE uuid_duplicate_two_adds (a UInt8) ENGINE = MergeTree ORDER BY tuple()")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            f"ALTER TABLE uuid_duplicate_two_adds "
            f"ADD COLUMN b UInt8 COLUMN_UUID '{other_uuid}', "
            f"ADD COLUMN c UInt8 COLUMN_UUID '{other_uuid}'"
        )
    assert "Column UUID" in str(exc.value)

    # A derived identity of a flattened Nested element must not collide with an explicit sibling identity.
    node_1.query("DROP TABLE IF EXISTS uuid_nested_probe")
    node_1.query(
        f"CREATE TABLE uuid_nested_probe (n Nested(a UInt8) COLUMN_UUID '{explicit_uuid}') "
        "ENGINE = MergeTree ORDER BY tuple()"
    )
    derived_uuid = column_uuid(node_1, "uuid_nested_probe", "n.a")
    assert derived_uuid not in {"00000000-0000-0000-0000-000000000000", explicit_uuid}

    node_1.query("DROP TABLE IF EXISTS uuid_duplicate_derived_create")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            f"CREATE TABLE uuid_duplicate_derived_create (b UInt8 COLUMN_UUID '{derived_uuid}', "
            f"n Nested(a UInt8) COLUMN_UUID '{explicit_uuid}') ENGINE = MergeTree ORDER BY tuple()"
        )
    assert "Column UUID" in str(exc.value)

    node_1.query("DROP TABLE IF EXISTS uuid_duplicate_derived_alter")
    node_1.query(
        f"CREATE TABLE uuid_duplicate_derived_alter (b UInt8 COLUMN_UUID '{derived_uuid}') "
        "ENGINE = MergeTree ORDER BY tuple()"
    )
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            f"ALTER TABLE uuid_duplicate_derived_alter ADD COLUMN n Nested(a UInt8) COLUMN_UUID '{explicit_uuid}'"
        )
    assert "Column UUID" in str(exc.value)
    assert column_uuid(node_1, "uuid_duplicate_derived_alter", "b") == derived_uuid
    assert (
        node_1.query(
            "SELECT count() FROM system.columns WHERE table = 'uuid_duplicate_derived_alter' AND name = 'n.a'"
        ).strip()
        == "0"
    )

    # Two Nested declarations in one ALTER cannot reuse the declared parent identity either.
    node_1.query("DROP TABLE IF EXISTS uuid_duplicate_nested_adds")
    node_1.query("CREATE TABLE uuid_duplicate_nested_adds (a UInt8) ENGINE = MergeTree ORDER BY tuple()")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            f"ALTER TABLE uuid_duplicate_nested_adds "
            f"ADD COLUMN n1 Nested(x UInt8) COLUMN_UUID '{other_uuid}', "
            f"ADD COLUMN n2 Nested(y UInt8) COLUMN_UUID '{other_uuid}'"
        )
    assert "Column UUID" in str(exc.value)
    assert (
        node_1.query(
            "SELECT count() FROM system.columns WHERE table = 'uuid_duplicate_nested_adds' AND name LIKE 'n%.%'"
        ).strip()
        == "0"
    )

    # Distinct explicit UUIDs keep working.
    node_1.query("DROP TABLE IF EXISTS uuid_distinct_create")
    node_1.query(
        f"CREATE TABLE uuid_distinct_create (a UInt8 COLUMN_UUID '{explicit_uuid}', "
        f"b UInt8 COLUMN_UUID '{other_uuid}') ENGINE = MergeTree ORDER BY tuple()"
    )
    assert column_uuid(node_1, "uuid_distinct_create", "a") == explicit_uuid
    assert column_uuid(node_1, "uuid_distinct_create", "b") == other_uuid


def test_distributed_on_cluster_columns_have_shared_uuid(started_cluster):
    """
    A Distributed table created ON CLUSTER without an explicit column list infers its schema on every
    worker; the logical table must have the same column UUID on all hosts despite different local shard
    source tables.
    """
    node_3.query("DROP TABLE IF EXISTS uuid_dist ON CLUSTER 'cluster'")
    for node in (node_1, node_2):
        node.query("DROP TABLE IF EXISTS uuid_dist_src")

    try:
        node_1.query(
            "CREATE TABLE uuid_dist_src (x UInt8 COLUMN_UUID '55555555-5555-5555-5555-555555555551') "
            "ENGINE = MergeTree ORDER BY tuple()"
        )
        node_2.query(
            "CREATE TABLE uuid_dist_src (x UInt8 COLUMN_UUID '55555555-5555-5555-5555-555555555552') "
            "ENGINE = MergeTree ORDER BY tuple()"
        )
        node_3.query(
            "CREATE TABLE uuid_dist ON CLUSTER 'cluster' "
            "ENGINE = Distributed('cluster', 'default', 'uuid_dist_src')"
        )

        uuid_1 = column_uuid(node_1, "uuid_dist", "x")
        uuid_2 = column_uuid(node_2, "uuid_dist", "x")
        assert uuid_1 != "00000000-0000-0000-0000-000000000000"
        assert uuid_1 == uuid_2
        table_uuid_1 = node_1.query(
            "SELECT uuid FROM system.tables WHERE database = 'default' AND name = 'uuid_dist'"
        ).strip()
        table_uuid_2 = node_2.query(
            "SELECT uuid FROM system.tables WHERE database = 'default' AND name = 'uuid_dist'"
        ).strip()
        assert table_uuid_1 == table_uuid_2
    finally:
        node_3.query("DROP TABLE IF EXISTS uuid_dist ON CLUSTER 'cluster'")
        for node in (node_1, node_2):
            node.query("DROP TABLE IF EXISTS uuid_dist_src")


def test_timeseries_inner_column_uuid_validation(started_cluster):
    """
    User-written TimeSeries INNER COLUMNS are validated before any hidden inner table is created.
    """
    duplicate_uuid = "77777777-7777-7777-7777-777777777771"
    nil_uuid = "00000000-0000-0000-0000-000000000000"
    node_1.query("DROP TABLE IF EXISTS uuid_ts_inner_dup")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            f"CREATE TABLE uuid_ts_inner_dup ENGINE = TimeSeries "
            f"TAGS INNER COLUMNS (id UInt64 COLUMN_UUID '{duplicate_uuid}', metric_name String COLUMN_UUID '{duplicate_uuid}')",
            settings={"enable_time_series_table": 1},
        )
    assert "Column UUID" in str(exc.value)
    assert (
        node_1.query(
            "SELECT count() FROM system.tables WHERE database = currentDatabase() "
            "AND (name = 'uuid_ts_inner_dup' OR name LIKE '.inner_id.%')"
        ).strip()
        == "0"
    )

    node_1.query("DROP TABLE IF EXISTS uuid_ts_inner_nil")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            f"CREATE TABLE uuid_ts_inner_nil ENGINE = TimeSeries "
            f"TAGS INNER COLUMNS (id UInt64 COLUMN_UUID '{nil_uuid}')",
            settings={"enable_time_series_table": 1},
        )
    assert "nil UUID" in str(exc.value)
    assert (
        node_1.query(
            "SELECT count() FROM system.tables WHERE database = currentDatabase() "
            "AND (name = 'uuid_ts_inner_nil' OR name LIKE '.inner_id.%')"
        ).strip()
        == "0"
    )

    # A derived identity of a flattened Nested inner column must be checked before any inner table exists.
    derived_table_uuid = "cccccccc-cccc-cccc-cccc-cccccccccccc"
    parent_uuid = "11111111-1111-1111-1111-111111111111"
    derived_uuid = "b0923ec0-03ad-4a53-a612-9fb14a29d937"
    node_1.query("DROP TABLE IF EXISTS uuid_ts_inner_derived")
    with pytest.raises(QueryRuntimeException) as exc:
        node_1.query(
            f"CREATE TABLE uuid_ts_inner_derived UUID '{derived_table_uuid}' ENGINE = TimeSeries "
            f"TAGS INNER COLUMNS (n Nested(a UInt8) COLUMN_UUID '{parent_uuid}', "
            f"extra UInt8 COLUMN_UUID '{derived_uuid}')",
            settings={"enable_time_series_table": 1},
        )
    assert "Column UUID" in str(exc.value)
    assert (
        node_1.query(
            f"SELECT count() FROM system.tables WHERE database = currentDatabase() "
            f"AND (name = 'uuid_ts_inner_derived' OR name LIKE '.inner_id.%{derived_table_uuid}')"
        ).strip()
        == "0"
    )


def test_timeseries_columns_have_uuids(started_cluster):
    """
    `TimeSeries` re-normalizes its outer columns during construction; their UUIDs must survive
    creation and a reload.
    """
    node_1.query("DROP TABLE IF EXISTS uuid_timeseries")
    node_1.query("CREATE TABLE uuid_timeseries ENGINE = TimeSeries", settings={"enable_time_series_table": 1})
    before = table_column_uuids(node_1, "uuid_timeseries")
    assert before
    assert all(uuid != "00000000-0000-0000-0000-000000000000" for uuid in before.values())
    outer_uuid = node_1.query(
        "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND table = 'uuid_timeseries'"
    ).strip()
    inner_before = node_1.query(
        f"SELECT table, name, uuid FROM system.columns WHERE database = currentDatabase() "
        f"AND table LIKE '%{outer_uuid}' ORDER BY table, name"
    ).strip()
    assert inner_before
    for row in inner_before.splitlines():
        assert row.split("\t")[2] != "00000000-0000-0000-0000-000000000000"

    node_1.query("DETACH TABLE uuid_timeseries")
    node_1.query("ATTACH TABLE uuid_timeseries", settings={"enable_time_series_table": 1})
    after_attach = table_column_uuids(node_1, "uuid_timeseries")
    assert after_attach == before

    node_1.restart_clickhouse()
    after_restart = table_column_uuids(node_1, "uuid_timeseries")
    assert after_restart == before
    inner_after = node_1.query(
        f"SELECT table, name, uuid FROM system.columns WHERE database = currentDatabase() "
        f"AND table LIKE '%{outer_uuid}' ORDER BY table, name"
    ).strip()
    assert inner_after == inner_before

    # Explicit inner-column identities must not leak through rendered definitions.
    node_1.query("DROP TABLE IF EXISTS uuid_timeseries_inner_show")
    node_1.query(
        "CREATE TABLE uuid_timeseries_inner_show ENGINE = TimeSeries "
        "TAGS INNER COLUMNS (id UInt64 COLUMN_UUID '88888888-8888-8888-8888-888888888888')",
        settings={"enable_time_series_table": 1},
    )
    assert "COLUMN_UUID" not in node_1.query("SHOW CREATE TABLE uuid_timeseries_inner_show")
    explicit_inner_uuid = node_1.query(
        "SELECT uuid FROM system.columns WHERE database = currentDatabase() "
        "AND table LIKE '.inner_id.tags.%' AND table LIKE '%' || "
        "(SELECT uuid FROM system.tables WHERE database = currentDatabase() AND table = 'uuid_timeseries_inner_show') "
        "AND name = 'id'"
    ).strip()
    assert explicit_inner_uuid == "88888888-8888-8888-8888-888888888888"
    create_query = node_1.query(
        "SELECT create_table_query FROM system.tables "
        "WHERE database = currentDatabase() AND table = 'uuid_timeseries_inner_show'"
    )
    assert "COLUMN_UUID" not in create_query


def test_on_cluster_alter_replay_does_not_mint_uuids(started_cluster):
    """
    When the submitting host has the feature disabled and a replay host has it enabled, the replay
    must not mint a random UUID for the added column on that host.
    """
    config = "/etc/clickhouse-server/config.d/enable_uuids_for_columns_is_true.xml"
    node_1.query("DROP TABLE IF EXISTS uuid_replay_mint ON CLUSTER 'cluster'")
    node_1.query(
        "CREATE TABLE uuid_replay_mint ON CLUSTER 'cluster' (x UInt8) ENGINE = MergeTree ORDER BY tuple()"
    )
    node_1.query("DROP TABLE IF EXISTS uuid_nil_owner SYNC")
    node_2.query("DROP TABLE IF EXISTS uuid_nil_replica SYNC")
    x_uuid = column_uuid(node_1, "uuid_replay_mint", "x")
    assert x_uuid != "00000000-0000-0000-0000-000000000000"

    try:
        node_1.exec_in_container(["bash", "-c", f"sed -i 's|true|false|' {config}"])
        node_1.restart_clickhouse()
        node_1.query(
            "ALTER TABLE uuid_replay_mint ON CLUSTER 'cluster' ADD COLUMN y UInt8"
        )
        node_1.query(
            "CREATE TABLE uuid_nil_owner (x UInt8) "
            "ENGINE = ReplicatedMergeTree('/clickhouse/tables/uuid_nil_owner', 'r1') ORDER BY tuple()"
        )
    finally:
        node_1.exec_in_container(["bash", "-c", f"sed -i 's|false|true|' {config}"])
        node_1.restart_clickhouse()

    uuids_1 = table_column_uuids(node_1, "uuid_replay_mint")
    uuids_2 = table_column_uuids(node_2, "uuid_replay_mint")
    assert uuids_1 == uuids_2
    assert uuids_1["x"] == x_uuid
    assert uuids_1["y"] == "00000000-0000-0000-0000-000000000000"

    # A second replica created while the feature is enabled must adopt the empty identities of the
    # existing schema, not keep the fresh local UUIDs generated for its CREATE query.
    node_2.query(
        "CREATE TABLE uuid_nil_replica (x UInt8) "
        "ENGINE = ReplicatedMergeTree('/clickhouse/tables/uuid_nil_owner', 'r2') ORDER BY tuple()"
    )
    zero_uuids(node_1.query(
        "SELECT uuid FROM system.columns WHERE database = 'default' AND table = 'uuid_nil_owner' AND name = 'x'"
    ))
    zero_uuids(node_2.query(
        "SELECT uuid FROM system.columns WHERE database = 'default' AND table = 'uuid_nil_replica' AND name = 'x'"
    ))


def test_materialized_view_timeseries_on_cluster_has_shared_uuids(started_cluster):
    """
    The generated outer columns of a TimeSeries target of a materialized view must receive
    shared nonzero UUIDs on every host of an ON CLUSTER create and keep them across a reload.
    """
    view = "uuid_mv_ts_enabled"
    node_1.query(f"DROP TABLE IF EXISTS {view} ON CLUSTER 'cluster'")
    try:
        node_1.query(
            f"CREATE MATERIALIZED VIEW {view} ON CLUSTER 'cluster' ENGINE = TimeSeries "
            "AS SELECT 'x' AS metric_name, map() AS tags, [(now64(), toFloat64(1))] AS samples",
            settings={"enable_time_series_table": 1},
        )

        target_1, rows_1 = materialized_view_timeseries_uuids(node_1, view)
        target_2, rows_2 = materialized_view_timeseries_uuids(node_2, view)
        assert target_1 and target_2
        assert rows_1 and rows_2
        non_zero_uuids("\n".join(uuid for _, _, uuid in rows_1))
        non_zero_uuids("\n".join(uuid for _, _, uuid in rows_2))
        assert rows_1 == rows_2

        outer_columns = table_column_uuids(node_2, target_2[0])
        assert {"help", "histograms", "metric_family", "type", "unit"} <= set(outer_columns)
        assert all(uuid != "00000000-0000-0000-0000-000000000000" for uuid in outer_columns.values())

        node_2.restart_clickhouse()
        _, rows_after_restart = materialized_view_timeseries_uuids(node_2, view)
        assert rows_after_restart == rows_2
    finally:
        node_1.query(f"DROP TABLE IF EXISTS {view} ON CLUSTER 'cluster'")


def test_materialized_view_timeseries_on_cluster_follows_initiator(started_cluster):
    """
    A materialized view backed by TimeSeries must follow the initiator's column UUID setting on
    every host, including the hidden inner tables, in both mixed-setting directions.
    """
    config = "/etc/clickhouse-server/config.d/enable_uuids_for_columns_is_true.xml"
    disabled_view = "uuid_mv_ts_disabled"
    enabled_view = "uuid_mv_ts_enabled_mixed"
    node_1.query(f"DROP TABLE IF EXISTS {disabled_view}, {enabled_view} ON CLUSTER 'cluster'")
    try:
        try:
            node_1.exec_in_container(["bash", "-c", f"sed -i 's|true|false|' {config}"])
            node_1.restart_clickhouse()

            node_1.query(
                f"CREATE MATERIALIZED VIEW {disabled_view} ON CLUSTER 'cluster' ENGINE = TimeSeries "
                "AS SELECT 'x' AS metric_name, map() AS tags, [(now64(), toFloat64(1))] AS samples",
                settings={"enable_time_series_table": 1},
            )
            # node_1 hides system.columns.uuid while its feature is disabled; node_2 has it enabled.
            targets_2, rows_2 = materialized_view_timeseries_uuids(node_2, disabled_view)
            assert targets_2 and rows_2
            zero_uuids("\n".join(uuid for _, _, uuid in rows_2))

            # node_2 is still enabled; its host is the initiator of the second query while node_1 is disabled.
            node_2.query(
                f"CREATE MATERIALIZED VIEW {enabled_view} ON CLUSTER 'cluster' ENGINE = TimeSeries "
                "AS SELECT 'x' AS metric_name, map() AS tags, [(now64(), toFloat64(1))] AS samples",
                settings={"enable_time_series_table": 1},
            )
            rows_2 = materialized_view_timeseries_uuids(node_2, enabled_view)[1]
            assert rows_2
            non_zero_uuids("\n".join(uuid for _, _, uuid in rows_2))
        finally:
            node_1.exec_in_container(["bash", "-c", f"sed -i 's|false|true|' {config}"])
            node_1.restart_clickhouse()

        # The disabled batch must still have nil UUIDs on both hosts; the enabled batch must have
        # matching nonzero UUIDs on both hosts after node_1 re-enabled the feature.
        rows_1 = materialized_view_timeseries_uuids(node_1, disabled_view)[1]
        rows_2 = materialized_view_timeseries_uuids(node_2, disabled_view)[1]
        assert rows_1 and rows_2
        zero_uuids("\n".join(uuid for _, _, uuid in rows_1))
        zero_uuids("\n".join(uuid for _, _, uuid in rows_2))

        rows_1 = materialized_view_timeseries_uuids(node_1, enabled_view)[1]
        rows_2 = materialized_view_timeseries_uuids(node_2, enabled_view)[1]
        assert rows_1 and rows_2
        non_zero_uuids("\n".join(uuid for _, _, uuid in rows_1))
        assert rows_1 == rows_2
    finally:
        node_1.query(f"DROP TABLE IF EXISTS {disabled_view}, {enabled_view} ON CLUSTER 'cluster'")


def test_on_cluster_uuid_generation_follows_initiator(started_cluster):
    """
    `ON CLUSTER` workers must follow the submitting host's `enable_uuids_for_columns` value for
    schema and inner columns that are only generated on replay (engine-inferred and TimeSeries).
    """
    config = "/etc/clickhouse-server/config.d/enable_uuids_for_columns_is_true.xml"
    inferred_file = "uuid_mixed_setting_infer.csv"
    tables = {
        "inferred_disabled": "uuid_mixed_infer_disabled",
        "timeseries_disabled": "uuid_mixed_ts_disabled",
        "explicit_disabled": "uuid_mixed_explicit_disabled",
        "inferred_enabled": "uuid_mixed_infer_enabled",
        "timeseries_enabled": "uuid_mixed_ts_enabled",
    }

    for node in (node_1, node_2):
        node.exec_in_container(
            ["bash", "-c", f"printf 'x\nUInt8\n1\n' > /var/lib/clickhouse/user_files/{inferred_file}"]
        )
    node_1.query(
        "DROP TABLE IF EXISTS uuid_mixed_infer_disabled, uuid_mixed_ts_disabled, "
        "uuid_mixed_explicit_disabled, uuid_mixed_infer_enabled, uuid_mixed_ts_enabled "
        "ON CLUSTER 'cluster'"
    )

    try:
        try:
            node_1.exec_in_container(["bash", "-c", f"sed -i 's|true|false|' {config}"])
            node_1.restart_clickhouse()

            # The submitting host has column UUIDs disabled while node_2 still has them enabled.
            node_1.query(
                f"CREATE TABLE {tables['inferred_disabled']} ON CLUSTER 'cluster' "
                f"ENGINE = File(CSVWithNamesAndTypes, '{inferred_file}')"
            )
            node_1.query(
                f"CREATE TABLE {tables['timeseries_disabled']} ON CLUSTER 'cluster' ENGINE = TimeSeries",
                settings={"enable_time_series_table": 1},
            )
            node_1.query(
                f"CREATE TABLE {tables['explicit_disabled']} ON CLUSTER 'cluster' (x UInt8) ENGINE = Memory"
            )

            disabled_ts_names = time_series_table_names(node_2, tables["timeseries_disabled"])
            assert len(disabled_ts_names) > 1
            disabled_tables = [
                tables["inferred_disabled"],
                tables["explicit_disabled"],
                *disabled_ts_names,
            ]
            disabled_uuids_2 = table_uuids(node_2, disabled_tables)
            assert disabled_uuids_2
            zero_uuids("\n".join(uuid for _, _, uuid in disabled_uuids_2))

            # The submitting host has column UUIDs enabled while node_1 has them disabled.
            node_3.query(
                f"CREATE TABLE {tables['inferred_enabled']} ON CLUSTER 'cluster' "
                f"ENGINE = File(CSVWithNamesAndTypes, '{inferred_file}')"
            )
            node_3.query(
                f"CREATE TABLE {tables['timeseries_enabled']} ON CLUSTER 'cluster' ENGINE = TimeSeries",
                settings={"enable_time_series_table": 1},
            )

            enabled_ts_names = time_series_table_names(node_2, tables["timeseries_enabled"])
            assert len(enabled_ts_names) > 1
            enabled_tables = [tables["inferred_enabled"], *enabled_ts_names]
            enabled_uuids_2 = table_uuids(node_2, enabled_tables)
            assert enabled_uuids_2
            non_zero_uuids("\n".join(uuid for _, _, uuid in enabled_uuids_2))
        finally:
            node_1.exec_in_container(["bash", "-c", f"sed -i 's|false|true|' {config}"])
            node_1.restart_clickhouse()

        # Re-enabling the setting exposes the UUIDs persisted in node_1's definitions: the disabled
        # batch must still have zero identities and the enabled batch must match node_2's.
        assert table_uuids(node_1, disabled_tables) == disabled_uuids_2
        zero_uuids("\n".join(uuid for _, _, uuid in table_uuids(node_1, disabled_tables)))
        assert table_uuids(node_1, enabled_tables) == enabled_uuids_2
    finally:
        node_1.query(
            "DROP TABLE IF EXISTS uuid_mixed_infer_disabled, uuid_mixed_ts_disabled, "
            "uuid_mixed_explicit_disabled, uuid_mixed_infer_enabled, uuid_mixed_ts_enabled "
            "ON CLUSTER 'cluster'"
        )


def test_create_as_table_after_disabling(started_cluster):
    """
    A table created while the feature was enabled still loads after the setting is turned off, and
    `CREATE TABLE ... AS that_table` keeps working (it must not be mistaken for a user-written
    `COLUMN_UUID`). The copy itself gets no UUIDs while the feature is off.
    """
    config = "/etc/clickhouse-server/config.d/enable_uuids_for_columns_is_true.xml"
    try:
        node_1.query("DROP TABLE IF EXISTS uuid_source")
        node_1.query(
            "CREATE TABLE uuid_source (x UInt8) ENGINE = MergeTree ORDER BY tuple()"
        )
        source_uuid = column_uuid(node_1, "uuid_source", "x")
        assert source_uuid != "00000000-0000-0000-0000-000000000000"

        node_1.query("DROP TABLE IF EXISTS uuid_timeseries_source")
        node_1.query(
            "CREATE TABLE uuid_timeseries_source ENGINE = TimeSeries "
            "TAGS INNER COLUMNS (custom UInt8 COLUMN_UUID '11111111-1111-1111-1111-111111111111')",
            settings={"enable_time_series_table": 1},
        )

        node_1.query("DROP TABLE IF EXISTS uuid_tf_function_source")
        node_1.query(
            "CREATE TABLE uuid_tf_function_source "
            "AS generateRandom('x UInt8 COLUMN_UUID ''11111111-1111-4111-8111-111111111111''')"
        )
        tf_source_uuid = column_uuid(node_1, "uuid_tf_function_source", "x")
        assert tf_source_uuid == "11111111-1111-4111-8111-111111111111"

        node_1.query("DROP TABLE IF EXISTS uuid_tf_format_source")
        node_1.query(
            "CREATE TABLE uuid_tf_format_source "
            "AS format('CSV', 'x UInt8 COLUMN_UUID ''22222222-2222-4222-8222-222222222222''', '1')"
        )
        format_source_uuid = column_uuid(node_1, "uuid_tf_format_source", "x")
        assert format_source_uuid == "22222222-2222-4222-8222-222222222222"

        node_1.query("DROP TABLE IF EXISTS uuid_tf_url_rendered_copy")
        node_1.query("DROP TABLE IF EXISTS uuid_tf_url_source")
        node_1.query("DROP NAMED COLLECTION IF EXISTS uuid_tf_url_collection")
        node_1.query(
            "CREATE NAMED COLLECTION uuid_tf_url_collection AS "
            "url = 'http://127.0.0.1:1/file.csv', format = 'CSV'"
        )
        node_1.query(
            "CREATE TABLE uuid_tf_url_source (x UInt8) "
            "AS url(uuid_tf_url_collection, 'structure' = 'x UInt8 COLUMN_UUID ''44444444-4444-4444-8444-444444444444''')"
        )
        url_source_uuid = column_uuid(node_1, "uuid_tf_url_source", "x")
        assert url_source_uuid != "00000000-0000-0000-0000-000000000000"

        node_1.query("DROP TABLE IF EXISTS uuid_tf_concat_source")
        node_1.query(
            "CREATE TABLE uuid_tf_concat_source "
            "AS null(concat('x UInt8 COLUMN_', 'UUID ''33333333-3333-4333-8333-333333333333'''))"
        )
        concat_source_uuid = column_uuid(node_1, "uuid_tf_concat_source", "x")
        assert concat_source_uuid == "33333333-3333-4333-8333-333333333333"

        node_1.query("DROP TABLE IF EXISTS uuid_tf_object_storage_source")
        node_1.query(
            "CREATE TABLE uuid_tf_object_storage_source (x UInt16) "
            "AS azureBlobStorage("
            "'http://127.0.0.1:1/account', 'container', 'example.csv', 'CSV', 'none', "
            "if(1, 'x UInt8 COLUMN_UUID ''55555555-5555-4555-8555-555555555555''', 'x UInt8'))"
        )
        object_storage_source_uuid = column_uuid(node_1, "uuid_tf_object_storage_source", "x")
        assert object_storage_source_uuid != "00000000-0000-0000-0000-000000000000"

        node_1.query("DROP TABLE IF EXISTS uuid_tf_disk_source")
        node_1.query(
            "CREATE TABLE uuid_tf_disk_source (x UInt16) AS icebergLocal("
            "'somepath', "
            "'x UInt8 COLUMN_UUID ''66666666-6666-4666-8666-666666666666''', "
            "SETTINGS disk = 'default')"
        )
        disk_source_uuid = column_uuid(node_1, "uuid_tf_disk_source", "x")
        assert disk_source_uuid != "00000000-0000-0000-0000-000000000000"

        for table in (
            "uuid_tf_function_source",
            "uuid_tf_format_source",
            "uuid_tf_concat_source",
            "uuid_tf_url_source",
            "uuid_tf_object_storage_source",
            "uuid_tf_disk_source",
        ):
            assert "COLUMN_UUID" not in node_1.query(f"SHOW CREATE TABLE {table}")
            assert (
                node_1.query(
                    "SELECT create_table_query NOT LIKE '%COLUMN_UUID%' FROM system.tables "
                    f"WHERE database = currentDatabase() AND table = '{table}'"
                ).strip()
                == "1"
            )

        node_1.exec_in_container(
            ["bash", "-c", f"sed -i 's|true|false|' {config}"]
        )
        node_1.restart_clickhouse()

        assert (
            node_1.query(
                "SELECT count() FROM system.columns WHERE database = 'system' "
                "AND table = 'columns' AND name = 'uuid'"
            ).strip()
            == "0"
        )

        node_1.query("DROP TABLE IF EXISTS uuid_copy")
        node_1.query("CREATE TABLE uuid_copy AS uuid_source")
        assert (
            node_1.query(
                "SELECT create_table_query NOT LIKE '%COLUMN_UUID%' FROM system.tables "
                "WHERE database = currentDatabase() AND table = 'uuid_copy'"
            ).strip()
            == "1"
        )

        default_payload = (
            "c1 String DEFAULT noSuchFunction(1) "
            "COLUMN_UUID '11111111-1111-4111-8111-111111111111'"
        )
        default_payload_sql = default_payload.replace("'", "''")
        node_1.query("DROP DATABASE IF EXISTS uuid_values_default_review")
        node_1.query("CREATE DATABASE uuid_values_default_review ENGINE = Memory")
        try:
            node_1.query(
                "CREATE TABLE uuid_values_default_review.t AS "
                f"values('{default_payload_sql}', 'second')"
            )
            assert (
                node_1.query(
                    "SELECT count(), countIf(c1 = "
                    f"'{default_payload_sql}'), countIf(c1 = 'second') "
                    "FROM uuid_values_default_review.t"
                ).strip()
                == "2\t1\t1"
            )
            rendered_default = node_1.query(
                "SHOW CREATE TABLE uuid_values_default_review.t FORMAT TSVRaw"
            )
            assert "noSuchFunction(1)" in rendered_default
            node_1.query("DROP TABLE IF EXISTS uuid_values_default_review.copy")
            node_1.query(
                rendered_default.replace(
                    "uuid_values_default_review.t", "uuid_values_default_review.copy"
                )
            )
            assert (
                node_1.query(
                    "SELECT count(), countIf(c1 = "
                    f"'{default_payload_sql}'), countIf(c1 = 'second') "
                    "FROM uuid_values_default_review.copy"
                ).strip()
                == "2\t1\t1"
            )
        finally:
            node_1.query("DROP DATABASE IF EXISTS uuid_values_default_review")

        node_1.query("DROP TABLE IF EXISTS uuid_tf_function_copy")
        node_1.query("CREATE TABLE uuid_tf_function_copy AS uuid_tf_function_source")

        for table, copy_table in (
            ("uuid_tf_function_source", "uuid_tf_function_rendered_copy"),
            ("uuid_tf_format_source", "uuid_tf_format_rendered_copy"),
            ("uuid_tf_concat_source", "uuid_tf_concat_rendered_copy"),
            ("uuid_tf_url_source", "uuid_tf_url_rendered_copy"),
            ("uuid_tf_object_storage_source", "uuid_tf_object_storage_rendered_copy"),
            ("uuid_tf_disk_source", "uuid_tf_disk_rendered_copy"),
        ):
            rendered = node_1.query(f"SHOW CREATE TABLE {table} FORMAT TSVRaw")
            assert "COLUMN_UUID" not in rendered
            node_1.query(f"DROP TABLE IF EXISTS {copy_table}")
            node_1.query(rendered.replace(table, copy_table))

        payload = "x UInt8 COLUMN_UUID '11111111-1111-4111-8111-111111111111'"
        payload_sql = payload.replace("'", "''")
        node_1.query("DROP DATABASE IF EXISTS uuid_payload_review")
        node_1.query("CREATE DATABASE uuid_payload_review ENGINE = Memory")
        try:
            node_1.query(
                f"CREATE TABLE uuid_payload_review.t AS format('LineAsString', '{payload_sql}')"
            )
            assert (
                node_1.query("SELECT line FROM uuid_payload_review.t FORMAT TSVRaw").strip() == payload
            )
        finally:
            node_1.query("DROP DATABASE uuid_payload_review")

        node_1.query("DROP TABLE IF EXISTS uuid_timeseries_copy")
        node_1.query(
            "CREATE TABLE uuid_timeseries_copy AS uuid_timeseries_source",
            settings={"enable_time_series_table": 1},
        )
        assert (
            node_1.query(
                "SELECT create_table_query NOT LIKE '%COLUMN_UUID%' FROM system.tables "
                "WHERE database = currentDatabase() AND table = 'uuid_timeseries_copy'"
            ).strip()
            == "1"
        )

    finally:
        node_1.exec_in_container(
            ["bash", "-c", f"sed -i 's|false|true|' {config}"]
        )
        node_1.restart_clickhouse()

    # The copy was created while identities were disabled, so its stored definition carries none: after
    # re-enabling the feature its columns still have the nil UUID. The source keeps its identities.
    assert column_uuid(node_1, "uuid_source", "x") == source_uuid
    zero_uuids(node_1.query("SELECT uuid FROM system.columns WHERE table = 'uuid_copy'"))
    assert column_uuid(node_1, "uuid_tf_function_source", "x") == tf_source_uuid
    zero_uuids(node_1.query("SELECT uuid FROM system.columns WHERE table = 'uuid_tf_function_copy'"))
    zero_uuids(node_1.query("SELECT uuid FROM system.columns WHERE table = 'uuid_tf_function_rendered_copy'"))
    assert column_uuid(node_1, "uuid_tf_format_source", "x") == format_source_uuid
    zero_uuids(node_1.query("SELECT uuid FROM system.columns WHERE table = 'uuid_tf_format_rendered_copy'"))
    assert column_uuid(node_1, "uuid_tf_concat_source", "x") == concat_source_uuid
    zero_uuids(node_1.query("SELECT uuid FROM system.columns WHERE table = 'uuid_tf_concat_rendered_copy'"))
    assert column_uuid(node_1, "uuid_tf_url_source", "x") == url_source_uuid
    zero_uuids(node_1.query("SELECT uuid FROM system.columns WHERE table = 'uuid_tf_url_rendered_copy'"))
    assert column_uuid(node_1, "uuid_tf_object_storage_source", "x") == object_storage_source_uuid
    zero_uuids(node_1.query("SELECT uuid FROM system.columns WHERE table = 'uuid_tf_object_storage_rendered_copy'"))
    assert column_uuid(node_1, "uuid_tf_disk_source", "x") == disk_source_uuid
    zero_uuids(node_1.query("SELECT uuid FROM system.columns WHERE table = 'uuid_tf_disk_rendered_copy'"))
    node_1.query("DROP TABLE IF EXISTS uuid_tf_url_rendered_copy")
    node_1.query("DROP TABLE IF EXISTS uuid_tf_url_source")
    node_1.query("DROP NAMED COLLECTION IF EXISTS uuid_tf_url_collection")
    node_1.query("DROP TABLE IF EXISTS uuid_tf_object_storage_rendered_copy")
    node_1.query("DROP TABLE IF EXISTS uuid_tf_object_storage_source")
    node_1.query("DROP TABLE IF EXISTS uuid_tf_disk_rendered_copy")
    node_1.query("DROP TABLE IF EXISTS uuid_tf_disk_source")
    copy_table_uuid = node_1.query(
        "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND table = 'uuid_timeseries_copy'"
    ).strip()
    assert copy_table_uuid
    zero_uuids(node_1.query(
        f"SELECT uuid FROM system.columns WHERE database = currentDatabase() "
        f"AND (table = 'uuid_timeseries_copy' OR table LIKE '%{copy_table_uuid}')"
    ))


def test_format_data_argument_is_not_rewritten(started_cluster):
    """
    The data argument of `format` can contain text that parses as a column declaration list. It is
    row data, not a structure, and must be preserved when creating the table and when rendering or
    recreating its definition.
    """
    payload = "x UInt8 COLUMN_UUID '11111111-1111-4111-8111-111111111111'"
    payload_sql = payload.replace("'", "''")

    db = "uuid_payload_review"
    node_1.query(f"DROP DATABASE IF EXISTS {db}")
    node_1.query(f"CREATE DATABASE {db} ENGINE = Memory")
    try:
        node_1.query(
            f"CREATE TABLE {db}.t AS format('LineAsString', '{payload_sql}')"
        )
        assert node_1.query(f"SELECT line FROM {db}.t FORMAT TSVRaw").strip() == payload
    finally:
        node_1.query(f"DROP DATABASE {db}")

    node_1.query("DROP TABLE IF EXISTS uuid_payload_atomic")
    node_1.query(
        "CREATE TABLE uuid_payload_atomic AS format('LineAsString', "
        f"'{payload_sql}')"
    )
    try:
        rendered = node_1.query("SHOW CREATE TABLE uuid_payload_atomic FORMAT TSVRaw")
        assert node_1.query("SELECT line FROM uuid_payload_atomic FORMAT TSVRaw").strip() == payload
        node_1.query("DROP TABLE IF EXISTS uuid_payload_atomic_copy")
        node_1.query(rendered.replace("uuid_payload_atomic", "uuid_payload_atomic_copy"))
        assert node_1.query("SELECT line FROM uuid_payload_atomic_copy FORMAT TSVRaw").strip() == payload
    finally:
        node_1.query("DROP TABLE IF EXISTS uuid_payload_atomic_copy")
        node_1.query("DROP TABLE IF EXISTS uuid_payload_atomic")


def test_values_data_argument_is_not_rewritten(started_cluster):
    """
    `values` interprets its first argument as a schema only when it resolves as one. A row that
    merely looks like a column declaration with an unknown type must stay data, including when
    the UUID reset runs for a database without column UUID support or during rendering.
    """
    payload = "x UnknownType COLUMN_UUID '11111111-1111-4111-8111-111111111111'"
    payload_sql = payload.replace("'", "''")

    db = "uuid_values_payload_review"
    node_1.query(f"DROP DATABASE IF EXISTS {db}")
    node_1.query(f"CREATE DATABASE {db} ENGINE = Memory")
    try:
        node_1.query(
            f"CREATE TABLE {db}.t AS values('{payload_sql}', 'second')"
        )
        assert (
            node_1.query(
                f"SELECT count(), countIf(c1 = '{payload_sql}'), countIf(c1 = 'second') FROM {db}.t"
            ).strip()
            == "2\t1\t1"
        )
    finally:
        node_1.query(f"DROP DATABASE {db}")

    node_1.query("DROP TABLE IF EXISTS uuid_values_payload_atomic")
    node_1.query(
        "CREATE TABLE uuid_values_payload_atomic AS values("
        f"'{payload_sql}', 'second')"
    )
    try:
        rendered = node_1.query("SHOW CREATE TABLE uuid_values_payload_atomic FORMAT TSVRaw")
        assert (
            node_1.query(
                "SELECT count(), countIf(c1 = "
                f"'{payload_sql}'), countIf(c1 = 'second') FROM uuid_values_payload_atomic"
            ).strip()
            == "2\t1\t1"
        )
        node_1.query("DROP TABLE IF EXISTS uuid_values_payload_atomic_copy")
        node_1.query(rendered.replace("uuid_values_payload_atomic", "uuid_values_payload_atomic_copy"))
        assert (
            node_1.query(
                "SELECT count(), countIf(c1 = "
                f"'{payload_sql}'), countIf(c1 = 'second') FROM uuid_values_payload_atomic_copy"
            ).strip()
            == "2\t1\t1"
        )
    finally:
        node_1.query("DROP TABLE IF EXISTS uuid_values_payload_atomic_copy")
        node_1.query("DROP TABLE IF EXISTS uuid_values_payload_atomic")


def test_values_layout_is_independent_of_validation_settings(started_cluster):
    """
    `values` decides at creation whether its first argument is a schema or row data. Changing
    `allow_suspicious_low_cardinality_types` afterwards must not reclassify that stored argument
    during rendering or recreate different rows.
    """
    db = "uuid_values_layout_review"
    payload = "x LowCardinality(UInt8) COLUMN_UUID '11111111-1111-4111-8111-111111111111'"
    payload_sql = payload.replace("'", "''")
    node_1.query(f"DROP DATABASE IF EXISTS {db}")
    node_1.query(f"CREATE DATABASE {db} ENGINE = Atomic")
    try:
        node_1.query(
            f"CREATE TABLE {db}.t AS values('{payload_sql}', 'second')",
            settings={"allow_suspicious_low_cardinality_types": 0},
        )
        assert (
            node_1.query(
                f"SELECT count(), countIf(c1 = '{payload_sql}'), countIf(c1 = 'second') FROM {db}.t"
            ).strip()
            == "2\t1\t1"
        )

        node_1.query(f"DETACH TABLE {db}.t SYNC", settings={"allow_suspicious_low_cardinality_types": 1})
        node_1.query(f"ATTACH TABLE {db}.t", settings={"allow_suspicious_low_cardinality_types": 1})
        assert (
            node_1.query(
                f"SELECT count(), countIf(c1 = '{payload_sql}'), countIf(c1 = 'second') FROM {db}.t"
            ).strip()
            == "2\t1\t1"
        )

        rendered = node_1.query(
            f"SHOW CREATE TABLE {db}.t FORMAT TSVRaw",
            settings={"allow_suspicious_low_cardinality_types": 1},
        )
        assert "LowCardinality(UInt8) COLUMN_UUID" in rendered
        system_query = node_1.query(
            "SELECT create_table_query FROM system.tables "
            f"WHERE database = '{db}' AND name = 't' FORMAT TSVRaw",
            settings={"allow_suspicious_low_cardinality_types": 1},
        )
        assert "LowCardinality(UInt8) COLUMN_UUID" in system_query

        node_1.query(f"DROP TABLE IF EXISTS {db}.copy")
        node_1.query(
            rendered.replace(f"{db}.t", f"{db}.copy"),
            settings={"allow_suspicious_low_cardinality_types": 0},
        )
        assert (
            node_1.query(
                f"SELECT count(), countIf(c1 = '{payload_sql}'), countIf(c1 = 'second') FROM {db}.copy"
            ).strip()
            == "2\t1\t1"
        )

        node_1.query(
            f"CREATE TABLE {db}.schema AS values('{payload_sql}', '1')",
            settings={"allow_suspicious_low_cardinality_types": 1},
        )
        assert column_uuid(node_1, "schema", "x", database=db) == "11111111-1111-4111-8111-111111111111"
        rendered_schema = node_1.query(
            f"SHOW CREATE TABLE {db}.schema FORMAT TSVRaw",
            settings={"allow_suspicious_low_cardinality_types": 0},
        )
        assert "COLUMN_UUID" not in rendered_schema
        assert (
            node_1.query(
                "SELECT position(create_table_query, 'COLUMN_UUID') = 0 FROM system.tables "
                f"WHERE database = '{db}' AND name = 'schema'",
                settings={"allow_suspicious_low_cardinality_types": 0},
            ).strip()
            == "1"
        )
        node_1.query(f"DROP TABLE IF EXISTS {db}.schema_copy")
        node_1.query(
            rendered_schema.replace(f"{db}.schema", f"{db}.schema_copy"),
            settings={"allow_suspicious_low_cardinality_types": 1},
        )
        assert node_1.query(f"SELECT x FROM {db}.schema_copy").strip() == "1"
    finally:
        node_1.query(f"DROP DATABASE IF EXISTS {db}")


def test_values_stored_definition_classification_survives_reload(started_cluster):
    """
    The schema-versus-data interpretation of a stored `values` argument is persisted in the table
    definition: DETACH/ATTACH and server restart under another compatibility setting keep row data
    as data and schema arguments as schemas.
    """
    db = "uuid_values_reload_review"
    payload = "c1 String AUTO_INCREMENT COLUMN_UUID '11111111-1111-4111-8111-111111111111'"
    payload_sql = payload.replace("'", "''")
    schema_uuid = "22222222-2222-4222-8222-222222222222"

    node_1.query(f"DROP DATABASE IF EXISTS {db}")
    node_1.query(f"CREATE DATABASE {db} ENGINE = Atomic")
    try:
        node_1.query(
            f"CREATE TABLE {db}.t AS values('{payload_sql}', 'second')",
            settings={"compatibility_ignore_auto_increment_in_create_table": 0},
        )
        assert (
            node_1.query(
                f"SELECT count(), countIf(position(c1, 'COLUMN_UUID') > 0), "
                f"countIf(c1 = '{payload_sql}'), countIf(c1 = 'second') FROM {db}.t"
            ).strip()
            == "2\t1\t1\t1"
        )

        node_1.query(
            f"DETACH TABLE {db}.t SYNC",
            settings={"compatibility_ignore_auto_increment_in_create_table": 1},
        )
        node_1.query(
            f"ATTACH TABLE {db}.t",
            settings={"compatibility_ignore_auto_increment_in_create_table": 1},
        )
        assert (
            node_1.query(
                f"SELECT count(), countIf(position(c1, 'COLUMN_UUID') > 0), "
                f"countIf(c1 = '{payload_sql}'), countIf(c1 = 'second') FROM {db}.t"
            ).strip()
            == "2\t1\t1\t1"
        )

        node_1.query(
            f"CREATE TABLE {db}.schema AS values('x UInt8 AUTO_INCREMENT "
            f"COLUMN_UUID ''{schema_uuid}''', 1, 2)",
            settings={"compatibility_ignore_auto_increment_in_create_table": 1},
        )
        assert column_uuid(node_1, "schema", "x", database=db) == schema_uuid
        node_1.query(
            f"DETACH TABLE {db}.schema SYNC",
            settings={"compatibility_ignore_auto_increment_in_create_table": 0},
        )
        node_1.query(
            f"ATTACH TABLE {db}.schema",
            settings={"compatibility_ignore_auto_increment_in_create_table": 0},
        )
        assert node_1.query(f"SELECT groupArray(x) FROM {db}.schema").strip() == "[1,2]"
        assert column_uuid(node_1, "schema", "x", database=db) == schema_uuid

        node_1.restart_clickhouse()
        assert (
            node_1.query(
                f"SELECT count(), countIf(position(c1, 'COLUMN_UUID') > 0), "
                f"countIf(c1 = '{payload_sql}'), countIf(c1 = 'second') FROM {db}.t"
            ).strip()
            == "2\t1\t1\t1"
        )
        assert node_1.query(f"SELECT groupArray(x) FROM {db}.schema").strip() == "[1,2]"
        assert column_uuid(node_1, "schema", "x", database=db) == schema_uuid
    finally:
        node_1.query(f"DROP DATABASE IF EXISTS {db}")


def test_values_schema_with_converted_outer_type_renders_without_uuid(started_cluster):
    """
    The outer column declaration is authoritative for a table created `AS values(...)`. A schema
    argument whose source type differs from the converted outer type must still have its
    `COLUMN_UUID` clause removed from stored metadata, so rendered definitions recreate with UUIDs
    disabled without reclassifying row data.
    """
    config = "/etc/clickhouse-server/config.d/enable_uuids_for_columns_is_true.xml"
    db = "uuid_values_outer_type_review"
    node_1.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    node_1.query(f"CREATE DATABASE {db} ENGINE = Atomic")
    disabled = False
    try:
        node_1.query(
            f"CREATE TABLE {db}.t (x UInt64) AS values("
            "'x UInt8 COLUMN_UUID ''11111111-1111-4111-8111-111111111111''', 1)"
        )
        outer_uuid = column_uuid(node_1, "t", "x", database=db)
        assert outer_uuid != "00000000-0000-0000-0000-000000000000"
        assert node_1.query(f"SELECT toTypeName(x), x FROM {db}.t").strip() == "UInt64\t1"

        rendered = node_1.query(f"SHOW CREATE TABLE {db}.t FORMAT TSVRaw")
        assert "COLUMN_UUID" not in rendered
        assert (
            node_1.query(
                "SELECT position(create_table_query, 'COLUMN_UUID') = 0 FROM system.tables "
                f"WHERE database = '{db}' AND name = 't'"
            ).strip()
            == "1"
        )

        node_1.exec_in_container(["bash", "-c", f"sed -i 's|true|false|' {config}"])
        node_1.restart_clickhouse()
        disabled = True

        node_1.query(rendered.replace(f"{db}.t", f"{db}.copy"))
        assert (
            node_1.query(f"SELECT toTypeName(x), x FROM {db}.copy").strip()
            == "UInt64\t1"
        )
    finally:
        if disabled:
            node_1.exec_in_container(["bash", "-c", f"sed -i 's|false|true|' {config}"])
            node_1.restart_clickhouse()
            assert column_uuid(node_1, "t", "x", database=db) == outer_uuid
        node_1.query(f"DROP DATABASE IF EXISTS {db} SYNC")


def test_url_headers_without_structure_renders(started_cluster):
    """
    `headers(...)` in a `url` definition is an optional argument, not a structure; rendering the
    definition must not try to evaluate it as a column declaration list.
    """
    node_1.query("DROP TABLE IF EXISTS uuid_url_headers_render")
    node_1.query(
        "CREATE TABLE uuid_url_headers_render (x UInt8) "
        "AS url('http://127.0.0.1:1/file.csv', 'CSV', headers('X-Example' = 'example'))"
    )
    try:
        rendered = node_1.query("SHOW CREATE TABLE uuid_url_headers_render FORMAT TSVRaw")
        assert "headers" in rendered
        assert "COLUMN_UUID" not in rendered
        assert (
            node_1.query(
                "SELECT create_table_query NOT LIKE '%COLUMN_UUID%' FROM system.tables "
                "WHERE database = currentDatabase() AND table = 'uuid_url_headers_render'"
            ).strip()
            == "1"
        )
    finally:
        node_1.query("DROP TABLE IF EXISTS uuid_url_headers_render")


def test_object_storage_path_is_not_rewritten(started_cluster):
    """
    An Azure blob path can look like a column declaration list. Only the resolved structure
    argument may have its UUID clauses stripped; the path must keep its exact text.
    """
    payload_path = "x UInt8 COLUMN_UUID '11111111-1111-4111-8111-111111111111'"
    payload_sql = payload_path.replace("'", "''")
    db = "uuid_object_path_review"
    node_1.query(f"DROP DATABASE IF EXISTS {db}")
    node_1.query(f"CREATE DATABASE {db} ENGINE = Memory")
    try:
        node_1.query(
            f"CREATE TABLE {db}.t (x UInt8) AS azureBlobStorage("
            f"'http://127.0.0.1:1/account', 'container', '{payload_sql}', 'CSV', 'none', 'auto')"
        )
        rendered = node_1.query(f"SHOW CREATE TABLE {db}.t FORMAT TSVRaw")
        assert "x UInt8 COLUMN_UUID" in rendered
        assert (
            node_1.query(
                "SELECT position(create_table_query, 'x UInt8 COLUMN_UUID') > 0 FROM system.tables "
                f"WHERE database = '{db}' AND name = 't'"
            ).strip()
            == "1"
        )

        node_1.query(
            f"CREATE TABLE {db}.t_equal (x UInt16) AS azureBlobStorage("
            f"'http://127.0.0.1:1/account', 'container', '{payload_sql}', 'CSV', 'none', "
            f"if(1, '{payload_sql}', 'x UInt8'))"
        )
        rendered_equal = node_1.query(f"SHOW CREATE TABLE {db}.t_equal FORMAT TSVRaw")
        assert "if(" not in rendered_equal
        assert rendered_equal.index("x UInt8 COLUMN_UUID") < rendered_equal.index("CSV")
        assert (
            node_1.query(
                "SELECT position(create_table_query, 'x UInt8 COLUMN_UUID') < position(create_table_query, 'CSV') "
                "AND position(create_table_query, 'if(') = 0 FROM system.tables "
                f"WHERE database = '{db}' AND name = 't_equal'"
            ).strip()
            == "1"
        )
    finally:
        node_1.query(f"DROP DATABASE {db}")


def test_table_function_structure_column_uuid_disabled(started_cluster):
    """
    With the setting off, a fresh table-function structure string cannot introduce `COLUMN_UUID`
    identities; stored table-function tables from when it was on still load and keep them.
    """
    config = "/etc/clickhouse-server/config.d/enable_uuids_for_columns_is_true.xml"
    stored_uuid = "11111111-1111-4111-8111-111111111111"
    try:
        node_1.query("DROP TABLE IF EXISTS uuid_tf_structure_stored SYNC")
        node_1.query(
            "CREATE TABLE uuid_tf_structure_stored "
            f"AS generateRandom('x UInt8 COLUMN_UUID ''{stored_uuid}''')"
        )
        assert column_uuid(node_1, "uuid_tf_structure_stored", "x") == stored_uuid

        node_1.exec_in_container(
            ["bash", "-c", f"sed -i 's|true|false|' {config}"]
        )
        node_1.restart_clickhouse()

        assert (
            node_1.query(
                "SELECT count() FROM system.tables WHERE database = currentDatabase() "
                "AND name = 'uuid_tf_structure_stored'"
            ).strip()
            == "1"
        )

        # Schema inference from an existing source table is not a user-written `COLUMN_UUID` clause:
        # copying it while the feature is disabled succeeds and does not inherit source identities.
        node_1.query("DROP TABLE IF EXISTS uuid_tf_structure_remote_copy")
        node_1.query(
            "CREATE TABLE uuid_tf_structure_remote_copy "
            "AS remote('127.0.0.1', currentDatabase(), 'uuid_tf_structure_stored')"
        )
        assert (
            node_1.query(
                "SELECT create_table_query NOT LIKE '%COLUMN_UUID%' FROM system.tables "
                "WHERE database = currentDatabase() AND table = 'uuid_tf_structure_remote_copy'"
            ).strip()
            == "1"
        )

        node_1.query("DROP TABLE IF EXISTS uuid_tf_structure_disabled")
        with pytest.raises(QueryRuntimeException) as exc:
            node_1.query(
                "CREATE TABLE uuid_tf_structure_disabled "
                "AS generateRandom('x UInt8 COLUMN_UUID ''22222222-2222-4222-8222-222222222222''')"
            )
        assert "Column UUIDs are disabled" in str(exc.value)
        assert (
            node_1.query(
                "SELECT count() FROM system.tables WHERE database = currentDatabase() "
                "AND name = 'uuid_tf_structure_disabled'"
            ).strip()
            == "0"
        )

        node_1.query("DROP TABLE IF EXISTS uuid_tf_structure_disabled_file")
        with pytest.raises(QueryRuntimeException) as exc:
            node_1.query(
                "CREATE TABLE uuid_tf_structure_disabled_file "
                "AS file('uuid_tf_structure_disabled.csv', 'CSV', "
                "'x UInt8 COLUMN_UUID ''33333333-3333-4333-8333-333333333333''')"
            )
        assert "Column UUIDs are disabled" in str(exc.value)

        node_1.query("DROP DATABASE IF EXISTS uuid_tf_structure_disabled_memory")
        node_1.query("CREATE DATABASE uuid_tf_structure_disabled_memory ENGINE = Memory")
        try:
            with pytest.raises(QueryRuntimeException) as exc:
                node_1.query(
                    "CREATE TABLE uuid_tf_structure_disabled_memory.t "
                    "AS generateRandom('x UInt8 COLUMN_UUID ''44444444-4444-4444-8444-444444444444''')"
                )
            assert "Column UUIDs are disabled" in str(exc.value)
            assert (
                node_1.query(
                    "SELECT count() FROM system.tables "
                    "WHERE database = 'uuid_tf_structure_disabled_memory' AND name = 't'"
                ).strip()
                == "0"
            )
        finally:
            node_1.query("DROP DATABASE IF EXISTS uuid_tf_structure_disabled_memory")
    finally:
        node_1.exec_in_container(
            ["bash", "-c", f"sed -i 's|false|true|' {config}"]
        )
        node_1.restart_clickhouse()

    assert column_uuid(node_1, "uuid_tf_structure_stored", "x") == stored_uuid
    zero_uuids(node_1.query("SELECT uuid FROM system.columns WHERE table = 'uuid_tf_structure_remote_copy'"))
    node_1.query("DROP TABLE IF EXISTS uuid_tf_structure_remote_copy SYNC")
    node_1.query("DROP TABLE IF EXISTS uuid_tf_structure_stored SYNC")


def test_alter_duplicate_column_uuid_does_not_leak_database(started_cluster):
    """
    An unprivileged user must get the same access error for Atomic, Memory and absent databases,
    not a duplicate-UUID error that depends on the target database's UUID support.
    """
    user = "uuid_alter_unprivileged"
    explicit_uuid = "77777777-7777-4777-8777-777777777777"
    atomic_db = "uuid_alter_access_atomic"
    memory_db = "uuid_alter_access_memory"
    missing_db = "uuid_alter_access_missing"

    node_1.query(f"DROP USER IF EXISTS {user}")
    node_1.query(f"CREATE USER {user} IDENTIFIED WITH no_password")
    try:
        for db, engine in ((atomic_db, "Atomic"), (memory_db, "Memory")):
            node_1.query(f"DROP DATABASE IF EXISTS {db}")
            node_1.query(f"CREATE DATABASE {db} ENGINE = {engine}")
            node_1.query(f"CREATE TABLE {db}.t (x UInt8) ENGINE = Memory")

        for db in (atomic_db, memory_db, missing_db):
            query = (
                f"ALTER TABLE {db}.t "
                f"ADD COLUMN a UInt8 COLUMN_UUID '{explicit_uuid}', "
                f"ADD COLUMN b UInt8 COLUMN_UUID '{explicit_uuid}'"
            )
            error = node_1.query_and_get_error(query, user=user)
            assert "ACCESS_DENIED" in error, (db, error)
            assert "BAD_ARGUMENTS" not in error, (db, error)
    finally:
        node_1.query(f"DROP DATABASE IF EXISTS {atomic_db}")
        node_1.query(f"DROP DATABASE IF EXISTS {memory_db}")
        node_1.query(f"DROP USER IF EXISTS {user}")


def test_alter_through_alias_uses_target_database_uuid_support(started_cluster):
    """
    An Alias forwards ALTER commands without re-entering InterpreterAlterQuery, so column UUID
    generation/clearing must follow the final target database rather than the alias's database;
    the resolver follows legacy alias chains as well. Covers automatic UUID generation too.
    """
    atomic_db = "uuid_alias_target_atomic"
    memory_db = "uuid_alias_target_memory"
    explicit_atomic = "11111111-1111-4111-8111-111111111111"
    explicit_memory = "33333333-3333-4333-8333-333333333333"

    node_1.query(f"DROP DATABASE IF EXISTS {atomic_db} SYNC")
    node_1.query(f"DROP DATABASE IF EXISTS {memory_db}")
    try:
        node_1.query(f"CREATE DATABASE {atomic_db} ENGINE = Atomic")
        node_1.query(f"CREATE DATABASE {memory_db} ENGINE = Memory")
        node_1.query(f"CREATE TABLE {atomic_db}.t (x UInt8) ENGINE = Memory")
        node_1.query(
            f"CREATE TABLE {memory_db}.alias_to_atomic ENGINE = Alias('{atomic_db}', 't')"
        )
        node_1.query(f"CREATE TABLE {memory_db}.mem_target (x UInt8) ENGINE = Memory")
        node_1.query(
            f"CREATE TABLE {atomic_db}.alias_to_memory ENGINE = Alias('{memory_db}', 'mem_target')"
        )

        node_1.query(
            f"ALTER TABLE {memory_db}.alias_to_atomic "
            f"ADD COLUMN y UInt8 COLUMN_UUID '{explicit_atomic}'"
        )
        assert column_uuid(node_1, "t", "y", database=atomic_db) == explicit_atomic

        node_1.query(
            f"ALTER TABLE {atomic_db}.alias_to_memory "
            f"ADD COLUMN y UInt8 COLUMN_UUID '{explicit_memory}'"
        )
        zero_uuids(
            node_1.query(
                "SELECT uuid FROM system.columns "
                f"WHERE database = '{memory_db}' AND table = 'mem_target' AND name = 'y'"
            )
        )

        node_1.query(f"ALTER TABLE {memory_db}.alias_to_atomic ADD COLUMN generated_atomic UInt8")
        assert (
            column_uuid(node_1, "t", "generated_atomic", database=atomic_db)
            != "00000000-0000-0000-0000-000000000000"
        )
        node_1.query(f"ALTER TABLE {atomic_db}.alias_to_memory ADD COLUMN generated_memory UInt8")
        zero_uuids(
            node_1.query(
                "SELECT uuid FROM system.columns "
                f"WHERE database = '{memory_db}' AND table = 'mem_target' AND name = 'generated_memory'"
            )
        )
    finally:
        node_1.query(f"DROP DATABASE IF EXISTS {atomic_db} SYNC")
        node_1.query(f"DROP DATABASE IF EXISTS {memory_db}")


def test_on_cluster_alter_through_alias_uses_target_database_uuid_support(started_cluster):
    """
    A worker replaying `ALTER ... ON CLUSTER` through an Alias must clear or preserve the
    initiator's chosen column UUID according to the final target database, not the alias database.
    """
    atomic_db = "uuid_alias_cluster_atomic"
    memory_db = "uuid_alias_cluster_memory"
    explicit_atomic = "55555555-5555-4555-8555-555555555555"
    explicit_memory = "66666666-6666-4666-8666-666666666666"

    node_1.query(f"DROP DATABASE IF EXISTS {atomic_db} ON CLUSTER 'cluster'")
    node_1.query(f"DROP DATABASE IF EXISTS {memory_db} ON CLUSTER 'cluster'")
    try:
        node_1.query(f"CREATE DATABASE {atomic_db} ON CLUSTER 'cluster' ENGINE = Atomic")
        node_1.query(f"CREATE DATABASE {memory_db} ON CLUSTER 'cluster' ENGINE = Memory")
        node_1.query(
            f"CREATE TABLE {atomic_db}.t ON CLUSTER 'cluster' "
            "(x UInt8) ENGINE = MergeTree ORDER BY tuple()"
        )
        node_1.query(
            f"CREATE TABLE {memory_db}.alias_to_atomic ON CLUSTER 'cluster' "
            f"ENGINE = Alias('{atomic_db}', 't')"
        )
        node_1.query(
            f"CREATE TABLE {memory_db}.mem_target ON CLUSTER 'cluster' "
            "(x UInt8) ENGINE = MergeTree ORDER BY tuple()"
        )
        node_1.query(
            f"CREATE TABLE {atomic_db}.alias_to_memory ON CLUSTER 'cluster' "
            f"ENGINE = Alias('{memory_db}', 'mem_target')"
        )

        node_1.query(
            f"ALTER TABLE {memory_db}.alias_to_atomic ON CLUSTER 'cluster' "
            f"ADD COLUMN y UInt8 COLUMN_UUID '{explicit_atomic}'"
        )
        assert column_uuid(node_1, "t", "y", database=atomic_db) == explicit_atomic
        assert column_uuid(node_2, "t", "y", database=atomic_db) == explicit_atomic

        node_1.query(
            f"ALTER TABLE {atomic_db}.alias_to_memory ON CLUSTER 'cluster' "
            f"ADD COLUMN y UInt8 COLUMN_UUID '{explicit_memory}'"
        )
        zero_uuids(
            node_1.query(
                "SELECT uuid FROM system.columns "
                f"WHERE database = '{memory_db}' AND table = 'mem_target' AND name = 'y'"
            )
        )
        zero_uuids(
            node_2.query(
                "SELECT uuid FROM system.columns "
                f"WHERE database = '{memory_db}' AND table = 'mem_target' AND name = 'y'"
            )
        )
    finally:
        node_1.query(f"DROP DATABASE IF EXISTS {atomic_db} ON CLUSTER 'cluster'")
        node_1.query(f"DROP DATABASE IF EXISTS {memory_db} ON CLUSTER 'cluster'")


def test_iceberg_refresh_preserves_column_uuid(started_cluster):
    """
    An ordinary INSERT refreshes the data-lake schema metadata. The explicit identity of a
    surviving column must remain unchanged after that refresh and after a later read.
    """
    explicit_uuid = "88888888-8888-4888-8888-888888888888"
    table = f"uuid_iceberg_refresh_{uuid.uuid4().hex[:8]}"
    path = f"/var/lib/clickhouse/user_files/{table}/"

    node_1.query(f"DROP TABLE IF EXISTS {table} SYNC")
    try:
        node_1.query(
            f"CREATE TABLE {table} (x Int32 COLUMN_UUID '{explicit_uuid}') "
            f"ENGINE = IcebergLocal('{path}')"
        )
        assert column_uuid(node_1, table, "x") == explicit_uuid

        node_1.query(
            f"INSERT INTO {table} VALUES (1)",
            settings={"allow_insert_into_iceberg": 1},
        )
        assert column_uuid(node_1, table, "x") == explicit_uuid

        assert node_1.query(f"SELECT x FROM {table}").strip() == "1"
        assert column_uuid(node_1, table, "x") == explicit_uuid
    finally:
        node_1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        node_1.exec_in_container(["bash", "-c", f"rm -rf '{path}'"])
