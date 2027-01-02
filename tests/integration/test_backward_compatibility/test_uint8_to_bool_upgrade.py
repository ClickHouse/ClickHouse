import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)

# In 26.10 `ALTER` from `UInt8` to `Bool` changes only the metadata, also for key columns, version columns and columns of projections.
old_node, node = [
    cluster.add_instance(
        name,
        image="clickhouse/clickhouse-server",
        tag="26.10",
        with_installed_binary=True,
        stay_alive=True,
        with_zookeeper=True,
        macros={"replica": name},
    )
    for name in ("old_node", "node")
]

SETTINGS = "SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def check_both_ways(query, expected):
    for use_projections in (0, 1):
        settings = {
            "optimize_use_projections": use_projections,
            "force_optimize_projection": use_projections,
        }
        assert node.query(query, settings=settings) == expected


def test_parts_with_uint8_after_upgrade(started_cluster):
    for n in (old_node, node):
        n.query("CREATE DATABASE repl ENGINE = Replicated('/clickhouse/repl', 's', '{replica}')")
    node.query(
        f"CREATE TABLE repl.key (id UInt32, b UInt8, c UInt8) ENGINE = ReplacingMergeTree(c) ORDER BY b {SETTINGS}"
    )
    node.query("INSERT INTO repl.key VALUES (1, 1, 1), (2, 2, 2), (3, 255, 2)")

    node.query(
        f"""
        CREATE TABLE ver (k UInt32, b UInt8, p String) ENGINE = ReplacingMergeTree(b) ORDER BY k {SETTINGS};
        CREATE TABLE key (id UInt32, b UInt8) ENGINE = MergeTree ORDER BY (b, id) {SETTINGS};
        CREATE TABLE proj (id UInt32, b UInt8, PROJECTION s (SELECT sum(b)), PROJECTION o (SELECT id, b ORDER BY b, id))
            ENGINE = MergeTree ORDER BY id {SETTINGS};
        CREATE TABLE plain (id UInt32, b UInt8, c UInt8) ENGINE = MergeTree ORDER BY id {SETTINGS};
        """
    )
    for table in ("ver", "key", "proj", "plain"):
        node.query(f"SYSTEM STOP MERGES {table}")
    node.query("INSERT INTO ver VALUES (1, 2, 'new')")
    node.query("INSERT INTO ver VALUES (1, 1, 'old')")
    for table in ("key", "proj"):
        node.query(f"INSERT INTO {table} VALUES (100, 1), (1, 2), (2, 255)")
    node.query("INSERT INTO plain VALUES (100, 1, 2), (1, 2, 2), (2, 255, 2)")
    for table in ("ver", "key", "proj", "plain"):
        node.query(f"ALTER TABLE {table} MODIFY COLUMN b Bool")
    assert node.query("SELECT count() FROM system.mutations") == "0\n"

    # The new version replays an `ALTER` that the old one accepted and that it would refuse itself.
    def alter_on_old_node(_):
        for column in ("b", "c"):
            old_node.query(
                f"ALTER TABLE repl.key MODIFY COLUMN {column} Bool",
                settings={"distributed_ddl_task_timeout": 0},
            )

    node.restart_with_latest_version(callback_onstop=alter_on_old_node)

    # The stored values are kept, so no result depends on a merge, on the projections or on the table that has the part.
    def check():
        assert node.query("SELECT p FROM ver FINAL") == "new\n"
        for in_order in (0, 1):
            query = f"SELECT id FROM key ORDER BY b, id LIMIT 1 SETTINGS optimize_read_in_order = {in_order}"
            assert node.query(query) == "100\n"
        check_both_ways("SELECT sum(b) FROM proj", "258\n")
        check_both_ways("SELECT id FROM proj ORDER BY b, id LIMIT 1", "100\n")

    check()

    assert_eq_with_retry(
        node,
        "SELECT name, type FROM system.columns WHERE database = 'repl' ORDER BY position",
        "id\tUInt32\nb\tBool\nc\tBool\n",
    )
    assert_eq_with_retry(node, "SELECT count() FROM system.mutations WHERE NOT is_done", "0\n")
    assert node.query("SELECT id, toUInt8(b), toUInt8(c) FROM repl.key ORDER BY id") == "1\t1\t1\n2\t2\t2\n3\t255\t2\n"

    node.query("ALTER TABLE plain ADD PROJECTION s (SELECT sum(b))")
    node.query("ALTER TABLE plain MATERIALIZE PROJECTION s SETTINGS mutations_sync = 2")
    check_both_ways("SELECT sum(b) FROM plain", "258\n")

    for table in ("ver", "key", "proj", "plain"):
        node.query(f"OPTIMIZE TABLE {table} FINAL")
    assert node.query("SELECT p FROM ver") == "new\n"
    check()
    check_both_ways("SELECT sum(b) FROM plain", "258\n")

    node.query("ALTER TABLE proj CLEAR PROJECTION s SETTINGS mutations_sync = 2")
    assert node.query("SELECT sum(b) FROM proj") == "258\n"
    node.query("ALTER TABLE proj DROP PROJECTION s, DROP PROJECTION o SETTINGS mutations_sync = 2")
    assert node.query("SELECT sum(b) FROM proj") == "258\n"

    node.query(f"CREATE TABLE moved (id UInt32, b Bool) ENGINE = ReplacingMergeTree(b) ORDER BY id {SETTINGS}")
    node.query("ALTER TABLE proj MOVE PARTITION tuple() TO TABLE moved")
    assert node.query("SELECT sum(b) FROM moved") == "258\n"

    # The mutation of another column leaves an old `Bool` as it is, and an `UPDATE` converts it.
    node.query("ALTER TABLE plain MODIFY COLUMN c Bool SETTINGS mutations_sync = 2")
    assert node.query("SELECT sum(b), sum(c) FROM plain SETTINGS optimize_use_projections = 0") == "258\t3\n"
    node.query("ALTER TABLE plain UPDATE b = toUInt8(b) WHERE 1 SETTINGS mutations_sync = 2")
    check_both_ways("SELECT sum(b) FROM plain", "3\n")
