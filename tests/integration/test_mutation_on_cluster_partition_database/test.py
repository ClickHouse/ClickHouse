import pytest

from helpers.cluster import ClickHouseCluster

# `currentDatabase()` in a table function of a partition value of `DELETE` or `UPDATE ... ON CLUSTER` must be
# substituted with the database of the mutated table, not with the database of the session, for both a single
# partition and a list of partitions. A partition value that is not a literal needs
# `distributed_ddl_use_initial_user_and_roles`, which a stateless test cannot enable, hence this test.
SETTINGS = {
    "distributed_ddl_entry_format_version": 8,
    "lightweight_deletes_sync": 2,
    "allow_nondeterministic_mutations": 1,
}
PARTITION = "tuple((SELECT p FROM merge(currentDatabase(), '^src$') LIMIT 1))"
cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/config.xml"],
    with_zookeeper=True,
)


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        node.query("CREATE DATABASE target")
        node.query("CREATE TABLE target.src (p UInt64) ENGINE = Memory")
        node.query("INSERT INTO target.src VALUES (1)")
        node.query("CREATE TABLE default.src (p UInt64) ENGINE = Memory")
        node.query("INSERT INTO default.src VALUES (2)")
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def cleanup():
    yield
    node.query("DROP TABLE IF EXISTS target.t SYNC")


@pytest.mark.parametrize("partitions", [PARTITION, f"{PARTITION}, tuple(999)"])
def test_delete(partitions):
    node.query(
        "CREATE TABLE target.t (p UInt64, id UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY id"
    )
    node.query("INSERT INTO target.t VALUES (1, 1), (2, 2), (3, 3)")
    node.query(
        f"DELETE FROM target.t ON CLUSTER cluster IN PARTITION {partitions} WHERE 1",
        settings=SETTINGS,
    )
    assert node.query("SELECT p FROM target.t ORDER BY p") == "2\n3\n"


@pytest.mark.parametrize("partitions", [PARTITION, f"{PARTITION}, tuple(999)"])
def test_update(partitions):
    node.query(
        "CREATE TABLE target.t (p UInt64, id UInt64, v UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY id "
        "SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1"
    )
    node.query("INSERT INTO target.t VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0)")
    node.query(
        f"UPDATE target.t ON CLUSTER cluster SET v = 1 IN PARTITION {partitions} WHERE 1",
        settings=SETTINGS,
    )
    assert node.query("SELECT p, v FROM target.t ORDER BY p") == "1\t1\n2\t0\n3\t0\n"
