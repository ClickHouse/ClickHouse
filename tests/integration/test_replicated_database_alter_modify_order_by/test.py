import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)

shard1_node = cluster.add_instance(
    "shard1_node",
    main_configs=["configs/config.xml"],
    user_configs=["configs/settings.xml"],
    with_zookeeper=True,
    stay_alive=True,
    macros={"shard": 1, "replica": 1},
)

shard2_node = cluster.add_instance(
    "shard2_node",
    main_configs=["configs/config.xml"],
    user_configs=["configs/settings.xml"],
    with_zookeeper=True,
    stay_alive=True,
    macros={"shard": 2, "replica": 1},
)


all_nodes = [
    shard1_node,
    shard2_node,
]


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def test_alter_modify_order_by(started_cluster):
    shard1_node.query("DROP DATABASE IF EXISTS alter_modify_order_by SYNC;")
    shard2_node.query("DROP DATABASE IF EXISTS alter_modify_order_by SYNC;")

    shard1_node.query(
        "CREATE DATABASE alter_modify_order_by ENGINE = Replicated('/test/database/alter_modify_order_by', '{shard}', '{replica}');"
    )
    shard1_node.query(
        "CREATE TABLE alter_modify_order_by.t1 (id Int64, score Int64) ENGINE = ReplicatedMergeTree('/test/tables/{uuid}/{shard}', '{replica}') ORDER BY (id);"
    )
    shard1_node.query("ALTER TABLE alter_modify_order_by.t1 modify order by (id);")
    shard2_node.query(
        "CREATE DATABASE alter_modify_order_by ENGINE = Replicated('/test/database/alter_modify_order_by', '{shard}', '{replica}');"
    )

    query = (
        "select count() from system.tables where database = 'alter_modify_order_by';"
    )
    expected = shard1_node.query(query)
    assert_eq_with_retry(shard2_node, query, expected)

    query = "show create table alter_modify_order_by.t1;"
    assert shard1_node.query(query) == shard2_node.query(query)

    shard1_node.query("DROP DATABASE IF EXISTS alter_modify_order_by SYNC;")
    shard2_node.query("DROP DATABASE IF EXISTS alter_modify_order_by SYNC;")


@pytest.mark.parametrize(
    "member_type, values, cleared, error_name",
    [
        pytest.param("UInt8", "2, 3", "0\t0", "NOT_FOUND_COLUMN_IN_BLOCK", id="scalars"),
        pytest.param("Array(UInt8)", "[2], [3]", "[]\t[]", "NOT_IMPLEMENTED", id="nested"),
    ],
)
def test_committed_alter_is_replayed_on_other_shards(
    started_cluster, member_type, values, cleared, error_name
):
    # A server without the CLEAR/RENAME check of a column group could commit this entry, so each shard must
    # apply it. One binary cannot commit it, so the entry is written to Keeper the way an initiator commits it.
    db = "replay_clear_rename"
    zk_path = f"/test/database/{db}"
    for node in all_nodes:
        node.query(f"DROP DATABASE IF EXISTS {db} SYNC")
        node.query(
            f"CREATE DATABASE {db} ENGINE = Replicated('{zk_path}', '{{shard}}', '{{replica}}')"
        )
    shard1_node.query(
        f"CREATE TABLE {db}.t (k UInt8, `s.x` {member_type}, `s.y` {member_type}) ENGINE = ReplicatedMergeTree ORDER BY k"
    )
    shard2_node.query(f"SYSTEM SYNC DATABASE REPLICA {db}")
    for node in all_nodes:
        node.query(f"INSERT INTO {db}.t VALUES (1, {values})")

    error = shard1_node.query_and_get_error(
        f"ALTER TABLE {db}.t CLEAR COLUMN s, RENAME COLUMN s.x TO s.z"
    )
    assert error_name in error

    zk = started_cluster.get_kazoo_client("zoo1")
    initiator = b"3|1"
    transaction = zk.transaction()
    transaction.create(f"{zk_path}/counter_lock", initiator, ephemeral=True)
    transaction.create(f"{zk_path}/counter/cnt-", b"", ephemeral=True, sequence=True)
    counter_path = transaction.commit()[1]
    number = counter_path.rsplit("-", 1)[1]
    entry = f"{zk_path}/log/query-{number}"
    transaction = zk.transaction()
    transaction.create(
        entry,
        b"version: 3\nquery: ALTER TABLE t (CLEAR COLUMN s), (RENAME COLUMN s.x TO s.z)\n",
    )
    for child in ("active", "finished", "synced"):
        transaction.create(f"{entry}/{child}", b"")
    transaction.create(f"{entry}/committed", initiator)
    transaction.delete(counter_path)
    transaction.delete(f"{zk_path}/counter_lock")
    transaction.set_data(f"{zk_path}/max_log_ptr", str(int(number)).encode())
    results = transaction.commit()
    assert not any(isinstance(result, Exception) for result in results), results

    shard1_node.query(f"ALTER TABLE {db}.t ADD COLUMN next UInt8")
    shard2_node.query(f"SYSTEM SYNC DATABASE REPLICA {db}")
    for node in all_nodes:
        assert (
            node.query(
                f"SELECT groupArray(name) FROM system.columns WHERE database = '{db}' AND table = 't'"
            )
            == "['k','s.z','s.y','next']\n"
        )
        assert_eq_with_retry(node, f"SELECT * FROM {db}.t", f"1\t{cleared}\t0")

    for node in all_nodes:
        node.query(f"DROP DATABASE {db} SYNC")
