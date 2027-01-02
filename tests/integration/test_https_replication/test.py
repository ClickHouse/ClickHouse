import random
import time
from multiprocessing.dummy import Pool

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager
from helpers.test_tools import assert_eq_with_retry

"""
Both ssl_conf.xml and no_ssl_conf.xml have the same port
"""


def _fill_nodes(nodes, shard):
    for node in nodes:
        node.query(
            """
                CREATE DATABASE test;

                CREATE TABLE test_table(date Date, id UInt32, dummy UInt32)
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/test{shard}/replicated', '{replica}') PARTITION BY toYYYYMM(date) ORDER BY id;
            """.format(
                shard=shard, replica=node.name
            )
        )


cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1",
    main_configs=[
        "configs/remote_servers.xml",
        "configs/ssl_conf.xml",
        "configs/server.crt",
        "configs/server.key",
        "configs/dhparam.pem",
    ],
    with_zookeeper=True,
)
node2 = cluster.add_instance(
    "node2",
    main_configs=[
        "configs/remote_servers.xml",
        "configs/ssl_conf.xml",
        "configs/server.crt",
        "configs/server.key",
        "configs/dhparam.pem",
    ],
    with_zookeeper=True,
)


@pytest.fixture(scope="module")
def both_https_cluster():
    try:
        cluster.start()

        _fill_nodes([node1, node2], 1)

        yield cluster

    finally:
        cluster.shutdown()


def test_both_https(both_https_cluster):
    node1.query("insert into test_table values ('2017-06-16', 111, 0)")

    assert_eq_with_retry(node1, "SELECT id FROM test_table order by id", "111")
    assert_eq_with_retry(node2, "SELECT id FROM test_table order by id", "111")

    node2.query("insert into test_table values ('2017-06-17', 222, 1)")

    assert_eq_with_retry(node1, "SELECT id FROM test_table order by id", "111\n222")
    assert_eq_with_retry(node2, "SELECT id FROM test_table order by id", "111\n222")


def test_replication_after_partition(both_https_cluster):
    node1.query("truncate table test_table")
    node2.query("truncate table test_table")

    manager = PartitionManager()

    def close(num):
        manager.partition_instances(node1, node2, port=9010)
        time.sleep(1)
        manager.heal_all()

    def insert_data_and_check(num):
        node1.query("insert into test_table values('2019-10-15', {}, 888)".format(num))
        time.sleep(0.5)

    closing_pool = Pool(1)
    inserting_pool = Pool(5)
    cres = closing_pool.map_async(close, [random.randint(1, 3) for _ in range(10)])
    ires = inserting_pool.map_async(insert_data_and_check, list(range(100)))

    cres.wait()
    ires.wait()

    assert_eq_with_retry(node1, "SELECT count() FROM test_table", "100")
    node2.query("SYSTEM SYNC REPLICA test_table", timeout=120)
    assert node2.query("SELECT count() FROM test_table") == "100\n"


node3 = cluster.add_instance(
    "node3",
    main_configs=["configs/remote_servers.xml", "configs/no_ssl_conf.xml"],
    with_zookeeper=True,
)
node4 = cluster.add_instance(
    "node4",
    main_configs=["configs/remote_servers.xml", "configs/no_ssl_conf.xml"],
    with_zookeeper=True,
)


@pytest.fixture(scope="module")
def both_http_cluster():
    try:
        cluster.start()

        _fill_nodes([node3, node4], 2)

        yield cluster

    finally:
        cluster.shutdown()


def test_both_http(both_http_cluster):
    node3.query("insert into test_table values ('2017-06-16', 111, 0)")

    assert_eq_with_retry(node3, "SELECT id FROM test_table order by id", "111")
    assert_eq_with_retry(node4, "SELECT id FROM test_table order by id", "111")

    node4.query("insert into test_table values ('2017-06-17', 222, 1)")

    assert_eq_with_retry(node3, "SELECT id FROM test_table order by id", "111\n222")
    assert_eq_with_retry(node4, "SELECT id FROM test_table order by id", "111\n222")


node5 = cluster.add_instance(
    "node5",
    main_configs=[
        "configs/remote_servers.xml",
        "configs/ssl_conf.xml",
        "configs/server.crt",
        "configs/server.key",
        "configs/dhparam.pem",
    ],
    with_zookeeper=True,
)
node6 = cluster.add_instance(
    "node6",
    main_configs=["configs/remote_servers.xml", "configs/ssl_client_conf.xml"],
    with_zookeeper=True,
)


@pytest.fixture(scope="module")
def mixed_protocol_cluster():
    try:
        cluster.start()

        _fill_nodes([node5, node6], 3)

        yield cluster

    finally:
        cluster.shutdown()


def test_mixed_protocol(mixed_protocol_cluster):
    node5.query("insert into test_table values ('2017-06-16', 111, 0)")

    assert_eq_with_retry(node5, "SELECT id FROM test_table order by id", "111")
    assert_eq_with_retry(node6, "SELECT id FROM test_table order by id", "111")

    node6.query("insert into test_table values ('2017-06-17', 222, 1)")

    assert_eq_with_retry(node5, "SELECT id FROM test_table order by id", "111\n222")
    assert_eq_with_retry(node6, "SELECT id FROM test_table order by id", "111\n222")


def test_mixed_protocol_replace_partition(mixed_protocol_cluster):
    for node in [node5, node6]:
        node.query("""
            CREATE DATABASE test_replace;

            CREATE TABLE test_replace.test_table (id UInt32)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/test_replace/{shard}/replicated', '{replica}')
            ORDER BY id;
            """.format(shard=1, replica=node.name)
        )

    node5.query("""
        CREATE TABLE test_replace.src_node5 (id UInt32)
        ENGINE = MergeTree ORDER BY id
        AS SELECT number FROM numbers(3)
    """)
    node6.query("""
        CREATE TABLE test_replace.src_node6 (id UInt32)
        ENGINE = MergeTree ORDER BY id
        AS SELECT number+10 FROM numbers(3)
    """)

    node5.query("ALTER TABLE test_replace.test_table REPLACE PARTITION tuple() FROM test_replace.src_node5")
    assert_eq_with_retry(node5, "SELECT id FROM test_replace.test_table order by id", "0\n1\n2")
    assert_eq_with_retry(node6, "SELECT id FROM test_replace.test_table order by id", "0\n1\n2")

    node6.query("ALTER TABLE test_replace.test_table REPLACE PARTITION tuple() FROM test_replace.src_node6")
    assert_eq_with_retry(node5, "SELECT id FROM test_replace.test_table order by id", "10\n11\n12")
    assert_eq_with_retry(node6, "SELECT id FROM test_replace.test_table order by id", "10\n11\n12")


def test_mixed_protocol_move_to_shard(mixed_protocol_cluster):
    for node in [node5, node6]:
        node.query("""
            CREATE DATABASE test_move;

            CREATE TABLE test_move.test_table(id UInt32)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/test_replace/{shard}/replicated', '{replica}')
            ORDER BY id
            SETTINGS assign_part_uuids = 1,
                     part_moves_between_shards_enable = 1,
                     part_moves_between_shards_delay_seconds = 0;
        """.format(shard=node.name, replica=node.name))

    node5.query("INSERT INTO test_move.test_table SELECT number FROM numbers(3)")

    for src, dst in [(node5, node6), (node6, node5)]:
        part = src.query("""
            SELECT name FROM system.parts WHERE active AND database = 'test_move' AND table = 'test_table'
        """).strip()

        dst_path = f"/clickhouse/tables/test_replace/{dst.name}/replicated"
        src.query(f"ALTER TABLE test_move.test_table MOVE PART '{part}' TO SHARD '{dst_path}'")

        assert_eq_with_retry(
            src,
            f"""
                SELECT state FROM system.part_moves_between_shards
                WHERE database = 'test_move'
                  AND table = 'test_table'
                  AND part_name = '{part}'
                  AND to_shard = '{dst_path}'
            """,
            "DONE",
        )

        assert_eq_with_retry(src, "SELECT id FROM test_move.test_table order by id", "")
        assert_eq_with_retry(dst, "SELECT id FROM test_move.test_table order by id", "0\n1\n2")
