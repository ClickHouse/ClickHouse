import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

# 26.3 stores the array sizes of both keys of the projection in one file.
node = cluster.add_instance(
    "node",
    image="clickhouse/clickhouse-server",
    tag="26.3",
    with_installed_binary=True,
    stay_alive=True,
)

QUERY = (
    "SELECT splitByChar('.', host) AS h, splitByChar('.', ver) AS v, count() "
    "FROM {} GROUP BY h, v ORDER BY h, v"
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def restore_node(started_cluster):
    yield
    node.restart_with_original_version(clear_data_dir=True)


def create_table(table):
    node.query(
        f"CREATE TABLE {table} (host String, ver String, PROJECTION p "
        "(SELECT splitByChar('.', host) AS h, splitByChar('.', ver) AS v, count() GROUP BY h, v)) "
        "ENGINE = MergeTree ORDER BY host "
        "SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"
    )


def read_projection(table):
    result, error = node.query_and_get_answer_with_error(
        QUERY.format(table), settings={"force_optimize_projection": 1}
    )
    return error or result


def check_table(table):
    return node.query(f"CHECK TABLE {table} SETTINGS check_query_single_value_result = 1")


def test_projection_array_sizes_upgrade(started_cluster):
    create_table("equal_sizes")
    node.query("INSERT INTO equal_sizes VALUES ('a.b', '1.2'), ('c', '3')")
    equal_sizes = "['a','b']\t['1','2']\t1\n['c']\t['3']\t1\n"
    assert read_projection("equal_sizes") == equal_sizes

    create_table("different_sizes")
    node.query("INSERT INTO different_sizes VALUES ('a.b.c', '1.2'), ('d', '3.4.5')")
    different_sizes = "['a','b','c']\t['1','2']\t1\n['d']\t['3','4','5']\t1\n"
    assert read_projection("different_sizes") != different_sizes

    node.restart_with_latest_version()

    assert read_projection("equal_sizes") == equal_sizes

    # A merge of a projection part with the shared file and one with a file per column.
    node.query("INSERT INTO equal_sizes VALUES ('d.e.f', '4')")
    equal_sizes += "['d','e','f']\t['4']\t1\n"
    assert read_projection("equal_sizes") == equal_sizes
    node.query("OPTIMIZE TABLE equal_sizes FINAL SETTINGS optimize_throw_if_noop = 1")
    assert read_projection("equal_sizes") == equal_sizes
    assert check_table("equal_sizes") == "1\n"

    for action in ("CLEAR", "MATERIALIZE"):
        node.query(
            f"ALTER TABLE different_sizes {action} PROJECTION p SETTINGS mutations_sync = 2"
        )
    assert read_projection("different_sizes") == different_sizes
    assert check_table("different_sizes") == "1\n"
