import logging
import os
import tempfile
import uuid
import zipfile

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV

logging.getLogger().setLevel(logging.INFO)
logging.getLogger().addHandler(logging.StreamHandler())


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "s0_0_0",
            main_configs=["configs/cluster.xml"],
            user_configs=["configs/users.xml"],
            macros={"replica": "node1", "shard": "shard1"},
            with_zookeeper=True,
        )
        cluster.add_instance(
            "s0_0_1",
            main_configs=["configs/cluster.xml"],
            user_configs=["configs/users.xml"],
            macros={"replica": "replica2", "shard": "shard1"},
            with_zookeeper=True,
        )
        cluster.add_instance(
            "s0_1_0",
            main_configs=["configs/cluster.xml"],
            user_configs=["configs/users.xml"],
            macros={"replica": "replica1", "shard": "shard2"},
            with_zookeeper=True,
        )

        logging.info("Starting cluster...")
        cluster.start()
        logging.info("Cluster started")

        for node_name in ("s0_0_0", "s0_0_1", "s0_1_0"):
            for i in range(1, 3):
                cluster.instances[node_name].query(
                    f"""
                INSERT INTO TABLE FUNCTION file(
                    'file{i}.csv', 'CSV', 's String, i UInt32') VALUES ('file{i}',{i})
                    """
                )

        yield cluster
    finally:
        cluster.shutdown()


def get_query(select: str, cluster: bool, files_nums: str, order_by="ORDER BY (i, s)"):
    if cluster:
        return f"SELECT {select} from fileCluster('my_cluster', 'file{{{files_nums}}}.csv', 'CSV', 's String, i UInt32') {order_by}"
    else:
        return f"SELECT {select} from file('file{{{files_nums}}}.csv', 'CSV', 's String, i UInt32') {order_by}"


def test_select_all(started_cluster):
    node = started_cluster.instances["s0_0_0"]

    local = node.query(get_query("*", False, "1,2"))
    distributed = node.query(get_query("*", True, "1,2"))

    assert TSV(local) == TSV(distributed)


def test_count(started_cluster):
    node = started_cluster.instances["s0_0_0"]

    local = node.query(get_query("count(*)", False, "1,2", ""))
    distributed = node.query(get_query("count(*)", True, "1,2", ""))

    assert TSV(local) == TSV(distributed)


def test_non_existent_cluster(started_cluster):
    node = started_cluster.instances["s0_0_0"]
    error = node.query_and_get_error(
        """
    SELECT count(*) from fileCluster(
        'non_existent_cluster', 'file{1,2}.csv', 'CSV', 's String, i UInt32')
    UNION ALL
    SELECT count(*) from fileCluster(
        'non_existent_cluster', 'file{1,2}.csv', 'CSV', 's String, i UInt32')
    """
    )

    assert "not found" in error


def test_missing_file(started_cluster):
    """
    Select from a list of files, _some_ of them don't exist
    """
    node = started_cluster.instances["s0_0_0"]

    local_with_missing_file = node.query(get_query("*", False, "1,2,3"))
    local_wo_missing_file = node.query(get_query("*", False, "1,2"))

    distributed_with_missing_file = node.query(get_query("*", True, "1,2,3"))
    distributed_wo_missing_file = node.query(get_query("*", True, "1,2"))

    assert TSV(local_with_missing_file) == TSV(distributed_with_missing_file)
    assert TSV(local_wo_missing_file) == TSV(distributed_wo_missing_file)
    assert TSV(local_with_missing_file) == TSV(distributed_wo_missing_file)
    assert TSV(local_wo_missing_file) == TSV(distributed_with_missing_file)


def test_no_such_files(started_cluster):
    """
    Select from a list of files, _none_ of them don't exist
    """
    node = started_cluster.instances["s0_0_0"]

    local = node.query(get_query("*", False, "3,4"))
    distributed = node.query(get_query("*", True, "3,4"))

    assert TSV(local) == TSV(distributed)


def test_schema_inference(started_cluster):
    node = started_cluster.instances["s0_0_0"]

    expected_result = node.query(
        "select * from file('file*.csv', 'CSV', 's String, i UInt32') ORDER BY (i, s)"
    )
    result = node.query(
        "select * from fileCluster('my_cluster', 'file*.csv') ORDER BY (c1, c2)"
    )
    assert result == expected_result

    result = node.query(
        "select * from fileCluster('my_cluster', 'file*.csv', auto) ORDER BY (c1, c2)"
    )
    assert result == expected_result

    result = node.query(
        "select * from fileCluster('my_cluster', 'file*.csv', CSV) ORDER BY (c1, c2)"
    )
    assert result == expected_result

    result = node.query(
        "select * from fileCluster('my_cluster', 'file*.csv', auto, auto) ORDER BY (c1, c2)"
    )
    assert result == expected_result

    result = node.query(
        "select * from fileCluster('my_cluster', 'file*.csv', CSV, auto) ORDER BY (c1, c2)"
    )
    assert result == expected_result

    result = node.query(
        "select * from fileCluster('my_cluster', 'file*.csv', auto, auto, auto) ORDER BY (c1, c2)"
    )
    assert result == expected_result

    result = node.query(
        "select * from fileCluster('my_cluster', 'file*.csv', CSV, auto, auto) ORDER BY (c1, c2)"
    )
    assert result == expected_result


def test_format_detection(started_cluster):
    for node_name in ("s0_0_0", "s0_0_1", "s0_1_0"):
        for i in range(1, 3):
            started_cluster.instances[node_name].query(
                f"""
                INSERT INTO TABLE FUNCTION file(
                    'file_for_format_detection_{i}', 'CSV', 's String, i UInt32') VALUES ('file{i}',{i})
                    """
            )

    node = started_cluster.instances["s0_0_0"]
    expected_result = node.query(
        "select * from file('file_for_format_detection*', 'CSV', 's String, i UInt32') ORDER BY (i, s)"
    )

    result = node.query(
        "select * from fileCluster('my_cluster', 'file_for_format_detection*') ORDER BY (c1, c2)"
    )
    assert result == expected_result

    result = node.query(
        "select * from fileCluster('my_cluster', 'file_for_format_detection*', auto) ORDER BY (c1, c2)"
    )
    assert result == expected_result

    result = node.query(
        "select * from fileCluster('my_cluster', 'file_for_format_detection*', auto, auto) ORDER BY (c1, c2)"
    )
    assert result == expected_result

    result = node.query(
        "select * from fileCluster('my_cluster', 'file_for_format_detection*', auto, 's String, i UInt32') ORDER BY (i, s)"
    )
    assert result == expected_result

    result = node.query(
        "select * from fileCluster('my_cluster', 'file_for_format_detection*', auto, auto, auto) ORDER BY (c1, c2)"
    )
    assert result == expected_result

    result = node.query(
        "select * from fileCluster('my_cluster', 'file_for_format_detection*', auto, 's String, i UInt32', auto) ORDER BY (i, s)"
    )
    assert result == expected_result


def test_archive_syntax_disabled_for_cluster_user(started_cluster):
    with tempfile.TemporaryDirectory() as tmp:
        archive = os.path.join(tmp, "archive_syntax.zip")
        with zipfile.ZipFile(archive, "w") as zip_file:
            zip_file.writestr("member.csv", "a,1\nb,2\n")
        for node in started_cluster.instances.values():
            node.copy_file_to_container(
                archive, "/var/lib/clickhouse/user_files/archive_syntax.zip"
            )

    node = started_cluster.instances["s0_0_0"]
    query = "SELECT * FROM {} 'CSV', 's String, i UInt32') ORDER BY i"
    expected = "a\t1\nb\t2\n"
    assert (
        node.query(query.format("file('archive_syntax.zip :: member.csv',")) == expected
    )
    assert (
        node.query(
            query.format(
                "fileCluster('my_cluster', 'archive_syntax.zip :: member.csv',"
            )
        )
        == expected
    )
    # The user of this cluster holds the archive syntax enabled, as the initiator has it.
    assert (
        node.query(
            query.format(
                "fileCluster('archive_syntax_cluster', 'archive_syntax.zip :: member.csv',"
            )
        )
        == expected
    )
    # The user of this cluster cannot enable the archive syntax: a plain path still reads, an archive path fails.
    assert TSV(
        node.query(
            query.format("fileCluster('no_archive_syntax_cluster', 'file{1,2}.csv',")
        )
    ) == TSV(node.query(query.format("file('file{1,2}.csv',")))
    for path in (
        "archive_syntax.zip :: member.csv",
        "archive_syntax*.zip :: member.csv",
    ):
        error = node.query_and_get_error(
            query.format(f"fileCluster('no_archive_syntax_cluster', '{path}',")
        )
        assert (
            "SETTING_CONSTRAINT_VIOLATION" in error
            and "allow_archive_path_syntax" in error
        )
    # Both parallel INSERT ... SELECT paths forward the same SELECT: the node refuses it and inserts nothing.
    worker = started_cluster.instances["s0_1_0"]
    worker.query("DROP TABLE IF EXISTS archive_syntax_local SYNC")
    worker.query(
        "CREATE TABLE archive_syntax_local (s String, i UInt32) ENGINE = MergeTree ORDER BY i"
    )
    node.query("DROP TABLE IF EXISTS archive_syntax_distributed SYNC")
    node.query(
        "CREATE TABLE archive_syntax_distributed (s String, i UInt32) "
        "ENGINE = Distributed(no_archive_syntax_cluster, default, archive_syntax_local)"
    )
    for instance in (node, worker):
        instance.query("DROP TABLE IF EXISTS archive_syntax_replicated SYNC")
        instance.query(
            "CREATE TABLE archive_syntax_replicated (s String, i UInt32) ENGINE = "
            "ReplicatedMergeTree('/clickhouse/tables/archive_syntax_replicated', '{replica}') ORDER BY i"
        )
    for table in ("archive_syntax_distributed", "archive_syntax_replicated"):
        query_id = f"{table}_{uuid.uuid4().hex}"
        error = node.query_and_get_error(
            f"INSERT INTO {table} SELECT * FROM fileCluster('no_archive_syntax_cluster', "
            "'archive_syntax.zip :: member.csv', 'CSV', 's String, i UInt32') "
            "SETTINGS parallel_distributed_insert_select = 2",
            query_id=query_id,
        )
        assert (
            "SETTING_CONSTRAINT_VIOLATION" in error
            and "allow_archive_path_syntax" in error
        )
        # The node refused the INSERT forwarded by the parallel path, not a SELECT of an ordinary pipeline.
        worker.query("SYSTEM FLUSH LOGS query_log")
        assert (
            worker.query(
                "SELECT count() FROM system.query_log WHERE initial_query_id = "
                f"'{query_id}' AND NOT is_initial_query AND query_kind = 'Insert' "
                "AND type = 'ExceptionBeforeStart' AND exception_code = 452"
            )
            == "1\n"
        )
    assert worker.query("SELECT count() FROM archive_syntax_local") == "0\n"
    assert worker.query("SELECT count() FROM archive_syntax_replicated") == "0\n"
    # Under compatibility 24.4 the node's default is 0, so a reset of the setting must not reach it.
    assert (
        node.query(
            query.format(
                "fileCluster('old_compatibility_cluster', 'archive_syntax.zip :: member.csv',"
            )
            + " SETTINGS allow_archive_path_syntax = DEFAULT"
        )
        == expected
    )
    # Nor may an earlier value of it in the same clause.
    assert (
        node.query(
            query.format(
                "fileCluster('old_compatibility_cluster', 'archive_syntax.zip :: member.csv',"
            )
            + " SETTINGS allow_archive_path_syntax = 0, allow_archive_path_syntax = 0, allow_archive_path_syntax = DEFAULT"
        )
        == expected
    )


def test_archive_syntax_enabled_for_cluster_user(started_cluster):
    # A plain file whose name has the archive form.
    for instance in started_cluster.instances.values():
        instance.exec_in_container(
            [
                "bash",
                "-c",
                "printf 'c,3\\n' > '/var/lib/clickhouse/user_files/literal_archive_syntax.zip :: member.csv'",
            ]
        )

    node = started_cluster.instances["s0_0_0"]
    query = "SELECT * FROM {} 'CSV', 's String, i UInt32') ORDER BY i"
    expected = "c\t3\n"
    # The initiator reads the path as a plain file because of its session setting, not a SETTINGS clause.
    no_archive_syntax = {"allow_archive_path_syntax": 0}
    assert (
        node.query(
            query.format("file('literal_archive_syntax.zip :: member.csv',"),
            settings=no_archive_syntax,
        )
        == expected
    )
    # A plain path gets no clause, so the user of this cluster reads it whatever the initiator's value.
    for settings in ({}, no_archive_syntax):
        assert TSV(
            node.query(
                query.format("fileCluster('archive_syntax_cluster', 'file{1,2}.csv',"),
                settings=settings,
            )
        ) == TSV(node.query(query.format("file('file{1,2}.csv',")))
    for path in (
        "literal_archive_syntax.zip :: member.csv",
        "literal_archive_syntax*.zip :: member.csv",
    ):
        assert (
            node.query(
                query.format(f"fileCluster('my_cluster', '{path}',"),
                settings=no_archive_syntax,
            )
            == expected
        )
        # The user of this cluster cannot disable the archive syntax.
        error = node.query_and_get_error(
            query.format(f"fileCluster('archive_syntax_cluster', '{path}',"),
            settings=no_archive_syntax,
        )
        assert (
            "SETTING_CONSTRAINT_VIOLATION" in error
            and "allow_archive_path_syntax" in error
        )
