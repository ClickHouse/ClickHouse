"""
Interoperability of the HDFS client with Hadoop 3: erasure-coded files, which Hadoop 2 does not have.
Hadoop's own client on the namenode is the reference: the files written by ClickHouse must be read by Hadoop,
also when it has to reconstruct them from the parity, and the other way around.
"""

import array
import hashlib
import re
import threading
import time
import uuid

import pytest

from helpers.cluster import ClickHouseCluster, is_arm

# The image of Hadoop 3 is only for amd64.
if is_arm():
    pytestmark = pytest.mark.skip

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", main_configs=["configs/hdfs.xml"], with_hdfs3=True)

NAMENODE = "hdfs://hdfs3-nn:8020"
DATANODES = [f"hdfs3-dn{i}" for i in range(1, 6)]
CELL_SIZE = 1024 * 1024
# Several stripes of 3 cells of 1 MiB and a partial one.
ROWS = 1_000_000


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        cluster.hdfs3_command(
            "hdfs ec -enablePolicy -policy RS-3-2-1024k && hdfs ec -enablePolicy -policy XOR-2-1-1024k"
        )
        for policy in ["RS-3-2-1024k", "XOR-2-1-1024k"]:
            cluster.hdfs3_command(
                f"hdfs dfs -mkdir -p /{policy} && hdfs ec -setPolicy -path /{policy} -policy {policy}"
            )
        yield cluster
    finally:
        cluster.shutdown()


def hadoop_md5(path):
    """The MD5 of a file read by Hadoop."""
    output = cluster.hdfs3_command(
        # A stopped datanode is detected quickly. It is set only for this client: the datanodes use the same
        # timeout for the pipelines, which are idle while ClickHouse connects to the other datanodes.
        f"rm -f /tmp/check && hdfs dfs -Ddfs.client.socket-timeout=3000 -get {path} /tmp/check 2>/dev/null && md5sum /tmp/check"
    )
    return re.search(r"^([0-9a-f]{32}) ", output, re.MULTILINE).group(1)


def expected_md5(rows):
    """The MD5 of `SELECT number FROM numbers(rows) FORMAT RowBinary`."""
    return hashlib.md5(array.array("Q", range(rows)).tobytes()).hexdigest()


def clickhouse_md5(path):
    """The MD5 of a file read by ClickHouse."""
    return node.query(
        f"SELECT lower(hex(MD5(data))) FROM hdfs('{NAMENODE}{path}', 'RawBLOB', 'data String')"
    ).strip()


def write_numbers(path, rows=ROWS):
    node.query(
        f"INSERT INTO FUNCTION hdfs('{NAMENODE}{path}', 'RowBinary', 'x UInt64') "
        f"SELECT number FROM numbers({rows}) SETTINGS hdfs_truncate_on_insert = 1"
    )


def datanodes_of_data_units(path, count):
    """The datanodes of the first `count` internal blocks of the first block group of the file."""
    locations = cluster.hdfs3_command(
        f"hdfs fsck {path} -files -blocks -locations 2>/dev/null"
    )
    # Every block group has all its internal blocks: the parity ones, and the data ones that have data
    # (a group shorter than a stripe has fewer). Otherwise stopping datanodes loses more than the parity covers.
    data_units, parity_units = (2, 1) if "XOR-2-1" in path else (3, 2)
    groups = re.findall(r"len=(\d+) Live_repl=(\d+)", locations)
    assert groups, locations
    for length, live in groups:
        cells = (int(length) + CELL_SIZE - 1) // CELL_SIZE
        assert int(live) == min(cells, data_units) + parity_units, locations
    ips = re.findall(r"DatanodeInfoWithStorage\[([0-9.]+):", locations)[:count]
    by_ip = {cluster.get_instance_ip(name): name for name in DATANODES}
    return [by_ip[ip] for ip in ips]


class StoppedDatanodes:
    """Stops the datanodes, so the files have to be reconstructed from the parity."""

    def __init__(self, names):
        self.containers = [
            cluster.docker_client.containers.get(cluster.get_instance_docker_id(name))
            for name in names
        ]

    def __enter__(self):
        for container in self.containers:
            container.stop(timeout=0)

    def __exit__(self, *args):
        for container in self.containers:
            container.start()
        cluster.wait_hdfs3_to_start()


@pytest.mark.parametrize("policy", ["replicated", "RS-3-2-1024k", "XOR-2-1-1024k"])
def test_write_by_clickhouse_read_by_hadoop(started_cluster, policy):
    directory = "/replicated" if policy == "replicated" else f"/{policy}"
    path = f"{directory}/clickhouse_{uuid.uuid4().hex}.bin"
    write_numbers(path)

    if policy != "replicated":
        assert f"erasure-coded: policy={policy}" in cluster.hdfs3_command(
            f"hdfs fsck {path} -files 2>/dev/null"
        )
    assert hadoop_md5(path) == expected_md5(ROWS)
    assert clickhouse_md5(path) == expected_md5(ROWS)


@pytest.mark.parametrize("policy", ["RS-3-2-1024k", "XOR-2-1-1024k"])
def test_write_by_hadoop_read_by_clickhouse(started_cluster, policy):
    path = f"/{policy}/hadoop_{uuid.uuid4().hex}.bin"
    # Hadoop writes block groups of 1 MiB blocks, so there are several of them.
    cluster.hdfs3_command(
        f"head -c 7654321 /dev/urandom > /tmp/source && hdfs dfs -put /tmp/source {path} 2>/dev/null"
    )
    assert clickhouse_md5(path) == hadoop_md5(path)


@pytest.mark.parametrize("policy, failures", [("RS-3-2-1024k", 2), ("XOR-2-1-1024k", 1)])
def test_degraded_read(started_cluster, policy, failures):
    """Both clients reconstruct the files of each other with the maximal number of missing data units."""
    ours = f"/{policy}/degraded_clickhouse_{uuid.uuid4().hex}.bin"
    write_numbers(ours)
    theirs = f"/{policy}/degraded_hadoop_{uuid.uuid4().hex}.bin"
    cluster.hdfs3_command(
        f"head -c 3456789 /dev/urandom > /tmp/source && hdfs dfs -put /tmp/source {theirs} 2>/dev/null"
    )
    theirs_md5 = hadoop_md5(theirs)

    # The file of Hadoop has the internal blocks on other datanodes, the same number of them is stopped.
    with StoppedDatanodes(datanodes_of_data_units(ours, failures)):
        assert hadoop_md5(ours) == expected_md5(ROWS)
        assert clickhouse_md5(ours) == expected_md5(ROWS)
    with StoppedDatanodes(datanodes_of_data_units(theirs, failures)):
        assert clickhouse_md5(theirs) == theirs_md5


def test_write_with_stopped_datanodes(started_cluster):
    """The namenode still allocates internal blocks on the stopped datanodes: ClickHouse skips them."""
    path = f"/RS-3-2-1024k/stopped_{uuid.uuid4().hex}.bin"
    with StoppedDatanodes(DATANODES[:2]):
        write_numbers(path)
        assert clickhouse_md5(path) == expected_md5(ROWS)
    assert hadoop_md5(path) == expected_md5(ROWS)


def test_datanode_stopped_while_writing(started_cluster):
    """The write continues without the internal block of a datanode that stops in the middle of the stream."""
    path = f"/RS-3-2-1024k/midstream_{uuid.uuid4().hex}.bin"
    errors = []

    def insert():
        try:
            node.query(
                f"INSERT INTO FUNCTION hdfs('{NAMENODE}{path}', 'RowBinary', 'x UInt64') "
                f"SELECT number FROM numbers({ROWS}) "
                "SETTINGS hdfs_truncate_on_insert = 1, max_remote_write_network_bandwidth = 1000000"
            )
        except Exception as e:
            errors.append(e)

    writer = threading.Thread(target=insert)
    writer.start()
    # The datanodes of the first block group are known once the client started to write it.
    deadline = time.monotonic() + 60
    datanodes = []
    while not datanodes and time.monotonic() < deadline:
        locations = cluster.hdfs3_command(
            f"hdfs fsck {path} -files -blocks -locations -openforwrite 2>/dev/null", nothrow=True
        )
        datanodes = re.findall(r"DatanodeInfoWithStorage\[([0-9.]+):", locations)
    assert datanodes, "The write did not start"
    by_ip = {cluster.get_instance_ip(name): name for name in DATANODES}

    with StoppedDatanodes([by_ip[datanodes[0]]]):
        writer.join()
        assert not errors, errors
        assert clickhouse_md5(path) == expected_md5(ROWS)
    assert hadoop_md5(path) == expected_md5(ROWS)
