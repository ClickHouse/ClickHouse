import pytest

from helpers.cluster import ClickHouseCluster
from helpers.database_disk import get_database_disk_name
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/config.xml"],
    stay_alive=True,
)

FAILPOINT = "database_replicated_pause_after_snapshot_identity_check"


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_recovery_time_metric(start_cluster):
    node.query(
        """
        DROP DATABASE IF EXISTS rdb;
        CREATE DATABASE rdb
        ENGINE = Replicated('/test/test_recovery_time_metric', 'shard1', 'replica1')
        """
    )

    node.query(
        """
        DROP TABLE IF EXISTS rdb.t;
        CREATE TABLE rdb.t
        (
            `x` UInt32
        )
        ENGINE = MergeTree
        ORDER BY x
        """
    )

    db_disk_name = get_database_disk_name(node)
    metadata_path = node.query(
        "SELECT metadata_path FROM system.tables WHERE database='rdb' AND name='t'"
    ).strip()

    node.exec_in_container(
        [
            "/usr/bin/clickhouse",
            "disks",
            "-C",
            "/etc/clickhouse-server/config.xml",
            "--disk",
            f"{db_disk_name}",
            "--save-logs",
            "--query",
            f"remove {metadata_path}",
        ],
        user="root",
    )

    # The failpoint parks the recovery, so the metric is read while it runs.
    node.replace_in_config(
        "/etc/clickhouse-server/config.d/config.xml",
        f"<{FAILPOINT}>false</{FAILPOINT}>",
        f"<{FAILPOINT}>true</{FAILPOINT}>",
    )
    try:
        node.restart_clickhouse()
        node.query(f"SYSTEM WAIT FAILPOINT {FAILPOINT} PAUSE", timeout=60)
        assert_eq_with_retry(
            node,
            "SELECT recovery_time > 0 FROM system.clusters WHERE cluster = 'rdb'",
            "1",
        )
    finally:
        node.replace_in_config(
            "/etc/clickhouse-server/config.d/config.xml",
            f"<{FAILPOINT}>true</{FAILPOINT}>",
            f"<{FAILPOINT}>false</{FAILPOINT}>",
        )
        node.query(f"SYSTEM DISABLE FAILPOINT {FAILPOINT}")

    assert_eq_with_retry(
        node,
        "SELECT is_active IS NOT NULL AND recovery_time IS NULL FROM system.clusters WHERE cluster = 'rdb'",
        "1",
        retry_count=60,
        sleep_time=0.5,
    )
    assert node.query("EXISTS TABLE rdb.t").strip() == "1"

    node.query(
        """
        DROP DATABASE rdb
        """
    )
