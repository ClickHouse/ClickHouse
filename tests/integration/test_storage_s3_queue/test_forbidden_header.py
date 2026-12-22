import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/zookeeper.xml"],
    user_configs=["configs/users.xml"],
    with_minio=True,
    with_zookeeper=True,
    stay_alive=True,
)

FORBID_CONFIG_PATH = "/etc/clickhouse-server/config.d/forbid_queue_probe.xml"


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_stored_s3_queue_with_forbidden_header():
    # After a restart with its header forbidden, a stored `S3Queue` table loads and its requests are refused.
    suffix = uuid.uuid4().hex
    files_url = f"http://{cluster.minio_host}:{cluster.minio_port}/{cluster.minio_bucket}/forbidden_header_queue_{suffix}"
    credentials = f"'minio', '{cluster.minio_secret_key}'"
    node.query("DROP TABLE IF EXISTS queue_mv")
    node.query("DROP TABLE IF EXISTS queue")
    node.query("DROP TABLE IF EXISTS queue_dst")
    node.query("CREATE TABLE queue_dst (x UInt64) ENGINE = MergeTree ORDER BY x")
    node.query(
        f"CREATE TABLE queue (x UInt64) ENGINE = S3Queue('{files_url}/*.tsv', {credentials}, 'TSV', headers('X-Queue-Probe'='1')) "
        f"SETTINGS mode = 'unordered', keeper_path = '/clickhouse/test_forbidden_header_queue_{suffix}'"
    )
    node.query("CREATE MATERIALIZED VIEW queue_mv TO queue_dst AS SELECT x FROM queue")
    try:
        node.exec_in_container(
            [
                "bash",
                "-c",
                f"echo '<clickhouse><http_forbid_headers><header>X-Queue-Probe</header></http_forbid_headers></clickhouse>' > {FORBID_CONFIG_PATH}",
            ]
        )
        node.restart_clickhouse()
        node.query(f"INSERT INTO FUNCTION s3('{files_url}/1.tsv', {credentials}, 'TSV', 'x UInt64') VALUES (1)")

        error = node.query_and_get_error("SELECT * FROM queue")
        assert 'http header "x-queue-probe" is forbidden' in error.lower(), error
        node.wait_for_log_line('Failed to process data: .*HTTP header "x-queue-probe" is forbidden')
        assert node.query("SELECT count() FROM queue_dst") == "0\n"

        node.exec_in_container(["rm", FORBID_CONFIG_PATH])
        node.query("SYSTEM RELOAD CONFIG")
        assert_eq_with_retry(node, "SELECT x FROM queue_dst", "1")
    finally:
        node.exec_in_container(["rm", "-f", FORBID_CONFIG_PATH])
        node.query("SYSTEM RELOAD CONFIG")
        node.query("DROP TABLE IF EXISTS queue_mv")
        node.query("DROP TABLE IF EXISTS queue")
        node.query("DROP TABLE IF EXISTS queue_dst")
