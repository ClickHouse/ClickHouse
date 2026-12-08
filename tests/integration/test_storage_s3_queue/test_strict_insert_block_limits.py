import logging
import time
import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.s3_queue_common import (
    generate_random_files,
    create_table,
    create_mv,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "instance",
            user_configs=["configs/strict_insert_block_limits.xml"],
            with_minio=True,
            with_zookeeper=True,
            main_configs=[
                "configs/zookeeper.xml",
                "configs/s3queue_log.xml",
            ],
            stay_alive=True,
        )

        logging.info("Starting cluster...")
        cluster.start()
        logging.info("Cluster started")

        yield cluster
    finally:
        cluster.shutdown()


def test_strict_insert_block_limits_without_mv_deduplication(started_cluster):
    node = started_cluster.instances["instance"]

    table_name = f"test_strict_insert_block_limits_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    files_to_generate = 10
    rows_per_file = 10
    expected_rows = files_to_generate * rows_per_file

    # Squashing with strict limits used to abort the server in `updateOriginalBlock`
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={"keeper_path": keeper_path},
    )
    generate_random_files(
        started_cluster, files_path, files_to_generate, start_ind=0, row_num=rows_per_file
    )
    create_mv(node, table_name, dst_table_name)

    def get_count():
        return int(node.query(f"SELECT count() FROM {dst_table_name}"))

    for _ in range(60):
        if get_count() == expected_rows:
            break
        time.sleep(1)
    assert get_count() == expected_rows
