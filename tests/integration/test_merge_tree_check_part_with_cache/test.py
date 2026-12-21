import os

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=["configs/storage_conf.xml"],
    with_minio=True,
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown(ignore_logical_errors=True)


def test_check_part_with_cache(start_cluster):
    if node.is_built_with_sanitizer() or node.is_debug_build():
        pytest.skip(
            "Skip with debug build and sanitizers. "
            "This test manually corrupts cache which triggers LOGICAL_ERROR "
            "and leads to crash with those builds"
        )

    node.query(
        """
        CREATE TABLE s3_test (
            id Int64,
            data String
        ) ENGINE=MergeTree()
        ORDER BY id
        -- min_bytes_for_full_part_storage=0: the test corrupts the cache of `data.bin`, and on object
        -- storage a small part is in packed storage by default, with no separate `data.bin` object.
        SETTINGS storage_policy='s3_cache', min_bytes_for_full_part_storage=0
        """
    )

    node.query("SYSTEM STOP MERGES s3_test")

    node.query(
        "INSERT INTO s3_test VALUES (0, 'data')",
        settings={"enable_filesystem_cache_on_write_operations": 1},
    )

    node.query(
        "INSERT INTO s3_test VALUES (1, 'data')",
        settings={"enable_filesystem_cache_on_write_operations": 1},
    )

    def get_cache_path_of_data_file(part_name):
        disk_path = node.query(
            "SELECT path FROM system.disks WHERE name = 's3_cache'"
        ).strip("\n")

        part_path = node.query(
            f"SELECT path FROM system.parts WHERE table = 's3_test' AND name = '{part_name}'"
        ).strip("\n")

        local_data_file_path = os.path.relpath(part_path, disk_path) + "/data.bin"

        return node.query(
            f"SELECT cache_paths[1] FROM system.remote_data_paths WHERE disk_name = 's3_cache' AND local_path = '{local_data_file_path}'"
        ).strip("\n")

    cache_path = get_cache_path_of_data_file("all_1_1_0")
    assert len(cache_path) > 0

    node.exec_in_container(
        ["bash", "-c", f"truncate -s -1 {cache_path}"], privileged=True
    )

    assert (
        node.query(
            "SELECT count() FROM s3_test WHERE NOT ignore(*)",
            settings={"enable_filesystem_cache": 0},
        )
        == "2\n"
    )

    # Reading the truncated cache file no longer raises any error (and never a `LOGICAL_ERROR`, which
    # previously aborted debug/sanitizer builds): the broken segment is bypassed and the read is
    # transparently re-routed to the source, so the query still returns the correct result.
    assert (
        node.query(
            "SELECT count() FROM s3_test WHERE NOT ignore(*)",
            settings={"enable_filesystem_cache": 1},
        )
        == "2\n"
    )

    assert node.query("CHECK TABLE s3_test SETTINGS check_query_single_value_result = 1") == "1\n"

    # The truncated cache file of all_1_1_0 is bypassed (not removed) by the read above and stays in
    # place, so its cache entry is still present; CHECK TABLE reads the data from the source and reports
    # the part as intact. The cache of the untouched part all_2_2_0 is unaffected.
    cache_path = get_cache_path_of_data_file("all_1_1_0")
    assert len(cache_path) > 0

    cache_path = get_cache_path_of_data_file("all_2_2_0")
    assert len(cache_path) > 0

    assert (
        node.query(
            "SELECT count() FROM s3_test WHERE NOT ignore(*)",
            settings={"enable_filesystem_cache": 1},
        )
        == "2\n"
    )
