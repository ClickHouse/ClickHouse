import ast
import logging
import os
import time
import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import minio_secret_key
from helpers.config_manager import ConfigManager
from helpers.mock_servers import start_mock_servers, start_s3_mock
from helpers.utility import generate_values, replace_config
from helpers.blobs import wait_blobs_count_synchronization
from helpers.wait_for_helpers import (
    wait_for_delete_empty_parts,
    wait_for_delete_inactive_parts,
    wait_for_merges,
)

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
CONFIG_DIR = os.path.join(os.path.dirname(os.path.realpath(__file__)), "configs")


@pytest.fixture(scope="module")
def cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "node",
            main_configs=[
                "configs/config.xml",
                "configs/config.d/bg_processing_pool_conf.xml",
                "configs/config.d/blob_log.xml",
                "configs/config.d/allowed_disks_for_table_engines.xml",
            ],
            user_configs=[
                "configs/config.d/users.xml",
            ],
            stay_alive=True,
            with_minio=True,
        )

        cluster.add_instance(
            "node_with_limited_disk",
            main_configs=[
                "configs/config.d/bg_processing_pool_conf.xml",
                "configs/config.d/blob_log.xml",
            ],
            with_minio=True,
            stay_alive=True,
            tmpfs=[
                "/test_merge_tree_s3_jbod1:size=2M",
            ],
        )

        logging.info("Starting cluster...")
        cluster.start()
        logging.info("Cluster started")
        run_s3_mocks(cluster)

        for _, node in cluster.instances.items():
            node.stop_clickhouse()
            node.copy_file_to_container(
                os.path.join(CONFIG_DIR, "config.d", "storage_conf.xml"),
                "/etc/clickhouse-server/config.d/storage_conf.xml",
            )
            node.start_clickhouse()
        yield cluster
    finally:
        cluster.shutdown()


FILES_OVERHEAD = 1
FILES_OVERHEAD_PER_COLUMN = 2  # Data and mark files
FILES_OVERHEAD_DEFAULT_COMPRESSION_CODEC = 1
FILES_OVERHEAD_METADATA_VERSION = 1
FILES_OVERHEAD_COLUMNS_SUBSTREAMS = 1
# The minmax skip index goes into a single skp_idx.packed archive instead of a
# separate .idx2 + .mrk2 pair, because packed_skip_index_max_bytes is 1 MiB by default.
FILES_SAVED_BY_PACKED_SKIP_INDEX = 1
FILES_OVERHEAD_PER_PART_WIDE = (
    FILES_OVERHEAD_PER_COLUMN * 3
    + 2
    + 6
    + FILES_OVERHEAD_DEFAULT_COMPRESSION_CODEC
    + FILES_OVERHEAD_METADATA_VERSION
    + FILES_OVERHEAD_COLUMNS_SUBSTREAMS
    - FILES_SAVED_BY_PACKED_SKIP_INDEX
)
FILES_OVERHEAD_PER_PART_COMPACT = (
    10
    + FILES_OVERHEAD_DEFAULT_COMPRESSION_CODEC
    + FILES_OVERHEAD_METADATA_VERSION
    + FILES_OVERHEAD_COLUMNS_SUBSTREAMS
    - FILES_SAVED_BY_PACKED_SKIP_INDEX
)
FILES_OVERHEAD_PER_INVALIDATED_COLUMN = 1


def create_table(node, table_name, **additional_settings):
    settings = {
        "storage_policy": "s3",
        "old_parts_lifetime": 0,
        "index_granularity": 512,
        "temporary_directories_lifetime": 1,
        "write_marks_for_substreams_in_compact_parts": 1,
        "cleanup_delay_period": 1,
        "cleanup_delay_period_random_add": 0,
        "cleanup_thread_preferred_points_per_iteration": 0,
        "auto_statistics_types": "",
        "add_minmax_index_for_numeric_columns": 0,
    }
    settings.update(additional_settings)

    create_table_statement = f"""
        CREATE TABLE {table_name} (
            dt Date,
            id Int64,
            data String,
            INDEX min_max (id) TYPE minmax GRANULARITY 3
        ) ENGINE=MergeTree()
        PARTITION BY dt
        ORDER BY (dt, id)
        SETTINGS {",".join((k+"="+repr(v) for k, v in settings.items()))}"""

    node.query(f"DROP TABLE IF EXISTS {table_name}")
    node.query(create_table_statement)


@pytest.fixture(scope="module")
def init_broken_s3(cluster):
    yield start_s3_mock(cluster, "broken_s3", "8085")


@pytest.fixture(scope="function")
def broken_s3(init_broken_s3):
    init_broken_s3.reset()
    yield init_broken_s3


def run_s3_mocks(cluster):
    script_dir = os.path.join(os.path.dirname(__file__), "s3_mocks")
    start_mock_servers(
        cluster,
        script_dir,
        [
            ("unstable_proxy.py", "resolver", "8081"),
            ("no_delete_objects.py", "resolver", "8082"),
        ],
    )


def list_objects(cluster, path="data/", hint="list_objects"):
    minio = cluster.minio_client
    objects = list(minio.list_objects(cluster.minio_bucket, path, recursive=True))
    logging.info(f"{hint} ({len(objects)}): {[x.object_name for x in objects]}")
    return objects


def wait_for_delete_s3_objects(cluster, expected, timeout=30):
    while timeout > 0:
        existing_objects = list_objects(cluster, "data/")
        if len(existing_objects) == expected:
            return existing_objects
        timeout -= 1
        time.sleep(1)
    existing_objects = list_objects(cluster, "data/")
    assert len(existing_objects) == expected
    return existing_objects


def remove_all_s3_objects(cluster):
    minio = cluster.minio_client
    objects_to_delete = list_objects(cluster, "data/")
    for obj in objects_to_delete:
        minio.remove_object(cluster.minio_bucket, obj.object_name)
    return objects_to_delete


@pytest.fixture(autouse=True, scope="function")
def clear_minio(cluster):
    try:
        # CH do some writes to the S3 at start. For example, file data/clickhouse_access_check_{server_uuid}.
        # Set the timeout there as 10 sec in order to resolve the race with that file exists.
        wait_for_delete_s3_objects(cluster, 0, timeout=10)
    except:
        # Remove extra objects to prevent tests cascade failing
        remove_all_s3_objects(cluster)

    yield


def check_no_objects_after_drop(cluster, table_name="s3_test", node_name="node"):
    node = cluster.instances[node_name]
    node.query(f"DROP TABLE IF EXISTS {table_name} SYNC")
    return wait_for_delete_s3_objects(cluster, 0, timeout=30)


@pytest.mark.parametrize(
    "min_rows_for_wide_part,files_per_part,node_name",
    [
        (0, FILES_OVERHEAD_PER_PART_WIDE, "node"),
        (8192, FILES_OVERHEAD_PER_PART_COMPACT, "node"),
    ],
)
def test_simple_insert_select(
    cluster, min_rows_for_wide_part, files_per_part, node_name
):
    node = cluster.instances[node_name]
    create_table(node, "s3_test", min_rows_for_wide_part=min_rows_for_wide_part)
    minio = cluster.minio_client

    values1 = generate_values("2020-01-03", 4096)
    insert_query_id = uuid.uuid4().hex

    node.query(
        "INSERT INTO s3_test VALUES {}".format(values1), query_id=insert_query_id
    )
    assert node.query("SELECT * FROM s3_test order by dt, id FORMAT Values") == values1
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + files_per_part)

    node.query("SYSTEM FLUSH LOGS")
    blob_storage_log = node.query(
        f"SELECT * FROM system.blob_storage_log WHERE query_id = '{insert_query_id}' FORMAT PrettyCompactMonoBlock"
    )

    result = node.query(
        f"""SELECT
            (countIf( (event_type == 'Upload' OR event_type == 'MultiPartUploadWrite') as event_match) as total_events) > 0,
            countIf(event_match AND bucket == 'root') == total_events,
            countIf(event_match AND remote_path != '') == total_events,
            countIf(event_match AND local_path != '') == total_events,
            sumIf(data_size, event_match) > 0
        FROM system.blob_storage_log
        WHERE query_id = '{insert_query_id}' AND error == ''
        """
    )
    assert result == "1\t1\t1\t1\t1\n", blob_storage_log

    values2 = generate_values("2020-01-04", 4096)
    node.query("INSERT INTO s3_test VALUES {}".format(values2))
    assert (
        node.query("SELECT * FROM s3_test ORDER BY dt, id FORMAT Values")
        == values1 + "," + values2
    )
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + files_per_part * 2)

    assert (
        node.query("SELECT count(*) FROM s3_test where id = 1 FORMAT Values") == "(2)"
    )

    check_no_objects_after_drop(cluster)


@pytest.mark.parametrize("merge_vertical,node_name", [(True, "node"), (False, "node")])
def test_insert_same_partition_and_merge(cluster, merge_vertical, node_name):
    settings = {}
    if merge_vertical:
        settings["vertical_merge_algorithm_min_rows_to_activate"] = 0
        settings["vertical_merge_algorithm_min_columns_to_activate"] = 0

    node = cluster.instances[node_name]
    create_table(node, "s3_test", **settings)
    minio = cluster.minio_client

    node.query("SYSTEM STOP MERGES s3_test")
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 1024))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 2048))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 4096))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 1024, -1))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 2048, -1))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 4096, -1))
    )
    assert node.query("SELECT sum(id) FROM s3_test FORMAT Values") == "(0)"
    assert (
        node.query("SELECT count(distinct(id)) FROM s3_test FORMAT Values") == "(8192)"
    )
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD_PER_PART_WIDE * 6 + FILES_OVERHEAD)

    node.query("SYSTEM START MERGES s3_test")

    # Wait for merges and old parts deletion
    for attempt in range(0, 60):
        parts_count = node.query(
            "SELECT COUNT(*) FROM system.parts WHERE table = 's3_test' and active = 1 FORMAT Values"
        )

        if parts_count == "(1)":
            break

        if attempt == 59:
            assert parts_count == "(1)"

        time.sleep(1)

    assert node.query("SELECT sum(id) FROM s3_test FORMAT Values") == "(0)"
    assert (
        node.query("SELECT count(distinct(id)) FROM s3_test FORMAT Values") == "(8192)"
    )
    wait_for_delete_s3_objects(
        cluster, FILES_OVERHEAD_PER_PART_WIDE + FILES_OVERHEAD, timeout=45
    )

    check_no_objects_after_drop(cluster)


@pytest.mark.parametrize("node_name", ["node"])
def test_alter_table_columns(cluster, node_name):
    node = cluster.instances[node_name]
    create_table(node, "s3_test")

    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 4096))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 4096, -1))
    )

    def assert_deleted_in_log(old_objects, new_objects):
        node.query("SYSTEM FLUSH LOGS")

        deleted_objects = set(obj.object_name for obj in old_objects) - set(
            obj.object_name for obj in new_objects
        )
        deleted_in_log = set(
            node.query(
                "SELECT remote_path FROM system.blob_storage_log WHERE error == '' AND event_type == 'Delete'"
            )
            .strip()
            .split()
        )

        # all deleted objects should be in log
        assert all(obj in deleted_in_log for obj in deleted_objects), (
            deleted_objects,
            node.query(
                "SELECT * FROM system.blob_storage_log FORMAT PrettyCompactMonoBlock"
            ),
        )

    objects_before = list_objects(cluster, "data/")

    node.query("ALTER TABLE s3_test ADD COLUMN col1 UInt64 DEFAULT 1")
    # To ensure parts have merged
    node.query("OPTIMIZE TABLE s3_test")

    assert node.query("SELECT sum(col1) FROM s3_test FORMAT Values") == "(8192)"
    assert (
        node.query("SELECT sum(col1) FROM s3_test WHERE id > 0 FORMAT Values")
        == "(4096)"
    )

    existing_objects = wait_for_delete_s3_objects(
        cluster,
        FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE + FILES_OVERHEAD_PER_COLUMN,
    )

    assert_deleted_in_log(objects_before, existing_objects)
    objects_before = existing_objects

    node.query(
        "ALTER TABLE s3_test MODIFY COLUMN col1 String", settings={"mutations_sync": 2}
    )

    assert node.query("SELECT distinct(col1) FROM s3_test FORMAT Values") == "('1')"
    # and file with mutation
    existing_objects = wait_for_delete_s3_objects(
        cluster,
        FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE + FILES_OVERHEAD_PER_COLUMN + 1,
    )

    assert_deleted_in_log(objects_before, existing_objects)
    objects_before = existing_objects

    node.query("ALTER TABLE s3_test DROP COLUMN col1", settings={"mutations_sync": 2})

    # and 2 files with mutations
    existing_objects = wait_for_delete_s3_objects(
        cluster, FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE + 2
    )
    assert_deleted_in_log(objects_before, existing_objects)
    objects_before = existing_objects

    existing_objects = check_no_objects_after_drop(cluster)

    assert_deleted_in_log(objects_before, existing_objects)
    objects_before = existing_objects


@pytest.mark.parametrize("node_name", ["node"])
def test_attach_detach_partition(cluster, node_name):
    node = cluster.instances[node_name]
    create_table(node, "s3_test")
    minio = cluster.minio_client

    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 4096))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-04", 4096))
    )
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(8192)"
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE * 2)

    node.query("ALTER TABLE s3_test DETACH PARTITION '2020-01-03'")
    wait_for_delete_empty_parts(node, "s3_test")
    wait_for_delete_inactive_parts(node, "s3_test")
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(4096)"
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE * 2)

    node.query("ALTER TABLE s3_test ATTACH PARTITION '2020-01-03'")
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(8192)"
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE * 2 + FILES_OVERHEAD_PER_INVALIDATED_COLUMN)

    node.query("ALTER TABLE s3_test DROP PARTITION '2020-01-03'")
    wait_for_delete_empty_parts(node, "s3_test")
    wait_for_delete_inactive_parts(node, "s3_test")
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(4096)"
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE * 1)

    node.query("ALTER TABLE s3_test DETACH PARTITION '2020-01-04'")
    wait_for_delete_empty_parts(node, "s3_test")
    wait_for_delete_inactive_parts(node, "s3_test")
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(0)"
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE * 1)

    node.query(
        "ALTER TABLE s3_test DROP DETACHED PARTITION '2020-01-04'",
        settings={"allow_drop_detached": 1},
    )
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(0)"
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD)

    check_no_objects_after_drop(cluster)


@pytest.mark.parametrize("node_name", ["node"])
def test_move_partition_to_another_disk(cluster, node_name):
    node = cluster.instances[node_name]
    create_table(node, "s3_test")
    minio = cluster.minio_client

    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 4096))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-04", 4096))
    )
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(8192)"
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE * 2)

    node.query("ALTER TABLE s3_test MOVE PARTITION '2020-01-04' TO DISK 'hdd'")
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(8192)"
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE)

    node.query("ALTER TABLE s3_test MOVE PARTITION '2020-01-04' TO DISK 's3'")
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(8192)"
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE * 2)

    check_no_objects_after_drop(cluster)


@pytest.mark.parametrize("node_name", ["node"])
def test_table_manipulations(cluster, node_name):
    node = cluster.instances[node_name]
    create_table(node, "s3_test")
    minio = cluster.minio_client

    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 4096))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-04", 4096))
    )

    node.query("RENAME TABLE s3_test TO s3_renamed")
    assert node.query("SELECT count(*) FROM s3_renamed FORMAT Values") == "(8192)"
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE * 2)

    node.query("RENAME TABLE s3_renamed TO s3_test")

    assert node.query("CHECK TABLE s3_test FORMAT Values SETTINGS check_query_single_value_result = 1") == "(1)"

    node.query("DETACH TABLE s3_test")
    node.query("ATTACH TABLE s3_test")
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(8192)"
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE * 2)

    node.query("TRUNCATE TABLE s3_test")
    wait_for_delete_empty_parts(node, "s3_test")
    wait_for_delete_inactive_parts(node, "s3_test")
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(0)"
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD)

    check_no_objects_after_drop(cluster)


@pytest.mark.parametrize("node_name", ["node"])
def test_move_replace_partition_to_another_table(cluster, node_name):
    node = cluster.instances[node_name]
    create_table(node, "s3_test")
    minio = cluster.minio_client

    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 4096))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-04", 4096))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-05", 4096, -1))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-06", 4096, -1))
    )
    assert node.query("SELECT sum(id) FROM s3_test FORMAT Values") == "(0)"
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(16384)"

    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + FILES_OVERHEAD_PER_PART_WIDE * 4)
    create_table(node, "s3_clone")

    node.query("ALTER TABLE s3_test MOVE PARTITION '2020-01-03' TO TABLE s3_clone")
    node.query("ALTER TABLE s3_test MOVE PARTITION '2020-01-05' TO TABLE s3_clone")
    assert node.query("SELECT sum(id) FROM s3_test FORMAT Values") == "(0)"
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(8192)"
    assert node.query("SELECT sum(id) FROM s3_clone FORMAT Values") == "(0)"
    assert node.query("SELECT count(*) FROM s3_clone FORMAT Values") == "(8192)"

    list_objects(cluster, "data/", "Object after move partition")
    # Number of objects in S3 should be unchanged.
    wait_for_delete_s3_objects(
        cluster,
        FILES_OVERHEAD * 2
        + FILES_OVERHEAD_PER_PART_WIDE * 4
        - FILES_OVERHEAD_METADATA_VERSION * 2
        + FILES_OVERHEAD_PER_INVALIDATED_COLUMN * 2,
    )

    # Add new partitions to source table, but with different values and replace them from copied table.
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 4096, -1))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-05", 4096))
    )
    assert node.query("SELECT sum(id) FROM s3_test FORMAT Values") == "(0)"
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(16384)"

    list_objects(cluster, "data/", "Object after insert")
    wait_for_delete_s3_objects(
        cluster,
        FILES_OVERHEAD * 2
        + FILES_OVERHEAD_PER_PART_WIDE * 6
        - FILES_OVERHEAD_METADATA_VERSION * 2
        + FILES_OVERHEAD_PER_INVALIDATED_COLUMN * 2,
    )

    node.query("ALTER TABLE s3_test REPLACE PARTITION '2020-01-03' FROM s3_clone")
    node.query("ALTER TABLE s3_test REPLACE PARTITION '2020-01-05' FROM s3_clone")
    assert node.query("SELECT sum(id) FROM s3_test FORMAT Values") == "(0)"
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(16384)"
    assert node.query("SELECT sum(id) FROM s3_clone FORMAT Values") == "(0)"
    assert node.query("SELECT count(*) FROM s3_clone FORMAT Values") == "(8192)"

    # Wait for outdated partitions deletion.
    wait_for_delete_s3_objects(
        cluster,
        FILES_OVERHEAD * 2
        + FILES_OVERHEAD_PER_PART_WIDE * 4
        - FILES_OVERHEAD_METADATA_VERSION * 2
        + FILES_OVERHEAD_PER_INVALIDATED_COLUMN * 4,
    )

    node.query("DROP TABLE s3_clone SYNC")
    assert node.query("SELECT sum(id) FROM s3_test FORMAT Values") == "(0)"
    assert node.query("SELECT count(*) FROM s3_test FORMAT Values") == "(16384)"

    list_objects(cluster, "data/", "Object after drop")
    wait_for_delete_s3_objects(
        cluster,
        FILES_OVERHEAD
        + FILES_OVERHEAD_PER_PART_WIDE * 4
        - FILES_OVERHEAD_METADATA_VERSION * 2
        + FILES_OVERHEAD_PER_INVALIDATED_COLUMN * 2,
    )

    node.query("ALTER TABLE s3_test FREEZE")
    # Number S3 objects should be unchanged.
    list_objects(cluster, "data/", "Object after freeze")
    wait_for_delete_s3_objects(
        cluster,
        FILES_OVERHEAD
        + FILES_OVERHEAD_PER_PART_WIDE * 4
        - FILES_OVERHEAD_METADATA_VERSION * 2
        + FILES_OVERHEAD_PER_INVALIDATED_COLUMN * 2,
    )

    node.query("DROP TABLE s3_test SYNC")
    # Backup data should remain in S3.
    # The frozen copies of the two adopted parts keep their `invalidated_system_columns.txt`.

    wait_for_delete_s3_objects(
        cluster,
        FILES_OVERHEAD_PER_PART_WIDE * 4
        - FILES_OVERHEAD_METADATA_VERSION * 4
        + FILES_OVERHEAD_PER_INVALIDATED_COLUMN * 2,
    )

    remove_all_s3_objects(cluster)


@pytest.mark.parametrize("node_name", ["node"])
def test_freeze_unfreeze(cluster, node_name):
    node = cluster.instances[node_name]
    create_table(node, "s3_test")
    minio = cluster.minio_client

    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-03", 4096))
    )
    node.query("ALTER TABLE s3_test FREEZE WITH NAME 'backup1'")
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-04", 4096))
    )
    node.query("ALTER TABLE s3_test FREEZE WITH NAME 'backup2'")

    node.query("TRUNCATE TABLE s3_test")
    wait_for_delete_empty_parts(node, "s3_test")
    wait_for_delete_inactive_parts(node, "s3_test")
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + (FILES_OVERHEAD_PER_PART_WIDE - FILES_OVERHEAD_METADATA_VERSION) * 2)

    # Unfreeze single partition from backup1.
    node.query(
        "ALTER TABLE s3_test UNFREEZE PARTITION '2020-01-03' WITH NAME 'backup1'"
    )
    # Unfreeze all partitions from backup2.
    node.query("ALTER TABLE s3_test UNFREEZE WITH NAME 'backup2'")

    # Data should be removed from S3.
    wait_for_delete_s3_objects(cluster, FILES_OVERHEAD)

    check_no_objects_after_drop(cluster)


@pytest.mark.parametrize("node_name", ["node"])
def test_freeze_system_unfreeze(cluster, node_name):
    node = cluster.instances[node_name]
    create_table(node, "s3_test")
    create_table(node, "s3_test_removed")
    minio = cluster.minio_client

    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-04", 4096))
    )
    node.query(
        "INSERT INTO s3_test VALUES {}".format(generate_values("2020-01-04", 4096))
    )
    node.query("ALTER TABLE s3_test FREEZE WITH NAME 'backup3'")
    node.query("ALTER TABLE s3_test_removed FREEZE WITH NAME 'backup3'")

    node.query("TRUNCATE TABLE s3_test")
    wait_for_delete_empty_parts(node, "s3_test")
    wait_for_delete_inactive_parts(node, "s3_test")
    node.query("DROP TABLE s3_test_removed SYNC")
    wait_blobs_count_synchronization(minio, FILES_OVERHEAD + (FILES_OVERHEAD_PER_PART_WIDE - FILES_OVERHEAD_METADATA_VERSION) * 2)

    # Unfreeze all data from backup3.
    node.query("SYSTEM UNFREEZE WITH NAME 'backup3'")

    # Data should be removed from S3.
    wait_for_delete_s3_objects(cluster, FILES_OVERHEAD)

    check_no_objects_after_drop(cluster)


def test_freeze_packed_part_shares_blobs(cluster):
    # FREEZE of a part in packed storage must hardlink `data.packed`: no reads and no copies of the data,
    # the same blob keys in every snapshot, and no failure if the blob of some part is lost.
    node = cluster.instances["node"]
    minio = cluster.minio_client
    table = "freeze_packed"

    node.query(f"DROP TABLE IF EXISTS {table} SYNC")
    node.query(
        f"""
        CREATE TABLE {table} (p UInt8, id UInt64, s String, PROJECTION pr (SELECT s, count() GROUP BY s))
        ENGINE = MergeTree PARTITION BY p ORDER BY id
        SETTINGS storage_policy = 's3', min_bytes_for_full_part_storage = '1Gi', old_parts_lifetime = 0,
            cleanup_delay_period = 1, max_cleanup_delay_period = 1, cleanup_delay_period_random_add = 0
        """
    )
    node.query(
        f"INSERT INTO {table} SELECT 1, number, randomPrintableASCII(100) FROM numbers(10000)"
    )
    assert (
        node.query(
            f"SELECT DISTINCT part_storage_type FROM system.parts WHERE table = '{table}' AND active"
        )
        == "Packed\n"
    )
    expected = node.query(f"SELECT count(), sum(id), sum(cityHash64(s)) FROM {table}")
    table_uuid = node.query(
        f"SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '{table}'"
    ).strip()

    def get_archives(partition):
        """{directory of the table or of a snapshot: {path of an archive in it: blob key}}"""
        rows = node.query(
            f"""
            SELECT splitByString('store/', local_path)[1], splitByString('{table_uuid}/', local_path)[2], remote_path
            FROM system.remote_data_paths
            WHERE disk_name = 's3' AND local_path LIKE '%{table_uuid}/{partition}\\_%/data.packed'
            SETTINGS traverse_shadow_remote_data_paths = 1
            """
        )
        result = {}
        for line in rows.splitlines():
            root, path, key = line.split("\t")
            result.setdefault(root, {})[path] = key
        return result

    def freeze(name):
        query_id = uuid.uuid4().hex
        node.query(f"ALTER TABLE {table} FREEZE WITH NAME '{name}'", query_id=query_id)
        node.query("SYSTEM FLUSH LOGS query_log")
        events = [
            "ReadBufferFromS3Bytes",
            "WriteBufferFromS3Bytes",
            "S3GetObject",
            "S3PutObject",
            "S3CopyObject",
        ]
        columns = ", ".join(f"ProfileEvents['{event}']" for event in events)
        values = node.query(
            f"SELECT {columns} FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        )
        return dict(zip(events, map(int, values.split())))

    snapshots = [f"{table}_1", f"{table}_2"]
    for name in snapshots:
        events = freeze(name)
        assert all(value == 0 for value in events.values()), events

    archives = get_archives(1)
    assert len(archives) == 3, archives
    # The part and its projection.
    source = next(files for root, files in archives.items() if "shadow" not in root)
    assert len(source) == 2, archives
    assert all(files == source for files in archives.values()), archives
    blobs = list(source.values())

    def existing_blobs():
        return [
            key
            for key in blobs
            if any(
                o.object_name == key
                for o in minio.list_objects(cluster.minio_bucket, key)
            )
        ]

    assert existing_blobs() == blobs

    # A part with a lost blob does not prevent FREEZE.
    node.query(f"INSERT INTO {table} SELECT 2, number, 'x' FROM numbers(100)")
    (lost,) = get_archives(2).values()
    for key in lost.values():
        minio.remove_object(cluster.minio_bucket, key)
    freeze(f"{table}_3")
    assert len(get_archives(2)) == 2
    node.query(f"ALTER TABLE {table} UNFREEZE WITH NAME '{table}_3'")

    # The snapshots keep the blobs after the part is removed.
    node.query(f"TRUNCATE TABLE {table}")
    wait_for_delete_empty_parts(node, table)
    wait_for_delete_inactive_parts(node, table)
    assert existing_blobs() == blobs

    # Restore from the snapshot: the metadata of this disk is in local files.
    root = "/var/lib/clickhouse/disks/custom_path"
    table_path = f"store/{table_uuid[:3]}/{table_uuid}"
    node.exec_in_container(
        [
            "bash",
            "-c",
            f"mv {root}/shadow/{snapshots[1]}/{table_path}/1_* {root}/{table_path}/detached/",
        ]
    )
    node.query(f"ALTER TABLE {table} UNFREEZE WITH NAME '{snapshots[0]}'")
    node.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
    assert (
        node.query(f"SELECT count(), sum(id), sum(cityHash64(s)) FROM {table}")
        == expected
    )
    assert existing_blobs() == blobs
    node.query(f"DROP TABLE {table} SYNC")

    # Nothing is leaked. The blobs can be removed in background.
    for _ in range(30):
        if not existing_blobs():
            break
        time.sleep(1)
    assert existing_blobs() == []


@pytest.mark.parametrize("node_name", ["node"])
def test_s3_disk_apply_new_settings(cluster, node_name):
    node = cluster.instances[node_name]
    create_table(node, "s3_test")

    config_path = os.path.join(
        SCRIPT_DIR,
        "./{}/node/configs/config.d/storage_conf.xml".format(
            cluster.instances_dir_name
        ),
    )

    # Counts only the INSERT's own requests: the server also writes to S3 in the background
    # (e.g. the metadata snapshot of a `plain_rewritable` database disk).
    def insert_and_get_s3_requests(values):
        query_id = uuid.uuid4().hex
        node.query("INSERT INTO s3_test VALUES {}".format(values), query_id=query_id)
        node.query("SYSTEM FLUSH LOGS query_log")
        return int(
            node.query(
                "SELECT ProfileEvents['S3WriteRequestsCount'] FROM system.query_log"
                f" WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
            )
        )

    s3_requests_to_write_partition = insert_and_get_s3_requests(
        generate_values("2020-01-03", 4096)
    )
    assert s3_requests_to_write_partition > 0

    # Force multi-part upload mode.
    replace_config(
        config_path,
        "<s3_max_single_part_upload_size>33554432</s3_max_single_part_upload_size>",
        "<s3_max_single_part_upload_size>0</s3_max_single_part_upload_size>",
    )

    node.query("SYSTEM RELOAD CONFIG")

    try:
        s3_requests_multi_part = insert_and_get_s3_requests(
            generate_values("2020-01-04", 4096, -1)
        )
        # There should be 3 times more S3 requests because multi-part upload mode uses 3 requests to upload object.
        assert s3_requests_multi_part == s3_requests_to_write_partition * 3

        check_no_objects_after_drop(cluster)

    finally:
        # Restore
        replace_config(
            config_path,
            "<s3_max_single_part_upload_size>0</s3_max_single_part_upload_size>",
            "<s3_max_single_part_upload_size>33554432</s3_max_single_part_upload_size>",
        )

        node.query("SYSTEM RELOAD CONFIG")


@pytest.mark.parametrize("node_name", ["node"])
def test_s3_no_delete_objects(cluster, node_name):
    node = cluster.instances[node_name]
    create_table(
        node, "s3_test_no_delete_objects", storage_policy="no_delete_objects_s3"
    )
    check_no_objects_after_drop(cluster, 's3_test_no_delete_objects')


@pytest.mark.parametrize("node_name", ["node"])
def test_s3_disk_reads_on_unstable_connection(cluster, node_name):
    node = cluster.instances[node_name]
    create_table(node, "s3_test", storage_policy="unstable_s3")
    node.query(
        "INSERT INTO s3_test SELECT today(), *, toString(*) FROM system.numbers LIMIT 9000000"
    )
    for i in range(30):
        print(f"Read sequence {i}")
        assert node.query("SELECT sum(id) FROM s3_test").splitlines() == [
            "40499995500000"
        ]
    check_no_objects_after_drop(cluster)


@pytest.mark.parametrize("node_name", ["node"])
def test_lazy_seek_optimization_for_async_read(cluster, node_name):
    node = cluster.instances[node_name]
    node.query("DROP TABLE IF EXISTS s3_test SYNC")
    node.query(
        "CREATE TABLE s3_test (key UInt32, value String) Engine=MergeTree() ORDER BY key SETTINGS storage_policy='s3';"
    )
    node.query("SYSTEM STOP MERGES s3_test")
    node.query(
        "INSERT INTO s3_test SELECT * FROM generateRandom('key UInt32, value String') LIMIT 10000000"
    )
    node.query("SELECT * FROM s3_test WHERE value LIKE '%abc%' ORDER BY value LIMIT 10")

    check_no_objects_after_drop(cluster)


@pytest.mark.parametrize("node_name", ["node_with_limited_disk"])
def test_cache_with_full_disk_space(cluster, node_name):
    node = cluster.instances[node_name]
    # Create a dummy file of 2M size to fill the disk space of cache disk
    node.exec_in_container(
        [
            "/usr/bin/dd",
            "if=/dev/zero",
            "of=/test_merge_tree_s3_jbod1/dummy",
            "bs=1000",
            "count=2000",
        ]
    )
    node.query("DROP TABLE IF EXISTS s3_test SYNC")
    node.query(
        "CREATE TABLE s3_test (key UInt32, value String) Engine=MergeTree() ORDER BY value SETTINGS storage_policy='s3_with_cache_and_jbod';"
    )
    node.query("SYSTEM STOP MERGES s3_test")
    node.query(
        "INSERT INTO s3_test SELECT number, toString(number) FROM numbers(100000000)"
    )
    node.exec_in_container(
        [
            "/usr/bin/clickhouse",
            "benchmark",
            "--iterations",
            "10",
            "--max_threads",
            "100",
            "--query",
            "SELECT count() FROM s3_test WHERE key < 40000000 or key > 80000000 SETTINGS max_read_buffer_size='44Ki'",
        ]
    )
    assert node.contains_in_log(
        "Insert into cache is skipped due to insufficient disk space"
    )
    check_no_objects_after_drop(cluster, node_name=node_name)


@pytest.mark.parametrize("node_name", ["node"])
def test_merge_canceled_by_drop(cluster, node_name):
    node = cluster.instances[node_name]
    node.query("DROP TABLE IF EXISTS test_merge_canceled_by_drop NO DELAY")
    node.query(
        "CREATE TABLE test_merge_canceled_by_drop "
        " (key UInt32, value String)"
        " Engine=MergeTree() "
        " ORDER BY value "
        " SETTINGS storage_policy='s3'"
    )
    node.query("SYSTEM STOP MERGES test_merge_canceled_by_drop")
    node.query(
        "INSERT INTO test_merge_canceled_by_drop SELECT number, toString(number) FROM numbers(100000000)"
    )
    node.query("SYSTEM START MERGES test_merge_canceled_by_drop")

    wait_for_merges(node, "test_merge_canceled_by_drop")
    check_no_objects_after_drop(
        cluster, table_name="test_merge_canceled_by_drop", node_name=node_name
    )


def cancel_paused_merge(node, table, query, pause_failpoint):
    """Run `query` (DROP or DETACH) while the table's merge is paused at `pause_failpoint`,
    so the merge is flagged for deletion and cancelled when it resumes."""
    node.query(f"SYSTEM WAIT FAILPOINT {pause_failpoint} PAUSE")
    assert node.query(f"SELECT count() FROM system.merges WHERE table = '{table}'") == "1\n"
    node.query("SYSTEM ENABLE FAILPOINT merge_tree_background_task_marked_for_deletion")
    request = node.get_query_request(query)
    node.query("SYSTEM WAIT FAILPOINT merge_tree_background_task_marked_for_deletion PAUSE")
    node.query(f"SYSTEM DISABLE FAILPOINT {pause_failpoint}")
    node.query("SYSTEM DISABLE FAILPOINT merge_tree_background_task_marked_for_deletion")
    request.get_answer()


def run_merge_paused_at(node, table, pause_failpoint, query):
    node.query(f"SYSTEM STOP MERGES {table}")
    for i in range(6):
        node.query(
            f"INSERT INTO {table} (dt, id, data) SELECT toDate('2020-01-03'), number, toString(number) FROM numbers({i * 10000}, 10000)"
        )
    try:
        # Only this table's merge may reach the pause.
        node.query("SYSTEM STOP MERGES")
        node.query(f"SYSTEM ENABLE FAILPOINT {pause_failpoint}")
        node.query(f"SYSTEM START MERGES {table}")
        cancel_paused_merge(node, table, query, pause_failpoint)
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {pause_failpoint}")
        node.query("SYSTEM DISABLE FAILPOINT merge_tree_background_task_marked_for_deletion")
        node.query("SYSTEM START MERGES")


@pytest.mark.parametrize("node_name", ["node"])
def test_merge_canceled_after_part_handoff(cluster, node_name):
    node = cluster.instances[node_name]
    create_table(node, "s3_test")
    run_merge_paused_at(
        node, "s3_test", "merge_mutate_task_pause_after_part_handoff", "DETACH TABLE s3_test"
    )

    node.query("ATTACH TABLE s3_test")
    assert node.query("SELECT count(), sum(id) FROM s3_test") == "60000\t1799970000\n"
    node.query("OPTIMIZE TABLE s3_test FINAL")
    check_no_objects_after_drop(cluster, node_name=node_name)


@pytest.mark.parametrize("node_name", ["node"])
def test_vertical_merge_with_projection_canceled_by_drop(cluster, node_name):
    node = cluster.instances[node_name]
    node.query("DROP TABLE IF EXISTS s3_test SYNC")
    node.query(
        "CREATE TABLE s3_test (dt Date, id Int64, data String, a String DEFAULT data, b String DEFAULT data,"
        " PROJECTION p (SELECT id, data ORDER BY data))"
        " ENGINE=MergeTree ORDER BY id"
        " SETTINGS storage_policy='s3', min_bytes_for_wide_part=0, enable_vertical_merge_algorithm=1,"
        " vertical_merge_algorithm_min_rows_to_activate=1, vertical_merge_algorithm_min_columns_to_activate=1"
    )
    run_merge_paused_at(
        node, "s3_test", "merge_task_projection_stage_pause", "DROP TABLE s3_test SYNC"
    )
    wait_for_delete_s3_objects(cluster, 0)


@pytest.mark.parametrize("node_name", ["node"])
def test_merge_with_text_index_canceled_by_drop(cluster, node_name):
    node = cluster.instances[node_name]
    node.query("DROP TABLE IF EXISTS s3_test SYNC")
    node.query(
        "CREATE TABLE s3_test (dt Date, id Int64, data String,"
        " INDEX t data TYPE text(tokenizer = splitByNonAlpha),"
        " PROJECTION p (SELECT id, data ORDER BY data))"
        " ENGINE=ReplacingMergeTree ORDER BY id"
        " SETTINGS storage_policy='s3', min_bytes_for_wide_part=0, deduplicate_merge_projection_mode='rebuild'"
    )
    run_merge_paused_at(
        node, "s3_test", "merge_task_projection_stage_pause", "DROP TABLE s3_test SYNC"
    )
    wait_for_delete_s3_objects(cluster, 0)


@pytest.mark.parametrize("node_name", ["node"])
def test_optimize_canceled_by_stop_merges(cluster, node_name):
    node = cluster.instances[node_name]
    node.query("DROP TABLE IF EXISTS s3_test SYNC")
    node.query(
        "CREATE TABLE s3_test (dt Date, id Int64, data String, a String DEFAULT data, b String DEFAULT data,"
        " PROJECTION p (SELECT id, data ORDER BY data))"
        " ENGINE=MergeTree ORDER BY id"
        " SETTINGS storage_policy='s3', min_bytes_for_wide_part=0, enable_vertical_merge_algorithm=1,"
        " vertical_merge_algorithm_min_rows_to_activate=1, vertical_merge_algorithm_min_columns_to_activate=1"
    )
    # One part: no background merge selects it, only OPTIMIZE ... FINAL does.
    node.query(
        "INSERT INTO s3_test (dt, id, data) SELECT toDate('2020-01-03'), number, toString(number) FROM numbers(60000)"
    )
    try:
        # Only this table's merge may reach the pause.
        node.query("SYSTEM STOP MERGES")
        node.query("SYSTEM START MERGES s3_test")
        node.query("SYSTEM ENABLE FAILPOINT merge_task_projection_stage_pause")
        optimize = node.get_query_request("OPTIMIZE TABLE s3_test FINAL")
        node.query("SYSTEM WAIT FAILPOINT merge_task_projection_stage_pause PAUSE")
        node.query("SYSTEM STOP MERGES s3_test")
        node.query("SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause")
        _, error = optimize.get_answer_and_error()
        assert "Cancelled merging parts" in error, error
    finally:
        node.query("SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause")
        node.query("SYSTEM START MERGES")
    assert node.query("SELECT count(), sum(id) FROM s3_test") == "60000\t1799970000\n"
    check_no_objects_after_drop(cluster, node_name=node_name)


@pytest.mark.parametrize("storage_policy", ["broken_s3_always_multi_part", "broken_s3"])
@pytest.mark.parametrize("node_name", ["node"])
def test_merge_canceled_by_s3_errors(cluster, broken_s3, node_name, storage_policy):
    node = cluster.instances[node_name]
    node.query("DROP TABLE IF EXISTS test_merge_canceled_by_s3_errors NO DELAY")
    node.query(
        "CREATE TABLE test_merge_canceled_by_s3_errors "
        " (key UInt32, value String)"
        " Engine=MergeTree() "
        " ORDER BY value "
        f" SETTINGS storage_policy='{storage_policy}'"
    )
    node.query("SYSTEM STOP MERGES test_merge_canceled_by_s3_errors")
    node.query(
        "INSERT INTO test_merge_canceled_by_s3_errors SELECT number, toString(number) FROM numbers(10000)"
    )
    node.query(
        "INSERT INTO test_merge_canceled_by_s3_errors SELECT 2*number, toString(number) FROM numbers(10000)"
    )

    rows_count = node.query("SELECT count(key) FROM test_merge_canceled_by_s3_errors")
    assert int(rows_count) == 20000, rows_count

    broken_s3.setup_at_object_upload()
    broken_s3.setup_fake_multpartuploads()
    broken_s3.setup_at_part_upload()

    node.query("SYSTEM START MERGES test_merge_canceled_by_s3_errors")

    error = node.query_and_get_error(
        "OPTIMIZE TABLE test_merge_canceled_by_s3_errors FINAL",
    )
    assert "ExpectedError Message: mock s3 injected unretryable error" in error, error

    table_uuid = node.query(
        "SELECT uuid FROM system.tables WHERE database = 'default' AND name = 'test_merge_canceled_by_s3_errors' LIMIT 1"
    ).strip()

    node.query("SYSTEM FLUSH LOGS")
    error_count_in_blob_log = node.query(
        f"SELECT count() FROM system.blob_storage_log WHERE query_id like '{table_uuid}::%' AND error like '%mock s3 injected unretryable error%'"
    ).strip()
    assert int(error_count_in_blob_log) > 0, node.query(
        f"SELECT * FROM system.blob_storage_log WHERE query_id like '{table_uuid}::%' FORMAT PrettyCompactMonoBlock"
    )

    check_no_objects_after_drop(
        cluster, table_name="test_merge_canceled_by_s3_errors", node_name=node_name
    )


@pytest.mark.parametrize("node_name", ["node"])
def test_merge_canceled_by_s3_errors_when_move(cluster, broken_s3, node_name):
    node = cluster.instances[node_name]
    settings = {
        "storage_policy": "external_broken_s3",
        "merge_with_ttl_timeout": 1,
    }
    create_table(node, "merge_canceled_by_s3_errors_when_move", **settings)

    node.query("SYSTEM STOP MERGES merge_canceled_by_s3_errors_when_move")
    node.query(
        "INSERT INTO merge_canceled_by_s3_errors_when_move"
        " VALUES {}".format(generate_values("2020-01-03", 1000))
    )
    node.query(
        "INSERT INTO merge_canceled_by_s3_errors_when_move"
        " VALUES {}".format(generate_values("2020-01-03", 1000, -1))
    )

    node.query(
        "ALTER TABLE merge_canceled_by_s3_errors_when_move"
        "    MODIFY TTL"
        "        dt + INTERVAL 1 DAY "
        "        TO VOLUME 'external'",
        settings={"materialize_ttl_after_modify": 0},
    )

    broken_s3.setup_at_object_upload(count=1, after=1)

    node.query("SYSTEM START MERGES merge_canceled_by_s3_errors_when_move")

    node.query("OPTIMIZE TABLE merge_canceled_by_s3_errors_when_move FINAL")

    node.wait_for_log_line("ExpectedError Message: mock s3 injected unretryable error")

    count = node.query("SELECT count() FROM merge_canceled_by_s3_errors_when_move")
    assert int(count) == 2000, count

    check_no_objects_after_drop(
        cluster, table_name="merge_canceled_by_s3_errors_when_move", node_name=node_name
    )


@pytest.mark.parametrize("node_name", ["node"])
@pytest.mark.parametrize(
    "in_flight_memory", [(10, 245918115), (5, 156786752), (1, 106426187)]
)
def test_s3_engine_heavy_write_check_mem(
    cluster, broken_s3, node_name, in_flight_memory
):
    pytest.skip(
        "Disabled, will be fixed after https://github.com/ClickHouse/ClickHouse/issues/51152"
    )

    in_flight = in_flight_memory[0]
    memory = in_flight_memory[1]

    node = cluster.instances[node_name]

    # it's bad idea to test something related to memory with sanitizers
    if node.is_built_with_sanitizer():
        pytest.skip("Disabled for sanitizers")

    node.query("DROP TABLE IF EXISTS s3_test SYNC")
    node.query(
        "CREATE TABLE s3_test"
        " ("
        "   key UInt32, value String"
        " )"
        " ENGINE S3('http://resolver:8085/root/data/test-upload.csv', 'minio', '{minio_secret_key}', 'CSV')",
    )

    broken_s3.setup_fake_multpartuploads()
    slow_responses = 10
    slow_timeout = 15
    broken_s3.setup_slow_answers(
        10 * 1024 * 1024, timeout=slow_timeout, count=slow_responses
    )

    query_id = f"INSERT_INTO_S3_ENGINE_QUERY_ID_{in_flight}"
    node.query(
        "INSERT INTO s3_test SELECT number, toString(number) FROM numbers(50000000)"
        f" SETTINGS "
        f" max_memory_usage={2*memory}"
        ", max_threads=1, optimize_trivial_insert_select=1"  # ParallelFormattingOutputFormat consumption depends on it
        f", s3_max_inflight_parts_for_one_file={in_flight}",
        query_id=query_id,
    )

    node.query("SYSTEM FLUSH LOGS")

    memory_usage, wait_inflight = node.query(
        "SELECT memory_usage, ProfileEvents['WriteBufferFromS3WaitInflightLimitMicroseconds']"
        " FROM system.query_log"
        f" WHERE query_id='{query_id}'"
        "   AND type!='QueryStart'"
    ).split()

    assert int(memory_usage) < 1.2 * memory
    assert int(memory_usage) > 0.8 * memory

    # The more in_flight value is the less time CH waits.
    assert int(wait_inflight) / 1000 / 1000 > slow_responses * slow_timeout / in_flight

    check_no_objects_after_drop(cluster, node_name=node_name)


@pytest.mark.parametrize("node_name", ["node"])
def test_s3_disk_heavy_write_check_mem(cluster, broken_s3, node_name):
    memory = 2279055040

    node = cluster.instances[node_name]
    node.query("DROP TABLE IF EXISTS s3_test SYNC")
    node.query(
        "CREATE TABLE s3_test"
        " ("
        "   key UInt32, value String"
        " )"
        " ENGINE=MergeTree()"
        " ORDER BY key"
        " SETTINGS"
        " storage_policy='broken_s3'",
    )

    uuid = node.query("SELECT uuid FROM system.tables WHERE name='s3_test'").strip()

    node.query("SYSTEM STOP MERGES s3_test")

    broken_s3.setup_fake_multpartuploads()
    broken_s3.setup_slow_answers(10 * 1024 * 1024, timeout=10, count=50)

    query_id = f"INSERT_INTO_S3_DISK_QUERY_ID_{uuid}"
    node.query(
        "INSERT INTO s3_test SELECT number, toString(number) FROM numbers(50000000)"
        f" SETTINGS max_memory_usage={2*memory}"
        ", max_insert_block_size=50000000"
        ", min_insert_block_size_rows=50000000"
        ", min_insert_block_size_bytes=1000000000000"
        ", optimize_trivial_insert_select=1",
        query_id=query_id,
    )

    node.query("SYSTEM FLUSH LOGS")

    result = node.query(
        "SELECT memory_usage"
        " FROM system.query_log"
        f" WHERE query_id='{query_id}'"
        "   AND type!='QueryStart'"
    )

    assert int(result) < 1.2 * memory
    assert int(result) > 0.8 * memory

    check_no_objects_after_drop(cluster, node_name=node_name)


@pytest.mark.parametrize("node_name", ["node"])
def test_metadata_path_works_correctly(cluster, node_name):
    node = cluster.instances[node_name]
    table = "s3_test_metadata_path"
    create_table(node, table)

    response = node.query(f"SELECT data_paths FROM system.tables WHERE name='{table}'")
    data_paths = ast.literal_eval(response)
    assert len(data_paths) >= 1, list

    # Verifies that trailing slash is added correctly: https://github.com/ClickHouse/ClickHouse/issues/80647
    found = False
    for path in data_paths:
        found = found or "/custom_path/" in path
    assert found, data_paths
    node.query(f"DROP TABLE IF EXISTS {table}")


def test_no_object_storage_read_when_evicting_index_marks(cluster):
    # A part whose skip indices are bundled into `skp_idx.packed` must not make mark-cache
    # eviction ask the object storage what the part holds: eviction runs from the part
    # destructor and only needs key strings. When the blob is gone but its metadata entry
    # survives, that read raises `Code: 499` and the exception escapes into
    # `IMergeTreeDataPart::removeIfNeeded`'s catch, which logs it at `<Error>` level.
    node = cluster.instances["node"]
    table = "s3_index_mark_eviction"

    node.query(f"DROP TABLE IF EXISTS {table} SYNC")
    # `columns_and_secondary_indices_sizes_lazy_calculation = 0` is load-bearing: it makes
    # loading the part probe the archive, so the part is detached as broken and destroyed and
    # the eviction path under test runs. Without it the only probe is the one under
    # `#ifndef NDEBUG` in `loadRowsCount`, so on a release or sanitizer build the part loads fine
    # and both assertions below read 0 whether the fix is present or not.
    node.query(
        f"""
        CREATE TABLE {table} (k UInt64, v UInt64, INDEX mm v TYPE minmax GRANULARITY 1)
        ENGINE = MergeTree ORDER BY k
        SETTINGS storage_policy = 's3', packed_skip_index_max_bytes = 1048576,
                 index_granularity = 8, min_bytes_for_wide_part = 0,
                 columns_and_secondary_indices_sizes_lazy_calculation = 0
        """
    )
    node.query(f"INSERT INTO {table} SELECT number, number * 7 FROM numbers(64)")

    uuid = node.query(
        f"SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '{table}'"
    ).strip()
    assert uuid

    # Several disks in this module share the same MinIO endpoint, so the same blob is
    # reported once per disk -- select the one this table's policy actually writes to.
    rows = node.query(
        f"""
        SELECT DISTINCT disk_name, remote_path FROM system.remote_data_paths
        WHERE local_path LIKE '%{uuid}%' AND local_path LIKE '%skp_idx.packed%'
        ORDER BY ALL
        """
    ).strip()
    packed_paths = sorted(
        {line.split("\t")[1] for line in rows.splitlines() if line.strip()}
    )
    # An empty selector would make the whole test vacuously green: the index has to be
    # packed for the archive probe to exist at all.
    assert len(packed_paths) == 1, rows

    # Delete the archive OBJECT and keep its metadata entry, so the packed probe's
    # metadata-only `existsFile` re-check still answers "present" and rethrows the 404.
    for path in packed_paths:
        assert cluster.minio_client.stat_object(cluster.minio_bucket, path).size > 0
        cluster.minio_client.remove_object(cluster.minio_bucket, path)
        with pytest.raises(Exception) as exc_info:
            cluster.minio_client.stat_object(cluster.minio_bucket, path)
        assert "code: NoSuchKey" in str(exc_info.value)

    node.query("SYSTEM DROP FILESYSTEM CACHE")
    node.query("SYSTEM DROP MARK CACHE")
    node.query(f"DETACH TABLE {table}")

    # The archive reader is seeded by the writer, so it must be unseeded before the probe
    # can run -- hence the `DETACH`/`ATTACH`. Ordering is load-bearing: deleting the object
    # after the reattach leaves the probe resolved and reproduces nothing.
    # Anchor the log window here: the failing eviction happens while `ATTACH` loads the
    # (now broken) part and destroys it, i.e. BEFORE the `DROP` below.
    log_anchor = node.count_log_lines()

    node.query(f"ATTACH TABLE {table}")
    node.query(f"DROP TABLE {table} SYNC")

    window = node.exec_in_container(
        [
            "bash",
            "-c",
            f"tail -n +{log_anchor + 1} /var/log/clickhouse-server/clickhouse-server.log"
            " > /tmp/index_mark_eviction_window.log; wc -l < /tmp/index_mark_eviction_window.log",
        ]
    )
    assert int(window.strip()) > 0, window

    def count_in_window(pattern):
        return int(
            node.exec_in_container(
                [
                    "bash",
                    "-c",
                    f'grep -a "{pattern}" /tmp/index_mark_eviction_window.log | wc -l',
                ]
            ).strip()
        )

    # Positive control: the part-LOAD path legitimately reads `skp_idx.packed` and is
    # unaffected by eviction, so it reports the missing key in both directions. Without
    # this a fixture that silently failed to delete the blob would pass.
    assert count_in_window("Code: 499") > 0

    # The finding: no `Code: 499` may escape part destruction. Keying on the `removeIfNeeded`
    # frame rather than the error code is required -- a bare count is non-zero either way.
    assert (
        int(
            node.exec_in_container(
                [
                    "bash",
                    "-c",
                    'grep -a "removeIfNeeded" /tmp/index_mark_eviction_window.log'
                    ' | grep -a -c "Code: 499" || true',
                ]
            ).strip()
        )
        == 0
    )


def test_data_lake_named_custom_disk_remote_host_filter(cluster):
    node = cluster.instances["node"]
    named_disk = (
        "disk(name = 'old_s3', type = 's3', endpoint = 'http://minio1:9001/root/data/old_s3/', "
        f"access_key_id = 'minio', secret_access_key = '{minio_secret_key}')"
    )
    node.query(
        f"CREATE TABLE t_old_s3 (x UInt32) ENGINE = MergeTree ORDER BY x SETTINGS disk = {named_disk}"
    )
    node.query("INSERT INTO t_old_s3 VALUES (1)")

    queries = [
        "CREATE TABLE t_lake_disk (x Int64) ENGINE = Iceberg(path = 'lake_disk', format = Parquet) "
        "SETTINGS disk = '{}'",
        "SELECT * FROM icebergS3('lake_disk', 'Parquet', 'x Int64', SETTINGS disk = '{}')",
    ]

    with ConfigManager() as cm:
        cm.add_main_config(node, "configs/remote_url_allow_hosts.xml")

        for query in queries:
            # `allowed_disks_for_table_engines` allows the name of a custom disk built before the list was tightened.
            error = node.query_and_get_error(query.format("old_s3"))
            assert "UNACCEPTABLE_URL" in error, error

            # A disk from the server config is exempt. The path holds no table, so the query fails later.
            _, error = node.query_and_get_answer_with_error(query.format("s3"))
            assert "UNACCEPTABLE_URL" not in error, error

    node.query("DROP TABLE IF EXISTS t_lake_disk SYNC")
    node.query("DROP TABLE t_old_s3 SYNC")
