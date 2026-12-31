import logging

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import minio_secret_key
from helpers.blobs import wait_blobs_count_synchronization
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)


def list_object_names(minio, prefix):
    return {
        obj.object_name
        for obj in minio.list_objects(cluster.minio_bucket, prefix, recursive=True)
    }


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.add_instance(
            "node1",
            main_configs=[
                "configs/config.d/storage_configuration.xml",
                # The substitutions file for `include` in the definitions of dynamic disks.
                "configs/config.d/include_from_path.xml",
                "configs/config.d/include_from.xml",
                "configs/config.d/remote_servers.xml",
            ],
            with_zookeeper=True,
            stay_alive=True,
            with_minio=True,
            macros={"replica": "node1", "shard": "shard1"},
        )
        cluster.add_instance(
            "node2",
            main_configs=[
                "configs/config.d/storage_configuration.xml",
                "configs/config.d/include_from_path.xml",
                "configs/config.d/include_from.xml",
                "configs/config.d/remote_servers.xml",
            ],
            with_zookeeper=True,
            stay_alive=True,
            with_minio=True,
            macros={"replica": "node2", "shard": "shard1"},
        )
        cluster.add_instance(
            "node3",
            main_configs=[
                "configs/config.d/storage_configuration.xml",
                "configs/config.d/remote_servers.xml",
                "configs/config.d/mergetree_settings.xml",
            ],
            stay_alive=True,
            with_minio=True,
        )

        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def test_merge_tree_disk_setting(start_cluster):
    TABLE_NAME = "test_merge_tree_disk_setting"
    node1 = cluster.instances["node1"]
    minio = cluster.minio_client

    # Cleanup from any previous failed run
    node1.query(f"DROP TABLE IF EXISTS {TABLE_NAME} SYNC")
    node1.query(f"DROP TABLE IF EXISTS {TABLE_NAME}_2 SYNC")

    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data2")

    try:
        node1.query(
            f"""
            CREATE TABLE {TABLE_NAME} (a Int32)
            ENGINE = MergeTree()
            ORDER BY tuple()
            SETTINGS disk = 's3';
        """
        )

        objects = list_object_names(minio, "data/")

        node1.query(f"INSERT INTO {TABLE_NAME} SELECT number FROM numbers(100)")
        assert int(node1.query(f"SELECT count() FROM {TABLE_NAME}")) == 100
        assert list_object_names(minio, "data/") - objects

        node1.query(
            f"""
            CREATE TABLE {TABLE_NAME}_2 (a Int32)
            ENGINE = MergeTree()
            ORDER BY tuple()
            SETTINGS disk = 's3';
        """
        )

        node1.query(f"INSERT INTO {TABLE_NAME}_2 SELECT number FROM numbers(100)")
        assert int(node1.query(f"SELECT count() FROM {TABLE_NAME}_2")) == 100

        assert (
            "__s3"
            in node1.query(
                f"SELECT storage_policy FROM system.tables WHERE name = '{TABLE_NAME}'"
            ).strip()
        )
        assert (
            "__s3"
            in node1.query(
                f"SELECT storage_policy FROM system.tables WHERE name = '{TABLE_NAME}_2'"
            ).strip()
        )

        node1.query("SYSTEM RELOAD CONFIG")
        assert not node1.contains_in_log(
            "An error has occurred while reloading storage policies, storage policies were not applied"
        )
        assert (
            "['s3']"
            in node1.query(
                "SELECT disks FROM system.storage_policies WHERE policy_name = '__s3'"
            ).strip()
        )

        node1.restart_clickhouse()

        assert (
            "_s3"
            in node1.query(
                f"SELECT storage_policy FROM system.tables WHERE name = '{TABLE_NAME}'"
            ).strip()
        )
        assert (
            "['s3']"
            in node1.query(
                "SELECT disks FROM system.storage_policies WHERE policy_name = '__s3'"
            ).strip()
        )
        assert int(node1.query(f"SELECT count() FROM {TABLE_NAME}")) == 100
    finally:
        node1.query(f"DROP TABLE IF EXISTS {TABLE_NAME} SYNC")
        node1.query(f"DROP TABLE IF EXISTS {TABLE_NAME}_2 SYNC")

    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data2")


def test_merge_tree_custom_disk_setting(start_cluster):
    TABLE_NAME = "test_merge_tree_custom_disk_setting"
    node1 = cluster.instances["node1"]
    node2 = cluster.instances["node2"]
    minio = cluster.minio_client

    # Cleanup from any previous failed run
    node1.query(f"DROP TABLE IF EXISTS {TABLE_NAME} SYNC")
    node1.query(f"DROP TABLE IF EXISTS {TABLE_NAME}_2 SYNC")
    node1.query(f"DROP TABLE IF EXISTS {TABLE_NAME}_3 SYNC")
    node1.query(f"DROP TABLE IF EXISTS {TABLE_NAME}_4 SYNC")
    node2.query(f"DROP TABLE IF EXISTS {TABLE_NAME}_4 SYNC")

    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data2")

    try:
        node1.query(
            f"""
            CREATE TABLE {TABLE_NAME} (a Int32)
            ENGINE = MergeTree()
            ORDER BY tuple()
            SETTINGS
                disk = disk(
                    type=s3,
                    endpoint='http://minio1:9001/root/data/',
                    access_key_id='minio',
                    secret_access_key='{minio_secret_key}');
        """
        )

        # Check that data was indeed created on s3 with the needed path in s3.
        # The names of the objects are compared, and not their number: blobs are removed asynchronously
        # (`disk_transaction_wait_for_blob_removal` is disabled in the tests), so the file of the access check
        # of the new disk can disappear between the two listings, and a part in the packed storage is one object.

        objects = list_object_names(minio, "data/")

        node1.query(f"INSERT INTO {TABLE_NAME} SELECT number FROM numbers(100)")
        assert int(node1.query(f"SELECT count() FROM {TABLE_NAME}")) == 100
        assert list_object_names(minio, "data/") - objects

        # Check that data for the second table was created on the same disk on the same path

        node1.query(
            f"""
            CREATE TABLE {TABLE_NAME}_2 (a Int32)
            ENGINE = MergeTree()
            ORDER BY tuple()
            SETTINGS
                disk = disk(
                    type=s3,
                    endpoint='http://minio1:9001/root/data/',
                    access_key_id='minio',
                    secret_access_key='{minio_secret_key}');
        """
        )

        objects = list_object_names(minio, "data/")
        node1.query(f"INSERT INTO {TABLE_NAME}_2 SELECT number FROM numbers(100)")
        assert int(node1.query(f"SELECT count() FROM {TABLE_NAME}_2")) == 100
        assert list_object_names(minio, "data/") - objects

        # Check that data for a disk with a different path was created on the different path

        node1.query(
            f"""
            CREATE TABLE {TABLE_NAME}_3 (a Int32)
            ENGINE = MergeTree()
            ORDER BY tuple()
            SETTINGS
                disk = disk(
                    type=s3,
                    endpoint='http://minio1:9001/root/data2/',
                    access_key_id='minio',
                    secret_access_key='{minio_secret_key}');
        """
        )

        for disk in node1.query(
            f"SELECT DISTINCT disk_name FROM system.parts WHERE table IN ('{TABLE_NAME}', '{TABLE_NAME}_2')"
        ).split():
            node1.query(f"SYSTEM WAIT BLOBS CLEANUP '{disk}'")

        list1 = list(minio.list_objects(cluster.minio_bucket, "data/", recursive=True))
        count1 = len(list1)

        node1.query(f"INSERT INTO {TABLE_NAME}_3 SELECT number FROM numbers(100)")
        assert int(node1.query(f"SELECT count() FROM {TABLE_NAME}_3")) == 100

        list2 = list(minio.list_objects(cluster.minio_bucket, "data/", recursive=True))
        count2 = len(list2)

        if count1 != count2:
            logging.info(f"list1: {list1}")
            logging.info(f"list2: {list2}")

        assert count1 == count2
        assert (
            len(list(minio.list_objects(cluster.minio_bucket, "data2/", recursive=True)))
            > 0
        )

        # check DETACH ATTACH

        node1.query(f"DETACH TABLE {TABLE_NAME}")
        node1.query(f"ATTACH TABLE {TABLE_NAME}")

        node1.query(f"INSERT INTO {TABLE_NAME} SELECT number FROM numbers(100)")
        assert int(node1.query(f"SELECT count() FROM {TABLE_NAME}")) == 200

        # check after server restart the same disk path is used with the same metadata

        node1.restart_clickhouse()

        node1.query(f"INSERT INTO {TABLE_NAME} SELECT number FROM numbers(100)")
        assert int(node1.query(f"SELECT count() FROM {TABLE_NAME}")) == 300

        # check reload config does not wipe custom disk

        node1.query("SYSTEM RELOAD CONFIG")
        assert not node1.contains_in_log(
            "disappeared from configuration, this change will be applied after restart of ClickHouse"
        )
        assert int(node1.query(f"SELECT count() FROM {TABLE_NAME}")) == 300

        # check replicated merge tree on cluster

        replica = "{replica}"
        node1.query(
            f"""
            CREATE TABLE {TABLE_NAME}_4 ON CLUSTER 'cluster' (a Int32)
            ENGINE=ReplicatedMergeTree('/clickhouse/tables/tbl/', '{replica}')
            ORDER BY tuple()
            SETTINGS
                disk = disk(
                    name='test_name',
                    type=s3,
                    endpoint='http://minio1:9001/root/data2/',
                    access_key_id='minio',
                    secret_access_key='{minio_secret_key}');
        """
        )

        expected = """
            SETTINGS disk = disk(name = \\'test_name\\', type = s3, endpoint = \\'[HIDDEN]\\', access_key_id = \\'[HIDDEN]\\', secret_access_key = \\'[HIDDEN]\\'), index_granularity = 8192
        """

        assert expected.strip() in node1.query(f"SHOW CREATE TABLE {TABLE_NAME}_4").strip()
        assert expected.strip() in node2.query(f"SHOW CREATE TABLE {TABLE_NAME}_4").strip()

        node1.restart_clickhouse()
        node2.restart_clickhouse()

        assert expected.strip() in node1.query(f"SHOW CREATE TABLE {TABLE_NAME}_4").strip()
        assert expected.strip() in node2.query(f"SHOW CREATE TABLE {TABLE_NAME}_4").strip()

        # check that disk names are the same for all replicas

        policy1 = node1.query(
            f"SELECT storage_policy FROM system.tables WHERE name = '{TABLE_NAME}_4'"
        ).strip()

        policy2 = node2.query(
            f"SELECT storage_policy FROM system.tables WHERE name = '{TABLE_NAME}_4'"
        ).strip()

        assert policy1 == policy2
        assert (
            node1.query(
                f"SELECT disks FROM system.storage_policies WHERE policy_name = '{policy1}'"
            ).strip()
            == node2.query(
                f"SELECT disks FROM system.storage_policies WHERE policy_name = '{policy2}'"
            ).strip()
        )
    finally:
        node1.query(f"DROP TABLE IF EXISTS {TABLE_NAME} SYNC")
        node1.query(f"DROP TABLE IF EXISTS {TABLE_NAME}_2 SYNC")
        node1.query(f"DROP TABLE IF EXISTS {TABLE_NAME}_3 SYNC")
        node1.query(f"DROP TABLE IF EXISTS {TABLE_NAME}_4 SYNC")
        node2.query(f"DROP TABLE IF EXISTS {TABLE_NAME}_4 SYNC")

    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data2")


def test_merge_tree_nested_custom_disk_setting(start_cluster):
    TABLE_NAME = "test_merge_tree_nested_custom_disk_setting"
    node = cluster.instances["node1"]
    minio = cluster.minio_client

    # Cleanup from any previous failed run
    node.query(f"DROP TABLE IF EXISTS {TABLE_NAME} SYNC")

    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data2")

    node.query(
        f"""
        CREATE TABLE {TABLE_NAME} (a Int32)
        ENGINE = MergeTree() order by tuple()
        SETTINGS disk = disk(
                type=cache,
                max_size='1Gi',
                path='/var/lib/clickhouse/custom_disk_cache/',
                disk=disk(
                    type=s3,
                    endpoint='http://minio1:9001/root/data/',
                    access_key_id='minio',
                    secret_access_key='{minio_secret_key}'));
    """
    )

    node.query(f"INSERT INTO {TABLE_NAME} SELECT number FROM numbers(100)")
    node.query("SYSTEM CLEAR FILESYSTEM CACHE")

    # Check cache is filled
    assert 0 == int(node.query("SELECT count() FROM system.filesystem_cache"))
    assert 100 == int(node.query(f"SELECT count() FROM {TABLE_NAME}"))
    node.query(f"SELECT * FROM {TABLE_NAME}")
    assert 0 < int(node.query("SELECT count() FROM system.filesystem_cache"))

    # Check s3 is filled
    assert (
        len(list(minio.list_objects(cluster.minio_bucket, "data/", recursive=True))) > 0
    )

    node.restart_clickhouse()

    assert 100 == int(node.query(f"SELECT count() FROM {TABLE_NAME}"))

    expected = """
        SETTINGS disk = disk(type = cache, max_size = \\'[HIDDEN]\\', path = \\'[HIDDEN]\\', disk = disk(type = s3, endpoint = \\'[HIDDEN]\\'
    """
    assert expected.strip() in node.query(f"SHOW CREATE TABLE {TABLE_NAME}").strip()
    node.query(f"DROP TABLE {TABLE_NAME} SYNC")

    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data2")


def test_merge_tree_setting_override(start_cluster):
    TABLE_NAME = "test_merge_tree_setting_override"
    node = cluster.instances["node3"]
    minio = cluster.minio_client

    # Cleanup from any previous failed run
    node.query(f"DROP TABLE IF EXISTS {TABLE_NAME} SYNC")

    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data2")

    assert (
        "MergeTree settings `storage_policy` and `disk` cannot be specified at the same time"
        in node.query_and_get_error(
            f"""
        CREATE TABLE {TABLE_NAME} (a Int32)
        ENGINE = MergeTree()
        ORDER BY tuple()
        SETTINGS disk = 's3', storage_policy = 's3';
    """
        )
    )

    assert (
        "MergeTree settings `storage_policy` and `disk` cannot be specified at the same time"
        in node.query_and_get_error(
            f"""
        CREATE TABLE {TABLE_NAME} (a Int32)
        ENGINE = MergeTree()
        ORDER BY tuple()
        SETTINGS storage_policy = 's3';
        ALTER TABLE {TABLE_NAME} MODIFY SETTING disk = 's3';
    """
        )
    )

    node.query(f"DROP TABLE {TABLE_NAME} SYNC")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data2")

    assert (
        "MergeTree settings `storage_policy` and `disk` cannot be specified at the same time"
        in node.query_and_get_error(
            f"""
        CREATE TABLE {TABLE_NAME} (a Int32)
        ENGINE = MergeTree()
        ORDER BY tuple()
        SETTINGS disk = 's3';
        ALTER TABLE {TABLE_NAME} MODIFY SETTING storage_policy = 's3';
    """
        )
    )

    node.query(f"DROP TABLE {TABLE_NAME} SYNC")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data2")

    assert (
        "New storage policy `local` shall contain volumes of the old storage policy `s3`"
        in node.query_and_get_error(
            f"""
        CREATE TABLE {TABLE_NAME} (a Int32)
        ENGINE = MergeTree()
        ORDER BY tuple()
        SETTINGS storage_policy = 's3';
        ALTER TABLE {TABLE_NAME} MODIFY SETTING storage_policy = 'local';
    """
        )
    )

    node.query(f"DROP TABLE {TABLE_NAME} SYNC")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data2")

    # Using default policy so storage_policy and disk are not set at the same time
    assert (
        "New storage policy `__disk_local` shall contain disks of the old storage policy `hybrid`"
        in node.query_and_get_error(
            f"""
        CREATE TABLE {TABLE_NAME} (a Int32)
        ENGINE = MergeTree()
        ORDER BY tuple();
        ALTER TABLE {TABLE_NAME} MODIFY SETTING disk = 'disk_local';
    """
        )
    )

    node.query(f"DROP TABLE {TABLE_NAME} SYNC")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data2")

    assert "Unknown storage policy" in node.query_and_get_error(
        f"""
        CREATE TABLE {TABLE_NAME} (a Int32)
        ENGINE = MergeTree()
        ORDER BY tuple()
        SETTINGS storage_policy = 'kek';
    """
    )

    assert "Unknown disk" in node.query_and_get_error(
        f"""
        CREATE TABLE {TABLE_NAME} (a Int32)
        ENGINE = MergeTree()
        ORDER BY tuple()
        SETTINGS disk = 'kek';
    """
    )

    node.query(
        f"""
        CREATE TABLE {TABLE_NAME} (a Int32)
        ENGINE = MergeTree()
        ORDER BY tuple()
        SETTINGS
            disk = disk(
                type=s3,
                endpoint='http://minio1:9001/root/data/',
                access_key_id='minio',
                secret_access_key='{minio_secret_key}');
    """
    )

    node.query(f"INSERT INTO {TABLE_NAME} SELECT number FROM numbers(100)")
    assert int(node.query(f"SELECT count() FROM {TABLE_NAME}")) == 100
    assert (
        len(list(minio.list_objects(cluster.minio_bucket, "data/", recursive=True))) > 0
    )
    node.query(f"DROP TABLE {TABLE_NAME} SYNC")

    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data2")

    node.query(
        f"""
        CREATE TABLE {TABLE_NAME} (a Int32)
        ENGINE = MergeTree()
        ORDER BY tuple()
        SETTINGS disk = 's3'
    """
    )

    minio = cluster.minio_client
    node.query(f"INSERT INTO {TABLE_NAME} SELECT number FROM numbers(100)")
    assert int(node.query(f"SELECT count() FROM {TABLE_NAME}")) == 100
    assert (
        len(list(minio.list_objects(cluster.minio_bucket, "data/", recursive=True))) > 0
    )
    node.query(f"DROP TABLE {TABLE_NAME} SYNC")

    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data2")


def test_merge_tree_custom_disk_include(start_cluster):
    """`include` in the definition of a dynamic disk adds the elements of a section of the substitutions file
    of the server (`include_from`) to the configuration of the disk. It is allowed by `dynamic_disk_allow_include`,
    which is checked for a query but not when the table is loaded at startup.
    """
    node = cluster.instances["node1"]
    minio = cluster.minio_client
    allow_include = {"dynamic_disk_allow_include": 1}
    # An S3 disk with an `include` takes a part of its configuration from the server.
    allow_include_s3 = {
        "dynamic_disk_allow_include": 1,
        "s3_allow_server_credentials_in_user_queries": 1,
    }

    # The keys of the encrypted disk come from the section `disk_encrypted_keys`.
    encrypted_disk = f"""disk(
        type = encrypted,
        disk = disk(
            type = s3,
            endpoint = 'http://minio1:9001/root/data/',
            access_key_id = 'minio',
            secret_access_key = '{minio_secret_key}'),
        path = 'encrypted_test/',
        include = 'disk_encrypted_keys',
        algorithm = 'AES_256_CTR')"""
    # The endpoint of the S3 disk comes from the section `include_endpoint`.
    s3_disk = f"""disk(
        type = s3,
        include = 'include_endpoint',
        access_key_id = 'minio',
        secret_access_key = '{minio_secret_key}')"""

    def create_query(table, disk):
        return f"CREATE TABLE {table} (id Int32, data String) ENGINE = MergeTree ORDER BY id SETTINGS disk = {disk}"

    node.query("DROP TABLE IF EXISTS test_include_encrypted SYNC")
    node.query("DROP TABLE IF EXISTS test_include_s3 SYNC")
    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")

    try:
        # Disabled by default.
        error = node.query_and_get_error(create_query("test_include_encrypted", encrypted_disk))
        assert "ACCESS_DENIED" in error and "dynamic_disk_allow_include" in error, error

        node.query(create_query("test_include_encrypted", encrypted_disk), settings=allow_include)
        node.query("INSERT INTO test_include_encrypted VALUES (1, 'test_data'), (2, 'more_data')")
        assert node.query("SELECT data FROM test_include_encrypted ORDER BY id") == "test_data\nmore_data\n"

        # The section can supply the credentials too, so the disk counts as one that uses the credentials of the server.
        error = node.query_and_get_error(create_query("test_include_s3", s3_disk), settings=allow_include)
        assert "ACCESS_DENIED" in error and "include" in error, error

        objects = list_object_names(minio, "data/")
        node.query(create_query("test_include_s3", s3_disk), settings=allow_include_s3)
        node.query("INSERT INTO test_include_s3 VALUES (1, 'test_data')")
        assert node.query("SELECT data FROM test_include_s3") == "test_data\n"
        # The data is at the endpoint of the section.
        assert list_object_names(minio, "data/") - objects

        # The tables are loaded at startup with the default settings.
        node.restart_clickhouse()
        assert node.query("SELECT data FROM test_include_encrypted ORDER BY id") == "test_data\nmore_data\n"
        assert node.query("SELECT data FROM test_include_s3") == "test_data\n"

        # An `ATTACH` query is checked like a `CREATE` query.
        node.query("DETACH TABLE test_include_encrypted")
        error = node.query_and_get_error("ATTACH TABLE test_include_encrypted")
        assert "ACCESS_DENIED" in error and "dynamic_disk_allow_include" in error, error
        node.query("ATTACH TABLE test_include_encrypted", settings=allow_include)
        assert node.query("SELECT count() FROM test_include_encrypted") == "2\n"
    finally:
        node.query("ATTACH TABLE IF NOT EXISTS test_include_encrypted", settings=allow_include, ignore_error=True)
        node.query("DROP TABLE IF EXISTS test_include_encrypted SYNC")
        node.query("DROP TABLE IF EXISTS test_include_s3 SYNC")

    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")


def test_include_in_recreated_definition(start_cluster):
    """A new replica of a `Replicated` database and `SYSTEM RESTART REPLICA` create a table from its stored definition,
    without the setting `dynamic_disk_allow_include` that its `CREATE` query needed.
    """
    node1 = cluster.instances["node1"]
    node2 = cluster.instances["node2"]
    minio = cluster.minio_client
    db = "test_disk_include_recovery"
    create_database = f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', '{{shard}}', '{{replica}}')"

    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")

    try:
        node1.query(create_database)
        node1.query(
            f"""
            CREATE TABLE {db}.t (x Int32) ENGINE = ReplicatedMergeTree ORDER BY x
            SETTINGS disk = disk(
                type = encrypted,
                disk = disk(
                    type = s3,
                    endpoint = 'http://minio1:9001/root/data/',
                    access_key_id = 'minio',
                    secret_access_key = '{minio_secret_key}'),
                path = 'encrypted_test/',
                include = 'disk_encrypted_keys',
                algorithm = 'AES_256_CTR')
            """,
            settings={"dynamic_disk_allow_include": 1},
        )
        node1.query(f"INSERT INTO {db}.t VALUES (1)")

        node2.query(create_database)
        assert_eq_with_retry(node2, f"SELECT name FROM system.tables WHERE database = '{db}'", "t", retry_count=60)
        node2.query(f"SYSTEM SYNC REPLICA {db}.t")
        assert node2.query(f"SELECT x FROM {db}.t") == "1\n"

        node2.query(f"SYSTEM RESTART REPLICA {db}.t")
        assert node2.query(f"SELECT x FROM {db}.t") == "1\n"
    finally:
        node1.query(f"DROP DATABASE IF EXISTS {db} SYNC")
        node2.query(f"DROP DATABASE IF EXISTS {db} SYNC")

    wait_blobs_count_synchronization(minio, 0, bucket="root", path="data")
