from uuid import uuid4

import pytest

from helpers.cluster import CLICKHOUSE_CI_MIN_TESTED_VERSION, ClickHouseCluster

uuids = []


@pytest.fixture(scope="module")
def cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "node1",
            main_configs=["configs/storage_conf.xml", "configs/no_async_load.xml"],
            with_nginx=True,
        )
        cluster.add_instance(
            "node2",
            main_configs=["configs/storage_conf_web.xml", "configs/no_async_load.xml"],
            with_nginx=True,
            stay_alive=True,
            with_zookeeper=True,
        )
        cluster.add_instance(
            "node3",
            main_configs=["configs/storage_conf_web.xml", "configs/no_async_load.xml"],
            with_nginx=True,
            with_zookeeper=True,
        )

        cluster.add_instance(
            "node4",
            main_configs=["configs/storage_conf.xml", "configs/no_async_load.xml"],
            with_nginx=True,
            stay_alive=True,
            with_installed_binary=True,
            image="clickhouse/clickhouse-server",
            tag=CLICKHOUSE_CI_MIN_TESTED_VERSION,
        )
        cluster.add_instance(
            "node5",
            main_configs=[
                "configs/storage_conf.xml",
                "configs/no_async_load.xml",
                "configs/http_forbid_headers.xml",
            ],
            with_nginx=True,
        )

        cluster.start()

        def create_table_and_upload_data(node, i):
            node.query(
                f"CREATE TABLE data{i} (id Int32) ENGINE = MergeTree() ORDER BY id SETTINGS storage_policy = 'def', min_bytes_for_wide_part=1;"
            )

            node.query("SYSTEM STOP MERGES")

            for _ in range(10):
                node.query(
                    f"INSERT INTO data{i} SELECT number FROM numbers(500000 * {i+1})"
                )
            node.query(f"SELECT * FROM data{i} ORDER BY id")

            metadata_path = node.query(
                f"SELECT data_paths FROM system.tables WHERE name='data{i}'"
            )
            metadata_path = metadata_path[
                metadata_path.find("/") : metadata_path.rfind("/") + 1
            ]
            print(f"Metadata: {metadata_path}")

            node.exec_in_container(
                [
                    "bash",
                    "-c",
                    "/usr/bin/clickhouse static-files-disk-uploader --test-mode --url http://nginx:80/test1 --metadata-path {}".format(
                        metadata_path
                    ),
                ],
                user="root",
            )
            parts = metadata_path.split("/")
            print(f"UUID: {parts[3]}")
            return parts[3]

        node1 = cluster.instances["node1"]

        global uuids
        for i in range(2):
            uuid = create_table_and_upload_data(node1, i)
            uuids.append(uuid)

        node4 = cluster.instances["node4"]

        uuid = create_table_and_upload_data(node4, 2)
        uuids.append(uuid)

        yield cluster

    finally:
        cluster.shutdown()


@pytest.mark.parametrize("node_name", ["node2"])
def test_usage(cluster, node_name):
    node1 = cluster.instances["node1"]
    node4 = cluster.instances["node4"]
    node2 = cluster.instances[node_name]
    global uuids
    assert len(uuids) == 3
    for i in range(3):
        node2.query(
            """
            DROP TABLE IF EXISTS test{};
            CREATE TABLE test{} UUID '{}'
            (id Int32) ENGINE = MergeTree() ORDER BY id
            SETTINGS storage_policy = 'web';
        """.format(
                i, i, uuids[i]
            )
        )

        result = node2.query("SELECT * FROM test{} settings max_threads=20".format(i))

        result = node2.query("SELECT count() FROM test{}".format(i))
        assert int(result) == 5000000 * (i + 1)

        result = node2.query(
            "SELECT id FROM test{} WHERE id % 56 = 3 ORDER BY id".format(i)
        )
        node = node1
        if i == 2:
            node = node4

        assert result == node.query(
            "SELECT id FROM data{} WHERE id % 56 = 3 ORDER BY id".format(i)
        )

        result = node2.query(
            "SELECT id FROM test{} WHERE id > 789999 AND id < 999999 ORDER BY id".format(
                i
            )
        )
        assert result == node.query(
            "SELECT id FROM data{} WHERE id > 789999 AND id < 999999 ORDER BY id".format(
                i
            )
        )

        # to check right handling of paths in disk web
        node2.query("SELECT count() FROM system.remote_data_paths")

        node2.query("DROP TABLE test{} SYNC".format(i))
        print(f"Ok {i}")


def test_incorrect_usage(cluster):
    node2 = cluster.instances["node3"]
    global uuids
    node2.query(
        """
        CREATE TABLE test0 UUID '{}'
        (id Int32) ENGINE = MergeTree() ORDER BY id
        SETTINGS storage_policy = 'web';
    """.format(
            uuids[0]
        )
    )

    result = node2.query("SELECT count() FROM test0")
    assert int(result) == 5000000

    result = node2.query_and_get_error("ALTER TABLE test0 ADD COLUMN col1 Int32 first")
    assert "Table is read-only" in result

    result = node2.query_and_get_error("TRUNCATE TABLE test0")
    assert "Table is read-only" in result

    result = node2.query_and_get_error("OPTIMIZE TABLE test0 FINAL")
    assert "Table is in readonly mode" in result

    node2.query("DROP TABLE test0 SYNC")


@pytest.mark.parametrize("node_name", ["node2"])
def test_cache(cluster, node_name):
    node1 = cluster.instances["node1"]
    node4 = cluster.instances["node4"]
    node2 = cluster.instances[node_name]
    global uuids
    assert len(uuids) == 3
    for i in range(3):
        node2.query(
            """
            CREATE TABLE test{} UUID '{}'
            (id Int32) ENGINE = MergeTree() ORDER BY id
            SETTINGS storage_policy = 'cached_web';
        """.format(
                i, uuids[i]
            )
        )

        result = node2.query(
            """
            SYSTEM CLEAR FILESYSTEM CACHE;
            SELECT count() FROM system.filesystem_cache;
        """
        )
        assert int(result) == 0

        result = node2.query("SELECT * FROM test{} settings max_threads=20".format(i))

        result = node2.query(
            """
            SELECT count() FROM system.filesystem_cache;
        """
        )
        assert int(result) > 0

        result = node2.query("SELECT count() FROM test{}".format(i))
        assert int(result) == 5000000 * (i + 1)

        result = node2.query(
            "SELECT id FROM test{} WHERE id % 56 = 3 ORDER BY id".format(i)
        )

        node = node1
        if i == 2:
            node = node4

        assert result == node.query(
            "SELECT id FROM data{} WHERE id % 56 = 3 ORDER BY id".format(i)
        )

        result = node2.query(
            "SELECT id FROM test{} WHERE id > 789999 AND id < 999999 ORDER BY id".format(
                i
            )
        )
        assert result == node.query(
            "SELECT id FROM data{} WHERE id > 789999 AND id < 999999 ORDER BY id".format(
                i
            )
        )

        node2.query("DROP TABLE test{} SYNC".format(i))
        print(f"Ok {i}")


def test_unavailable_server(cluster):
    """
    Regression test for the case when clickhouse-server simply ignore when
    server is unavailable on start and later will simply return 0 rows for
    SELECT from table on web disk.
    """
    node2 = cluster.instances["node2"]
    global uuids
    node2.query(
        """
        CREATE TABLE test0 UUID '{}'
        (id Int32) ENGINE = MergeTree() ORDER BY id
        SETTINGS storage_policy = 'web';
    """.format(
            uuids[0]
        )
    )
    node2.stop_clickhouse()
    try:
        # NOTE: you cannot use separate disk instead, since MergeTree engine will
        # try to lookup parts on all disks (to look unexpected disks with parts)
        # and fail because of unavailable server.
        node2.exec_in_container(
            [
                "bash",
                "-c",
                "sed -i 's#http://nginx:80/test1/#http://nginx:8080/test1/#' /etc/clickhouse-server/config.d/storage_conf_web.xml",
            ]
        )
        with pytest.raises(Exception):
            # HTTP retries with backup can take awhile
            node2.start_clickhouse(start_wait_sec=120, retry_start=False)
        assert node2.contains_in_log(
            "Caught exception while loading metadata.*Connection refused"
        )
        assert node2.contains_in_log(
            "Failed to make request to 'http://nginx:8080/test1/.*'. "
            "Error: 'Connection refused: .*:8080'. Failed at try 10/10."
        )
    finally:
        node2.exec_in_container(
            [
                "bash",
                "-c",
                "sed -i 's#http://nginx:8080/test1/#http://nginx:80/test1/#' /etc/clickhouse-server/config.d/storage_conf_web.xml",
            ]
        )
        node2.start_clickhouse()
        node2.query("DROP TABLE test0 SYNC")


def test_replicated_database(cluster):
    node1 = cluster.instances["node3"]
    node1.query(
        "CREATE DATABASE rdb ENGINE=Replicated('/test/rdb', 's1', 'r1')",
    )

    global uuids
    node1.query(
        """
        CREATE TABLE rdb.table0 UUID '{}'
        (id Int32) ENGINE = MergeTree() ORDER BY id
        SETTINGS storage_policy = 'web';
    """.format(
            uuids[0]
        ),
        settings={"database_replicated_allow_explicit_uuid": 3},
    )

    node2 = cluster.instances["node2"]
    node2.query(
        "CREATE DATABASE rdb ENGINE=Replicated('/test/rdb', 's1', 'r2')",
    )
    node2.query("SYSTEM SYNC DATABASE REPLICA rdb")

    assert node1.query("SELECT count() FROM rdb.table0") == "5000000\n"
    assert node2.query("SELECT count() FROM rdb.table0") == "5000000\n"

    node1.query("DROP DATABASE rdb SYNC")
    node2.query("DROP DATABASE rdb SYNC")


def test_page_cache(cluster):
    node = cluster.instances["node2"]
    global uuids
    assert len(uuids) == 3
    for i in range(3):
        node.query(
            """
            CREATE TABLE test{} UUID '{}'
            (id Int32) ENGINE = MergeTree() ORDER BY id
            SETTINGS storage_policy = 'web';
        """.format(
                i, uuids[i]
            )
        )

        result1 = node.query(
            f"SELECT sum(cityHash64(*)) FROM test{i} SETTINGS use_page_cache_for_disks_without_file_cache=1 -- test cold cache"
        )
        result2 = node.query(
            f"SELECT sum(cityHash64(*)) FROM test{i} SETTINGS use_page_cache_for_disks_without_file_cache=1 -- test warm cache"
        )
        result3 = node.query(
            f"SELECT sum(cityHash64(*)) FROM test{i} SETTINGS use_page_cache_for_disks_without_file_cache=0 -- test no cache"
        )

        assert result1 == result3
        assert result2 == result3

        node.query("SYSTEM FLUSH LOGS")

        def get_profile_events(query_name):
            text = node.query(
                f"SELECT ProfileEvents.keys, ProfileEvents.values FROM system.query_log ARRAY JOIN ProfileEvents WHERE query LIKE '% -- {query_name}' AND type = 'QueryFinish'"
            )
            res = {}
            for line in text.split("\n"):
                if line == "":
                    continue
                name, value = line.split("\t")
                res[name] = int(value)
            return res

        ev1 = get_profile_events("test cold cache")
        assert ev1.get("PageCacheMisses", 0) > 0
        assert (
            ev1.get("DiskConnectionsCreated", 0) + ev1.get("DiskConnectionsReused", 0)
            > 0
        )

        ev2 = get_profile_events("test warm cache")
        assert ev2.get("PageCacheHits", 0) > 0
        assert ev2.get("PageCacheMisses", 0) == 0
        assert (
            ev2.get("DiskConnectionsCreated", 0) + ev2.get("DiskConnectionsReused", 0)
            == 0
        )

        ev3 = get_profile_events("test no cache")
        assert ev3.get("PageCacheHits", 0) == 0
        assert ev3.get("PageCacheMisses", 0) == 0
        assert (
            ev3.get("DiskConnectionsCreated", 0) + ev3.get("DiskConnectionsReused", 0)
            > 0
        )

        node.query("DROP TABLE test{} SYNC".format(i))
        print(f"Ok {i}")


def test_page_cache_table_with_same_uuid(cluster):
    node1 = cluster.instances["node1"]
    node2 = cluster.instances["node2"]
    uuid = "12345678-abcd-abcd-abcd-12345678ab35"

    def upload(first_id):
        # `CODEC(NONE)` keeps the file sizes equal: the size of a block is a part of its cache key.
        node1.query(
            f"""
            CREATE TABLE data_same_uuid UUID '{uuid}' (id UInt64 CODEC(NONE))
            ENGINE = MergeTree ORDER BY id SETTINGS storage_policy = 'def', min_bytes_for_wide_part = 1;
            INSERT INTO data_same_uuid SELECT number + {first_id} FROM numbers(100);
        """
        )
        node1.exec_in_container(
            [
                "bash",
                "-c",
                "/usr/bin/clickhouse static-files-disk-uploader --test-mode --url http://nginx:80/test1"
                f" --metadata-path /store/{uuid[:3]}/{uuid}/",
            ],
            user="root",
        )
        node1.query("DROP TABLE data_same_uuid SYNC")

    def create():
        node2.query(
            f"""
            CREATE TABLE test_same_uuid UUID '{uuid}' (id UInt64 CODEC(NONE))
            ENGINE = MergeTree ORDER BY id SETTINGS storage_policy = 'web'
        """
        )

    def read(use_page_cache):
        query_id = f"same_uuid_{uuid4()}"
        result = node2.query(
            "SELECT sum(id % 1000) FROM test_same_uuid"
            f" SETTINGS use_page_cache_for_disks_without_file_cache = {use_page_cache}, use_uncompressed_cache = 0",
            query_id=query_id,
        )
        node2.query("SYSTEM FLUSH LOGS query_log")
        hits = node2.query(
            "SELECT ProfileEvents['PageCacheHits'] FROM system.query_log"
            f" WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        )
        return int(result), int(hits)

    try:
        upload(100)
        create()
        assert read(use_page_cache=1)[0] == 14950
        result, hits = read(use_page_cache=1)
        assert result == 14950
        assert hits > 0
        node2.query("DROP TABLE test_same_uuid SYNC")

        upload(0)
        create()
        assert read(use_page_cache=0)[0] == 4950
        assert read(use_page_cache=1)[0] == 4950
    finally:
        node2.query("DROP TABLE IF EXISTS test_same_uuid SYNC")
        node1.query("DROP TABLE IF EXISTS data_same_uuid SYNC")


def test_config_reload(cluster):
    node1 = cluster.instances["node5"]
    table_name = "config_reload"

    global uuids
    node1.query(
        f"""
        DROP TABLE IF EXISTS {table_name};
        CREATE TABLE {table_name} UUID '{uuids[0]}'
        (id Int32) ENGINE = MergeTree() ORDER BY id
        SETTINGS disk = disk(type=web, endpoint='http://nginx:80/test1/');
    """
    )

    node1.query("SYSTEM RELOAD CONFIG")
    node1.query(f"DROP TABLE {table_name} SYNC")


def test_escaped_file_names(cluster):
    # Stream file names are escaped with `escapeForFileName`, so a quoted or non-ASCII column
    # produces a physical file whose name already contains `%XX`. The uploader has to percent-encode
    # it once more when it becomes a URL path, otherwise the file lands on the web server under its
    # decoded name and the web disk cannot address it.
    node1 = cluster.instances["node1"]
    node2 = cluster.instances["node2"]

    node1.query("DROP TABLE IF EXISTS data_escaped SYNC")
    node1.query(
        "CREATE TABLE data_escaped (id Int32, `a-b` Int32, `тест` Int32) "
        "ENGINE = MergeTree() ORDER BY id "
        "SETTINGS storage_policy = 'def', min_bytes_for_wide_part=1"
    )
    node1.query(
        "INSERT INTO data_escaped SELECT number, number + 1, number + 2 FROM numbers(1000)"
    )

    metadata_path = node1.query(
        "SELECT data_paths FROM system.tables WHERE name='data_escaped'"
    )
    metadata_path = metadata_path[metadata_path.find("/") : metadata_path.rfind("/") + 1]
    node1.exec_in_container(
        [
            "bash",
            "-c",
            "/usr/bin/clickhouse static-files-disk-uploader --test-mode --url http://nginx:80/test1 --metadata-path {}".format(
                metadata_path
            ),
        ],
        user="root",
    )
    uuid = metadata_path.split("/")[3]

    node2.query("DROP TABLE IF EXISTS test_escaped SYNC")
    node2.query(
        "CREATE TABLE test_escaped UUID '{}' (id Int32, `a-b` Int32, `тест` Int32) "
        "ENGINE = MergeTree() ORDER BY id SETTINGS storage_policy = 'web'".format(uuid)
    )

    assert node2.query(
        "SELECT sum(`a-b`), sum(`тест`) FROM test_escaped"
    ) == node1.query("SELECT sum(`a-b`), sum(`тест`) FROM data_escaped")

    node2.query("DROP TABLE test_escaped SYNC")
    node1.query("DROP TABLE data_escaped SYNC")


def test_projection(cluster):
    # A projection is stored in a directory named `p.proj` inside its part. The uploader has to descend
    # into it, and the web disk has to resolve `p.proj` as a directory even though the name has an extension.
    node1 = cluster.instances["node1"]
    node2 = cluster.instances["node2"]

    node1.query("DROP TABLE IF EXISTS data_projection SYNC")
    node1.query(
        "CREATE TABLE data_projection (id Int32, v Int32, PROJECTION p (SELECT v, sum(id) GROUP BY v)) "
        "ENGINE = MergeTree() ORDER BY id "
        "SETTINGS storage_policy = 'def', min_bytes_for_wide_part=1"
    )
    node1.query(
        "INSERT INTO data_projection SELECT number, number % 10 FROM numbers(1000)"
    )

    metadata_path = node1.query(
        "SELECT data_paths FROM system.tables WHERE name='data_projection'"
    )
    metadata_path = metadata_path[
        metadata_path.find("/") : metadata_path.rfind("/") + 1
    ]
    node1.exec_in_container(
        [
            "bash",
            "-c",
            "/usr/bin/clickhouse static-files-disk-uploader --test-mode --url http://nginx:80/test1 --metadata-path {}".format(
                metadata_path
            ),
        ],
        user="root",
    )
    uuid = metadata_path.split("/")[3]

    node2.query("DROP TABLE IF EXISTS test_projection SYNC")
    node2.query(
        "CREATE TABLE test_projection UUID '{}' (id Int32, v Int32, PROJECTION p (SELECT v, sum(id) GROUP BY v)) "
        "ENGINE = MergeTree() ORDER BY id SETTINGS storage_policy = 'web'".format(uuid)
    )

    assert (
        node2.query(
            "SELECT name, is_broken FROM system.projection_parts WHERE table = 'test_projection' AND active"
        )
        == "p\t0\n"
    )

    query = "SELECT v, sum(id) FROM {} GROUP BY v ORDER BY v SETTINGS optimize_use_projections = 1, force_optimize_projection = 1"
    assert node2.query(query.format("test_projection")) == node1.query(
        query.format("data_projection")
    )

    node2.query("DROP TABLE test_projection SYNC")
    node1.query("DROP TABLE data_projection SYNC")


FORBID_CONFIG = "/etc/clickhouse-server/config.d/http_forbid_headers.xml"
FORBID_PLACEHOLDER = "<header>X-Forbidden-Placeholder</header>"


def test_userinfo_with_forbidden_authorization(cluster):
    # The userinfo of the endpoint is sent as Basic credentials in the `Authorization` header with every data read.
    node = cluster.instances["node5"]
    table_name = "userinfo_forbidden_authorization"
    node.query(
        f"""
        DROP TABLE IF EXISTS {table_name};
        CREATE TABLE {table_name} UUID '{uuids[0]}'
        (id Int32) ENGINE = MergeTree() ORDER BY id
        SETTINGS disk = disk(type=web, endpoint='http://user:pass@nginx:80/test1/');
    """
    )
    # The filter makes the query read the column instead of answering it from the part statistics.
    query = f"SELECT sum(id) FROM {table_name} WHERE id % 2 = 0"
    try:
        expected = node.query(query)
        assert int(expected) > 0
        node.replace_in_config(FORBID_CONFIG, FORBID_PLACEHOLDER, FORBID_PLACEHOLDER + "<header>Authorization</header>")
        node.query("SYSTEM RELOAD CONFIG")
        try:
            error = node.query_and_get_error(query)
            assert 'HTTP header "Authorization" is forbidden' in error, error
        finally:
            node.replace_in_config(FORBID_CONFIG, "<header>Authorization</header>", "")
            node.query("SYSTEM RELOAD CONFIG")
        assert node.query(query) == expected
    finally:
        node.query(f"DROP TABLE IF EXISTS {table_name} SYNC")
