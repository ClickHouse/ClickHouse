import os

import pytest

from helpers.cluster import CLICKHOUSE_ROOT_DIR, ClickHouseCluster, is_arm
from helpers.test_tools import wait_condition

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance("node1", main_configs=["configs/config_with_hosts.xml"])
node2 = cluster.add_instance(
    "node2", main_configs=["configs/config_with_only_primary_hosts.xml"]
)
node3 = cluster.add_instance(
    "node3", main_configs=["configs/config_with_only_regexp_hosts.xml"]
)
node4 = cluster.add_instance(
    "node4",
    main_configs=[],
    user_configs=["configs/allow_server_credentials.xml"],
)  # No `remote_url_allow_hosts` at all.
node5 = cluster.add_instance(
    "node5",
    main_configs=["configs/config_without_allowed_hosts.xml"],
    user_configs=["configs/allow_server_credentials.xml"],
)
node6 = cluster.add_instance("node6", main_configs=["configs/config_for_remote.xml"])
node8 = cluster.add_instance(
    "node8", main_configs=["configs/config_with_pinned_port.xml"]
)  # Allows only 127.0.0.1:3306 (port-pinned entry).

if not is_arm():
    node7 = cluster.add_instance(
        "node7", main_configs=["configs/config_for_redirect.xml"], with_hdfs=True
    )


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_config_with_hosts(start_cluster):
    assert (
        node1.query(
            "CREATE TABLE table_test_1_1 (word String) Engine=URL('http://host:80', CSV)"
        )
        == ""
    )
    assert (
        node1.query(
            "CREATE TABLE table_test_1_2 (word String) Engine=URL('https://yandex.ru', CSV)"
        )
        == ""
    )
    assert "not allowed" in node1.query_and_get_error(
        "CREATE TABLE table_test_1_4 (word String) Engine=URL('https://host:123', CSV)"
    )
    assert "not allowed" in node1.query_and_get_error(
        "CREATE TABLE table_test_1_4 (word String) Engine=URL('https://yandex2.ru', CSV)"
    )
    node1.query("DROP TABLE table_test_1_1")
    node1.query("DROP TABLE table_test_1_2")


@pytest.mark.parametrize(
    "query, secret",
    [
        (
            "SELECT * FROM url('http://leakuser:pw_userinfo_canary@host:123/', CSV, 'x UInt8')",
            "pw_userinfo_canary",
        ),
        (
            "SELECT * FROM url('http://host:123/f.csv?X-Amz-Signature=pw_presigned_canary', CSV, 'x UInt8')",
            "pw_presigned_canary",
        ),
        (
            "SELECT * FROM format(AvroConfluent, 'a UInt8', '\\x00\\x00\\x00\\x00\\x01') "
            "SETTINGS format_avro_schema_registry_url = 'http://leakuser:pw_registry_canary@host:123/'",
            "pw_registry_canary",
        ),
        (
            "SELECT * FROM s3('http://host:123/bucket/k.csv?X-Amz-Signature=pw_s3_folded_canary', NOSIGN, CSV, 'x UInt8') "
            "SETTINGS compatibility_s3_presigned_url_query_in_path = 1",
            "pw_s3_folded_canary",
        ),
        (
            "SELECT * FROM azureBlobStorage('BlobEndpoint=https://host:123/;"
            "SharedAccessSignature=sv=2022-11-02&sr=c&sp=r&sig=pw_azure_sas_canary', 'cont', 'data.csv', 'CSV', 'x UInt8')",
            "pw_azure_sas_canary",
        ),
        (
            "SELECT * FROM azureBlobStorage('https://host:123/?sv=2022-11-02&sr=c&sp=r&sig=pw_azure_url_sas_canary', "
            "'cont', 'data.csv', 'account', 'key', 'CSV', 'auto', 'x UInt8')",
            "pw_azure_url_sas_canary",
        ),
        (
            "SELECT * FROM s3('http://host:123/bucket/k.csv?%73ig=pw_s3_encoded_name_canary', NOSIGN, CSV, 'x UInt8')",
            "pw_s3_encoded_name_canary",
        ),
        (
            "SELECT * FROM url('http://host:123/v1/chat?access_token=pw_access_token_canary', CSV, 'x UInt8')",
            "pw_access_token_canary",
        ),
        (
            "SELECT * FROM url('http://host:123/pw_path_canary/f.csv', CSV, 'x UInt8')",
            "pw_path_canary",
        ),
    ],
    ids=[
        "userinfo",
        "presigned",
        "avro_schema_registry",
        "s3_presigned_in_path",
        "azure_connection_string_sas",
        "azure_url_sas_with_account_key",
        "s3_encoded_name_in_path",
        "access_token",
        "secret_in_path",
    ],
)
def test_rejected_url_credentials_masked(start_cluster, query, secret):
    error = node1.query_and_get_error(query)
    # The client echoes the submitted query after the exception, so only the exception line is checked.
    rejections = [
        line
        for line in error.splitlines()
        if "is not allowed in configuration file" in line
    ]
    assert len(rejections) == 1, error
    assert 'URL "host:123"' in rejections[0], error
    assert secret not in rejections[0], error


@pytest.mark.parametrize(
    "query",
    [
        "CREATE TABLE azure_blocked_host (x UInt8) ENGINE = AzureBlobStorage("
        "'http://127.0.0.1:1', 'container', 'data.csv', 'account', 'YQ==', 'CSV')",
        "INSERT INTO TABLE FUNCTION azureBlobStorage("
        "'http://127.0.0.1:1', 'container', 'data.csv', 'account', 'YQ==', 'CSV', 'x UInt8') VALUES (1)",
        "CREATE TABLE azure_blocked_disk (x UInt8) ENGINE = MergeTree ORDER BY x "
        "SETTINGS disk = disk(type = azure_blob_storage, storage_account_url = 'http://127.0.0.1:1', "
        "container_name = 'container', account_name = 'account', account_key = 'YQ==')",
    ],
)
def test_azure_host_filter_before_client_creation(start_cluster, query):
    container_requests = (
        "SELECT sum(value) FROM system.events "
        "WHERE event IN ('AzureGetProperties', 'AzureCreateContainer')"
    )
    before = node5.query(container_requests)
    error = node5.query_and_get_error(query, settings={"azure_sdk_max_retries": 0})
    assert "UNACCEPTABLE_URL" in error
    # The host check must run before even a container existence probe.
    assert node5.query(container_requests) == before


@pytest.mark.parametrize(
    "endpoint, rejected_url",
    [
        (
            "storage_account_url = 'https://onelake.blob.fabric.microsoft.com', "
            "account_name = 'account', account_key = 'YQ=='",
            "onelake.dfs.fabric.microsoft.com:443",
        ),
        (
            "connection_string = 'BlobEndpoint=https://onelake.blob.fabric.microsoft.com/;"
            "DfsEndpoint=http://127.0.0.1:1;SharedAccessSignature=sv=2022&sig=c2FzY2FuYXJ5'",
            "127.0.0.1:1",
        ),
        (
            "endpoint = 'BlobEndpoint=http://host:80/account/container', "
            "connection_string = 'BlobEndpoint=http://127.0.0.1:1'",
            "127.0.0.1:1",
        ),
    ],
)
def test_azure_disk_client_host(start_cluster, endpoint, rejected_url):
    # Each disk names a host that node2 allows, but sends requests to one that node2 does not allow.
    container_requests = (
        "SELECT sum(value) FROM system.events "
        "WHERE event IN ('AzureGetProperties', 'AzureCreateContainer')"
    )
    before = node2.query(container_requests)
    error = node2.query_and_get_error(
        "CREATE TABLE azure_client_host_disk (x UInt8) ENGINE = MergeTree ORDER BY x "
        f"SETTINGS disk = disk(type = azure_blob_storage, {endpoint}, container_name = 'container')",
        settings={"azure_sdk_max_retries": 0},
    )
    assert f'URL "{rejected_url}" is not allowed' in error
    assert node2.query(container_requests) == before


def test_object_storage_queue_move_destination_host_filter(start_cluster):
    # The source is on an allowed host (`host:80`), so only the move destination can be rejected. `node1` has no
    # Keeper, so a rejection with "not allowed" must come from the settings validation, which runs before any
    # Keeper access.
    s3_queue = (
        "CREATE TABLE s3queue_move_host (x UInt8) "
        "ENGINE = S3Queue('http://host:80/bucket/data/', 'key', 'secret', 'CSV') "
        "SETTINGS mode = 'unordered', after_processing = 'move', "
        "after_processing_move_uri = '{}', "
        "after_processing_move_access_key_id = 'key', after_processing_move_secret_access_key = 'secret'"
    )
    azure_queue = (
        "CREATE TABLE azurequeue_move_host (x UInt8) "
        "ENGINE = AzureQueue('http://host:80', 'container', '*', 'account', 'YQ==', 'CSV') "
        "SETTINGS mode = 'unordered', after_processing = 'move', "
        "after_processing_move_connection_string = "
        "'DefaultEndpointsProtocol=http;AccountName=account;AccountKey=YQ==;BlobEndpoint=http://host:123/account;', "
        "after_processing_move_container = 'dst'"
    )

    try:
        error = node1.query_and_get_error(s3_queue.format("http://host:123/bucket/"))
        assert "not allowed" in error, error

        error = node1.query_and_get_error(
            azure_queue, settings={"azure_sdk_max_retries": 0}
        )
        assert "not allowed" in error, error

        # Control: an allowed destination passes the host check and only fails later, on the missing Keeper.
        error = node1.query_and_get_error(s3_queue.format("http://host:80/bucket/"))
        assert "not allowed" not in error, error
    finally:
        node1.query("DROP TABLE IF EXISTS s3queue_move_host SYNC")
        node1.query("DROP TABLE IF EXISTS azurequeue_move_host SYNC")


def test_config_with_only_primary_hosts(start_cluster):
    assert (
        node2.query(
            "CREATE TABLE table_test_2_1 (word String) Engine=URL('https://host:80', CSV)"
        )
        == ""
    )
    assert (
        node2.query(
            "CREATE TABLE table_test_2_2 (word String) Engine=URL('https://host:123', CSV)"
        )
        == ""
    )
    assert (
        node2.query(
            "CREATE TABLE table_test_2_3 (word String) Engine=URL('https://yandex.ru', CSV)"
        )
        == ""
    )
    assert (
        node2.query(
            "CREATE TABLE table_test_2_4 (word String) Engine=URL('https://yandex.ru:87', CSV)"
        )
        == ""
    )
    assert "not allowed" in node2.query_and_get_error(
        "CREATE TABLE table_test_2_5 (word String) Engine=URL('https://host', CSV)"
    )
    assert "not allowed" in node2.query_and_get_error(
        "CREATE TABLE table_test_2_5 (word String) Engine=URL('https://host:234', CSV)"
    )
    assert "not allowed" in node2.query_and_get_error(
        "CREATE TABLE table_test_2_6 (word String) Engine=URL('https://yandex2.ru', CSV)"
    )

    node2.query("DROP TABLE table_test_2_1")
    node2.query("DROP TABLE table_test_2_2")
    node2.query("DROP TABLE table_test_2_3")
    node2.query("DROP TABLE table_test_2_4")


def test_config_with_only_regexp_hosts(start_cluster):
    assert (
        node3.query(
            "CREATE TABLE table_test_3_1 (word String) Engine=URL('https://host:80', CSV)"
        )
        == ""
    )
    assert (
        node3.query(
            "CREATE TABLE table_test_3_2 (word String) Engine=URL('https://yandex.ru', CSV)"
        )
        == ""
    )
    assert "not allowed" in node3.query_and_get_error(
        "CREATE TABLE table_test_3_3 (word String) Engine=URL('https://host', CSV)"
    )
    assert "not allowed" in node3.query_and_get_error(
        "CREATE TABLE table_test_3_4 (word String) Engine=URL('https://yandex2.ru', CSV)"
    )
    node3.query("DROP TABLE table_test_3_1")
    node3.query("DROP TABLE table_test_3_2")


def test_config_without_allowed_hosts_section(start_cluster):
    assert (
        node4.query(
            "CREATE TABLE table_test_4_1 (word String) Engine=URL('https://host:80', CSV)"
        )
        == ""
    )
    assert (
        node4.query(
            "CREATE TABLE table_test_4_2 (word String) Engine=S3('https://host:80/bucket/key', CSV)"
        )
        == ""
    )
    assert (
        node4.query(
            "CREATE TABLE table_test_4_3 (word String) Engine=URL('https://host', CSV)"
        )
        == ""
    )
    assert (
        node4.query(
            "CREATE TABLE table_test_4_4 (word String) Engine=URL('https://yandex.ru', CSV)"
        )
        == ""
    )
    assert (
        node4.query(
            "CREATE TABLE table_test_4_5 (word String) Engine=URL('ftp://something.com', CSV)"
        )
        == ""
    )
    node4.query("DROP TABLE table_test_4_1")
    node4.query("DROP TABLE table_test_4_2")
    node4.query("DROP TABLE table_test_4_3")
    node4.query("DROP TABLE table_test_4_4")
    node4.query("DROP TABLE table_test_4_5")


def test_config_without_allowed_hosts(start_cluster):
    assert "not allowed" in node5.query_and_get_error(
        "CREATE TABLE table_test_5_1 (word String) Engine=URL('https://host:80', CSV)"
    )
    assert "not allowed" in node5.query_and_get_error(
        "CREATE TABLE table_test_5_2 (word String) Engine=S3('https://host:80/bucket/key', CSV)"
    )
    assert "not allowed" in node5.query_and_get_error(
        "CREATE TABLE table_test_5_3 (word String) Engine=URL('https://host', CSV)"
    )
    assert "not allowed" in node5.query_and_get_error(
        "CREATE TABLE table_test_5_4 (word String) Engine=URL('https://yandex.ru', CSV)"
    )
    assert "not allowed" in node5.query_and_get_error(
        "CREATE TABLE table_test_5_5 (word String) Engine=URL('ftp://something.com', CSV)"
    )


def test_mysql_dictionary_host_filter(start_cluster):
    """MySQL dictionary source should respect RemoteHostFilter for inline DDL params."""
    # node5 has an empty <remote_url_allow_hosts> section, so all hosts are denied.
    # CREATE DICTIONARY succeeds because dictionary loading is async.
    # The host filter check runs in the factory lambda at load time, before
    # any TCP connection is attempted, so no running MySQL server is required.
    node5.query("DROP DICTIONARY IF EXISTS default.test_mysql_host_filter")
    node5.query(
        """
        CREATE DICTIONARY default.test_mysql_host_filter (id UInt64, val String)
        PRIMARY KEY id
        SOURCE(MYSQL(HOST '10.0.0.1' PORT 3306 DB 'test' TABLE 'tbl'
                     USER 'root' PASSWORD 'pass'))
        LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1)
        """
    )
    # dictGet forces synchronous loading; the host filter check should throw "not allowed"
    # before any MySQL TCP connection is attempted.
    error = node5.query_and_get_error(
        "SELECT dictGet('default.test_mysql_host_filter', 'val', toUInt64(1))"
    )
    assert "not allowed" in error, f"Expected host filter error, got: {error}"
    node5.query("DROP DICTIONARY IF EXISTS default.test_mysql_host_filter")


def test_mysql_database_host_filter(start_cluster):
    # node5 denies all hosts; the check runs before any connection attempt.
    assert "not allowed" in node5.query_and_get_error(
        "CREATE DATABASE test_mysql_db_filter ENGINE = MySQL('10.0.0.1:3306', 'db', 'u', 'p')"
    )
    node5.query(
        "CREATE NAMED COLLECTION IF NOT EXISTS test_mysql_db_filter_nc AS "
        "host = '10.0.0.1', port = 3306, database = 'db', user = 'u', password = 'p'"
    )
    assert "not allowed" in node5.query_and_get_error(
        "CREATE DATABASE test_mysql_db_filter ENGINE = MySQL(test_mysql_db_filter_nc)"
    )
    node5.query("DROP NAMED COLLECTION test_mysql_db_filter_nc")

    # node1's suffix rule would match the whole string, but the connector stops at the NUL; reject it.
    assert "not allowed" in node1.query_and_get_error(
        "CREATE DATABASE test_mysql_db_filter ENGINE = MySQL('127.0.0.1\\0.allowed.example:1', 'db', 'u', 'p')"
    )
    node1.query(
        "CREATE NAMED COLLECTION IF NOT EXISTS test_mysql_db_filter_nul_nc AS "
        "host = '127.0.0.1\\0.allowed.example', port = 1, database = 'db', user = 'u', password = 'p'"
    )
    assert "not allowed" in node1.query_and_get_error(
        "CREATE DATABASE test_mysql_db_filter ENGINE = MySQL(test_mysql_db_filter_nul_nc)"
    )
    node1.query("DROP NAMED COLLECTION test_mysql_db_filter_nul_nc")


def test_mysql_dictionary_replica_host_filter(start_cluster):
    """MySQL dictionary source with REPLICA(...) syntax should respect RemoteHostFilter."""
    # Covers the replica branch: if (config.has(settings_config_prefix + ".replica"))
    node5.query("DROP DICTIONARY IF EXISTS default.test_mysql_replica_filter")
    node5.query(
        """
        CREATE DICTIONARY default.test_mysql_replica_filter (id UInt64, val String)
        PRIMARY KEY id
        SOURCE(MYSQL(
            USER 'root' PASSWORD 'pass' DB 'test' TABLE 'tbl'
            REPLICA(PRIORITY 1 HOST '10.0.0.1' PORT 3306)
            REPLICA(PRIORITY 2 HOST '10.0.0.2' PORT 3307)
        ))
        LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1)
        """
    )
    error = node5.query_and_get_error(
        "SELECT dictGet('default.test_mysql_replica_filter', 'val', toUInt64(1))"
    )
    assert "not allowed" in error, f"Expected host filter error, got: {error}"
    node5.query("DROP DICTIONARY IF EXISTS default.test_mysql_replica_filter")


def test_mysql_dictionary_replica_inherited_port_host_filter(start_cluster):
    """A REPLICA(...) without its own PORT connects to the top-level PORT (mysqlxx::Pool
    falls back to the parent prefix), so the host filter must validate that effective
    port, not the 3306 default."""
    # node8 allows only 127.0.0.1:3306 and 127.0.0.1:3308. 127.0.0.1 (instead of the
    # unroutable 10.0.0.1 used above) makes any dial that passes the filter fail
    # instantly with connection-refused instead of hanging until the connect timeout.
    node8.query("DROP DICTIONARY IF EXISTS default.test_mysql_inherited_port")
    node8.query(
        """
        CREATE DICTIONARY default.test_mysql_inherited_port (id UInt64, val String)
        PRIMARY KEY id
        SOURCE(MYSQL(
            PORT 3307 USER 'root' PASSWORD 'pass' DB 'test' TABLE 'tbl'
            REPLICA(PRIORITY 1 HOST '127.0.0.1')
        ))
        LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1)
        """
    )
    # The replica inherits the denied top-level port 3307; before the fix the filter
    # checked the 3306 default, passed, and dialed 127.0.0.1:3307 anyway.
    error = node8.query_and_get_error(
        "SELECT dictGet('default.test_mysql_inherited_port', 'val', toUInt64(1))"
    )
    assert "not allowed" in error, f"Expected host filter error, got: {error}"
    node8.query("DROP DICTIONARY IF EXISTS default.test_mysql_inherited_port")

    # A replica's own PORT takes precedence over the top-level PORT: 127.0.0.1:3308 is
    # allowed, so the filter must pass and the failure is a plain connection error.
    # 3308 differs from both the denied parent port 3307 and the 3306 default, so a
    # regression that validated either of those instead of the replica's own port
    # would fail this case.
    node8.query("DROP DICTIONARY IF EXISTS default.test_mysql_own_port")
    node8.query(
        """
        CREATE DICTIONARY default.test_mysql_own_port (id UInt64, val String)
        PRIMARY KEY id
        SOURCE(MYSQL(
            PORT 3307 USER 'root' PASSWORD 'pass' DB 'test' TABLE 'tbl'
            REPLICA(PRIORITY 1 HOST '127.0.0.1' PORT 3308)
        ))
        LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1)
        """
    )
    error = node8.query_and_get_error(
        "SELECT dictGet('default.test_mysql_own_port', 'val', toUInt64(1))"
    )
    assert "not allowed" not in error, f"Filter rejected an allowed replica: {error}"
    node8.query("DROP DICTIONARY IF EXISTS default.test_mysql_own_port")


def test_mongodb_discovered_member_host_filter(start_cluster):
    """The members of a MongoDB replica set that the client learns about from the given server
    are checked with the host filter before the client connects to them."""
    # A fake replica set of a primary and a secondary runs in the container of the node,
    # which allows only 127.0.0.1:3306 and 127.0.0.1:3308.
    script = "/tmp/fake_mongodb_server.py"
    node8.copy_file_to_container(
        os.path.join(
            CLICKHOUSE_ROOT_DIR,
            "tests/queries/0_stateless/helpers/fake_mongodb_server.py",
        ),
        script,
    )

    def start(name, ports):
        prefix = f"/tmp/{name}"
        node8.exec_in_container(
            [
                "bash",
                "-c",
                f"rm -f {prefix}.ports {prefix}.log; "
                f"python3 {script} --topology replica_set --ports {ports} --log-connections"
                f" --port-file {prefix}.ports --log {prefix}.log"
                f" > /var/log/clickhouse-server/{name}.out 2>&1 & echo $! > {prefix}.pid",
            ],
            detach=True,
        )
        # The port file appears when both servers listen.
        wait_condition(
            lambda: node8.exec_in_container(
                ["bash", "-c", f"cat {prefix}.ports 2>/dev/null"], nothrow=True
            ).split(),
            lambda listening: len(listening) == 2,
            max_attempts=40,
            delay=0.5,
        )

    def stop(name):
        # Waits for the process to exit, so that its ports are free for the next one.
        node8.exec_in_container(
            [
                "bash",
                "-c",
                f"kill $(cat /tmp/{name}.pid) && tail --pid=$(cat /tmp/{name}.pid) -f /dev/null",
            ],
            nothrow=True,
        )

    def log(name):
        return node8.exec_in_container(["bash", "-c", f"cat /tmp/{name}.log"])

    def select(read_preference):
        return (
            "SELECT count() FROM mongodb("
            f"'mongodb://127.0.0.1:3306/db?replicaSet=rs&readPreference={read_preference}',"
            " 'numbers', 'x Int32')"
        )

    try:
        # Both members are allowed: the secondary is learned from the primary, and it serves the query.
        start("mongodb_allowed", "3306,3308")
        assert node8.query(select("secondary")) == "10\n"
        assert '"server": "secondary", "command": {"find"' in log("mongodb_allowed")
    finally:
        stop("mongodb_allowed")

    try:
        # The secondary listens on a port that is not allowed: nothing connects to it.
        start("mongodb_not_allowed", "3306,3307")
        error = node8.query_and_get_error(select("secondary"))
        assert "127.0.0.1:3307" in error and "not allowed" in error, error
        assert node8.query(select("secondaryPreferred")) == "10\n"
        received = log("mongodb_not_allowed")
        assert '"server": "primary", "command": {"find"' in received
        assert '"server": "secondary"' not in received
    finally:
        stop("mongodb_not_allowed")


def test_hdfs_datanode_host_filter(start_cluster):
    """The datanodes that the namenode returns are checked with the host filter before the client connects to them."""
    # A fake namenode on 127.0.0.1:3306 returns one block on a fake datanode. The node allows only 127.0.0.1:3306 and 127.0.0.1:3308.
    script = "/tmp/fake_hdfs.py"
    node8.copy_file_to_container(
        os.path.join(os.path.dirname(__file__), "fake_hdfs.py"), script
    )

    def start(name, datanode_port, options=""):
        prefix = f"/tmp/{name}"
        node8.exec_in_container(
            [
                "bash",
                "-c",
                f"rm -f {prefix}.ready {prefix}.log; touch {prefix}.log; "
                f"python3 {script} --namenode-port 3306 --datanode-port {datanode_port} {options}"
                f" --log {prefix}.log --ready-file {prefix}.ready"
                f" > /var/log/clickhouse-server/{name}.out 2>&1 & echo $! > {prefix}.pid",
            ],
            detach=True,
        )
        wait_condition(
            lambda: node8.exec_in_container(
                ["bash", "-c", f"cat {prefix}.ready 2>/dev/null"], nothrow=True
            ),
            lambda ready: ready.strip() == "ready",
            max_attempts=40,
            delay=0.5,
        )

    def stop(name):
        node8.exec_in_container(
            [
                "bash",
                "-c",
                f"kill $(cat /tmp/{name}.pid) && tail --pid=$(cat /tmp/{name}.pid) -f /dev/null",
            ],
            nothrow=True,
        )

    def log(name):
        return node8.exec_in_container(["bash", "-c", f"cat /tmp/{name}.log"])

    select = "SELECT * FROM hdfs('hdfs://127.0.0.1:3306/file.tsv', 'TSV', 's String')"

    try:
        start("hdfs_allowed", 3308)
        assert node8.query(select) == "hello\n"
        assert "datanode connection" in log("hdfs_allowed")
    finally:
        stop("hdfs_allowed")

    # Also for a block group of an erasure-coded file, and for the length of the last block of a file that is being
    # written, which the client asks from the datanode. The refusal is the error of the query: it is not retried
    # with new locations until the attempts end with `ALL_CONNECTION_TRIES_FAILED`, as the namenode would name
    # the same datanodes again.
    for name, options in [
        ("hdfs_not_allowed", ""),
        ("hdfs_not_allowed_erasure_coded", "--erasure-coded"),
        ("hdfs_not_allowed_being_written", "--last-block-being-written"),
    ]:
        try:
            start(name, 3307, options)
            error = node8.query_and_get_error(select)
            assert "UNACCEPTABLE_URL" in error, error
            assert "ALL_CONNECTION_TRIES_FAILED" not in error, error
            assert "datanode connection" not in log(name)
        finally:
            stop(name)


def test_table_function_remote(start_cluster):
    assert "not allowed in configuration file" not in node6.query_and_get_error(
        "SELECT * FROM remoteSecure('example01-01-{1|2}', system, events)",
        settings={
            "connections_with_failover_max_tries": 1,
            "connect_timeout_with_failover_ms": 1000,
            "connect_timeout_with_failover_secure_ms": 1000,
            "connect_timeout": 1,
            "send_timeout": 1,
        },
    )
    assert "not allowed in configuration file" not in node6.query_and_get_error(
        "SELECT * FROM remoteSecure('example01-01-1,example01-02-1', system, events)",
        settings={
            "connections_with_failover_max_tries": 1,
            "connect_timeout_with_failover_ms": 1000,
            "connect_timeout_with_failover_secure_ms": 1000,
            "connect_timeout": 1,
            "send_timeout": 1,
        },
    )
    assert "not allowed in configuration file" not in node6.query_and_get_error(
        "SELECT * FROM remote('example01-0{1,2}-1', system, events",
        settings={
            "connections_with_failover_max_tries": 1,
            "connect_timeout_with_failover_ms": 1000,
            "connect_timeout_with_failover_secure_ms": 1000,
            "connect_timeout": 1,
            "send_timeout": 1,
        },
    )
    assert "not allowed in configuration file" not in node6.query_and_get_error(
        "SELECT * FROM remote('example01-0{1,2}-{1|2}', system, events)",
        settings={
            "connections_with_failover_max_tries": 1,
            "connect_timeout_with_failover_ms": 1000,
            "connect_timeout_with_failover_secure_ms": 1000,
            "connect_timeout": 1,
            "send_timeout": 1,
        },
    )
    assert "not allowed in configuration file" not in node6.query_and_get_error(
        "SELECT * FROM remoteSecure('example01-{01..02}-{1|2}', system, events)",
        settings={
            "connections_with_failover_max_tries": 1,
            "connect_timeout_with_failover_ms": 1000,
            "connect_timeout_with_failover_secure_ms": 1000,
            "connect_timeout": 1,
            "send_timeout": 1,
        },
    )
    assert "not allowed" in node6.query_and_get_error(
        "SELECT * FROM remoteSecure('example01-01-1,example01-03-1', system, events)",
        settings={
            "connections_with_failover_max_tries": 1,
            "connect_timeout_with_failover_ms": 1000,
            "connect_timeout_with_failover_secure_ms": 1000,
            "connect_timeout": 1,
            "send_timeout": 1,
        },
    )
    assert "not allowed" in node6.query_and_get_error(
        "SELECT * FROM remote('example01-01-{1|3}', system, events)",
        settings={
            "connections_with_failover_max_tries": 1,
            "connect_timeout_with_failover_ms": 1000,
            "connect_timeout_with_failover_secure_ms": 1000,
            "connect_timeout": 1,
            "send_timeout": 1,
        },
    )
    assert "not allowed" in node6.query_and_get_error(
        "SELECT * FROM remoteSecure('example01-0{1,3}-1', system, metrics)",
        settings={
            "connections_with_failover_max_tries": 1,
            "connect_timeout_with_failover_ms": 1000,
            "connect_timeout_with_failover_secure_ms": 1000,
            "connect_timeout": 1,
            "send_timeout": 1,
        },
    )
    assert node6.query("SELECT * FROM remote('localhost', system, events)") != ""
    assert node6.query("SELECT * FROM remoteSecure('localhost', system, metrics)") != ""
    assert (
        'URL "localhost:800" is not allowed in configuration file'
        in node6.query_and_get_error(
            "SELECT * FROM remoteSecure('localhost:800', system, events)"
        )
    )
    assert (
        'URL "localhost:800" is not allowed in configuration file'
        in node6.query_and_get_error(
            "SELECT * FROM remote('localhost:800', system, metrics)"
        )
    )


def test_storage_engine_remote(start_cluster):
    # The persistent Remote/RemoteSecure engines must enforce remote_url_allow_hosts, like the
    # remote/remoteSecure table functions: the check runs at CREATE time, before any connection.
    for engine in ["Remote", "RemoteSecure"]:
        # Disallowed host: rejected with UNACCEPTABLE_URL.
        assert "not allowed in configuration file" in node6.query_and_get_error(
            f"CREATE TABLE test_remote_engine (dummy UInt8) ENGINE = {engine}('example01-01-3', system, one)"
        )
        # A glob that expands to an allowed and a disallowed host is rejected: every expanded host
        # is checked, not only the first one.
        assert "not allowed in configuration file" in node6.query_and_get_error(
            f"CREATE TABLE test_remote_engine (dummy UInt8) ENGINE = {engine}('example01-01-{{1,3}}', system, one)"
        )
        # Allowed host, but a disallowed explicit port is still rejected.
        assert (
            'URL "localhost:800" is not allowed in configuration file'
            in node6.query_and_get_error(
                f"CREATE TABLE test_remote_engine (dummy UInt8) ENGINE = {engine}('localhost:800', system, one)"
            )
        )
        # Allowed host: the table is created (system.tables reports it as Distributed).
        node6.query(
            f"CREATE TABLE test_remote_engine (dummy UInt8) ENGINE = {engine}('example01-01-1', system, one)"
        )
        assert (
            node6.query(
                "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'test_remote_engine'"
            ).strip()
            == "Distributed"
        )
        node6.query("DROP TABLE test_remote_engine")


# A minimal HTTP proxy that answers every request with an error the query reports.
GCS_PROXY = """
from http.server import BaseHTTPRequestHandler, HTTPServer
class Proxy(BaseHTTPRequestHandler):
    def do_GET(self):
        body = b'{"error":{"code":403,"message":"reached-configured-proxy"}}'
        self.send_response(403)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
HTTPServer(('0.0.0.0', 19182), Proxy).serve_forever()
"""


def test_check_name_resolution(start_cluster):
    config_path = "/etc/clickhouse-server/config.d/check_name_resolution.xml"
    node6.copy_file_to_container(
        os.path.join(SCRIPT_DIR, "configs/check_name_resolution.xml"), config_path
    )
    node6.query("SYSTEM RELOAD CONFIG")
    node6.exec_in_container(
        ["python3", "-c", GCS_PROXY], detach=True, user="root"
    )
    try:
        # A cluster of the server configuration is not subject to `remote_url_allow_hosts`.
        assert (
            node6.query(
                "SELECT count() FROM cluster('check_name_resolution_cluster', system.one)"
            )
            == "1\n"
        )
        assert node6.query("SELECT * FROM remote('localhost', system.one)") == "0\n"
        assert "not allowed in configuration file" in node6.query_and_get_error(
            "SELECT * FROM remote('127.0.0.1', system.one)"
        )

        # A `ClickHouse` dictionary source on this server is queried without a connection, so it is not subject
        # to `remote_url_allow_hosts`, although `127.0.0.1` is not in the list.
        node6.query(
            "CREATE DICTIONARY check_name_resolution_dict (id UInt64, v UInt64) PRIMARY KEY id "
            "SOURCE(CLICKHOUSE(HOST '127.0.0.1' PORT 9000 DB 'system' "
            "QUERY 'SELECT toUInt64(0) AS id, toUInt64(42) AS v')) "
            "LAYOUT(FLAT()) LIFETIME(0)"
        )
        assert (
            node6.query("SELECT dictGet('check_name_resolution_dict', 'v', toUInt64(0))")
            == "42\n"
        )

        # The native GCS transport connects to the proxy of the server configuration by itself; the host name of
        # the proxy is not in `remote_url_allow_hosts`, but it is resolved. The target is resolved by the proxy.
        node6.exec_in_container(
            [
                "bash",
                "-c",
                "until python3 -c \"import socket; socket.create_connection(('127.0.0.1', 19182))\" 2>/dev/null; "
                "do sleep 0.1; done",
            ],
            user="root",
        )
        assert "reached-configured-proxy" in node6.query_and_get_error(
            "SELECT * FROM gcs('http://example01-01-1:19183/bucket/data.tsv', 'NOSIGN', 'TSV', 'x UInt8') "
            "SETTINGS use_native_gcs = 1, s3_retry_attempts = 1"
        )

        # None of the connections of the server itself was rejected.
        assert not node6.contains_in_log("Resolution of the host name")
    finally:
        node6.exec_in_container(
            ["pkill", "-f", "reached-configured-proxy"], nothrow=True, user="root"
        )
        node6.query("DROP DICTIONARY IF EXISTS check_name_resolution_dict")
        node6.exec_in_container(["rm", "-f", config_path], user="root")
        node6.query("SYSTEM RELOAD CONFIG")


@pytest.mark.skipif(is_arm(), reason="skip for ARM")
def test_redirect(start_cluster):
    hdfs_api = start_cluster.hdfs_api

    hdfs_api.write_data("/simple_storage", "1\t\n")
    assert hdfs_api.read_data("/simple_storage") == "1\t\n"
    node7.query(
        "CREATE TABLE table_test_7_1 (word String) ENGINE=URL('http://hdfs1:50070/webhdfs/v1/simple_storage?op=OPEN&namenoderpcaddress=hdfs1:9000&offset=0', CSV)"
    )
    assert "not allowed" in node7.query_and_get_error(
        "SET max_http_get_redirects=1; SELECT * from table_test_7_1"
    )
    node7.query("DROP TABLE table_test_7_1")


@pytest.mark.skipif(is_arm(), reason="skip for ARM")
def test_HDFS(start_cluster):
    assert "not allowed" in node7.query_and_get_error(
        "CREATE TABLE table_test_7_2 (word String) ENGINE=HDFS('http://hdfs1:50075/webhdfs/v1/simple_storage?op=OPEN&namenoderpcaddress=hdfs1:9000&offset=0', 'CSV')"
    )
    assert "not allowed" in node7.query_and_get_error(
        "SELECT * FROM hdfs('http://hdfs1:50075/webhdfs/v1/simple_storage?op=OPEN&namenoderpcaddress=hdfs1:9000&offset=0', 'TSV', 'word String')"
    )


@pytest.mark.skipif(is_arm(), reason="skip for ARM")
def test_schema_inference(start_cluster):
    # Schema inference in the URL engine must check `remote_url_allow_hosts` before
    # any connection attempt: the error has to come from the host check, not from
    # the HTTP layer.
    error = node7.query_and_get_error("desc url('http://test.com', 'TSVRaw')")
    assert "not allowed" in error
    assert error.find("ReadWriteBufferFromHTTPBase") == -1


# The AI functions read their HTTP endpoint from a named collection, so `NAMED COLLECTION ADMIN`
# alone must not let a user aim the server's HTTP client at a host the operator did not allow.
# Nothing listens on port 1; the check runs before any connection, so no server is needed.
AI_ENDPOINT = "http://localhost:1/v1/chat/completions"

AI_QUERIES = [
    "SELECT aiGenerate('x', map('credentials', 'ai_text'))",
    "SELECT aiEmbed('x', 'test-model', map('credentials', 'ai_embed'))",
    "SELECT aiSimilarity('x', 'y', 'test-model', map('credentials', 'ai_embed'))",
]


def create_ai_collections(node):
    node.query(
        f"CREATE NAMED COLLECTION IF NOT EXISTS ai_text AS provider = 'openai', "
        f"endpoint = '{AI_ENDPOINT}', model = 'test-model', api_key = 'test-key'"
    )
    # An embedding collection must not define `model`: `aiEmbed` and `aiSimilarity` take it as an
    # argument and reject a collection that declares it too.
    node.query(
        f"CREATE NAMED COLLECTION IF NOT EXISTS ai_embed AS provider = 'openai', "
        f"endpoint = '{AI_ENDPOINT}', api_key = 'test-key'"
    )


def drop_ai_collections(node):
    node.query("DROP NAMED COLLECTION IF EXISTS ai_text")
    node.query("DROP NAMED COLLECTION IF EXISTS ai_embed")


def test_ai_functions_host_filter(start_cluster):
    # `node5` declares an empty `remote_url_allow_hosts` (allows nothing); `node4` declares none at
    # all, so its filter stays uninitialized and allows everything. Same collections, same endpoint.
    create_ai_collections(node4)
    create_ai_collections(node5)
    try:
        for query in AI_QUERIES:
            error = node5.query_and_get_error(
                query, settings={"ai_function_max_retries": 0}
            )
            assert "UNACCEPTABLE_URL" in error, f"{query}: {error}"
            # The check must run before the request, so the refusal carries no connection error.
            assert "Connection refused" not in error, f"{query}: {error}"

            # Control: without an allow-list the same call gets past the check and fails at the
            # network instead. Without this arm, a filter that rejected everything would also pass.
            error = node4.query_and_get_error(
                query, settings={"ai_function_max_retries": 0}
            )
            assert "UNACCEPTABLE_URL" not in error, f"{query}: {error}"
    finally:
        drop_ai_collections(node4)
        drop_ai_collections(node5)


def test_kafka_oidc_token_endpoint_host_filter(start_cluster):
    # The server sends the OIDC token request to `sasl.oauthbearer.token.endpoint.url`, so a named
    # collection created with SQL can set it only to a host that the filter allows.
    # `node1` allows `host:80` (the broker) and the hosts of `allowed.example`. No broker is needed:
    # `CREATE TABLE` does not connect.
    def create_table(url):
        node1.query("DROP TABLE IF EXISTS kafka_oidc")
        node1.query("DROP NAMED COLLECTION IF EXISTS kafka_oidc")
        node1.query(
            "CREATE NAMED COLLECTION kafka_oidc AS kafka_broker_list = 'host:80', "
            "kafka_topic_list = 'topic', kafka_group_name = 'group', kafka_format = 'JSONEachRow', "
            f"`kafka.sasl_oauthbearer_token_endpoint_url` = '{url}'"
        )
        return node1.query_and_get_answer_with_error(
            "CREATE TABLE kafka_oidc (x UInt64) ENGINE = Kafka(kafka_oidc)"
        )[1]

    try:
        error = create_table("https://user:secret@mydomain.com/token")
        assert "UNACCEPTABLE_URL" in error, error
        assert "mydomain.com:443" in error, error
        # Only the host and port are printed: the rest of the URL can carry credentials.
        assert "secret" not in error, error

        # Control: an allowed host passes the check, so the filter did not reject everything.
        error = create_table("https://mydomain.allowed.example/token")
        assert "Exception" not in error, error
    finally:
        node1.query("DROP TABLE IF EXISTS kafka_oidc")
        node1.query("DROP NAMED COLLECTION IF EXISTS kafka_oidc")


def test_hive_catalog_host_filter(start_cluster):
    query = (
        "CREATE DATABASE test_hive_host_filter ENGINE = DataLakeCatalog('thrift://localhost:1') "
        "SETTINGS catalog_type = 'hive', warehouse = 'test_warehouse'"
    )
    settings = {"enable_database_hms_catalog": 1}
    try:
        # Control first: `node4` declares no `remote_url_allow_hosts` at all, so its filter stays
        # uninitialized and allows everything - the same statement gets past the check and fails at
        # the network instead. Without this arm, a filter that rejected everything would also pass.
        error = node4.query_and_get_error(query, settings=settings)
        if "USE_HIVE" in error:
            pytest.skip("ClickHouse was built without Hive support")
        assert "UNACCEPTABLE_URL" not in error, error

        # `node5` declares an empty `remote_url_allow_hosts`, which allows nothing.
        error = node5.query_and_get_error(query, settings=settings)
        assert "UNACCEPTABLE_URL" in error, error
        # The check must run before the connect, so the refusal carries no connection error.
        assert "Connection refused" not in error, error
    finally:
        node4.query("DROP DATABASE IF EXISTS test_hive_host_filter")
        node5.query("DROP DATABASE IF EXISTS test_hive_host_filter")


def test_hive_catalog_host_filter_rejects_nul(start_cluster):
    def create(url):
        return node1.query_and_get_error(
            f"CREATE DATABASE test_hive_host_filter_nul ENGINE = DataLakeCatalog('{url}') "
            "SETTINGS catalog_type = 'hive', warehouse = 'test_warehouse'",
            settings={"enable_database_hms_catalog": 1},
        )

    try:
        # Control: the suffix rule in `config_with_hosts.xml` admits this host, so it gets past the
        # filter and fails at name resolution instead.
        error = create("thrift://hms.allowed.example:1")
        if "USE_HIVE" in error:
            pytest.skip("ClickHouse was built without Hive support")
        assert "UNACCEPTABLE_URL" not in error, error

        # The same rule matches the whole string including the NUL, but `getaddrinfo` would stop at the
        # NUL and connect to 127.0.0.1. The host must be refused before any connection attempt.
        error = create("thrift://127.0.0.1\\0.allowed.example:1")
        assert "BAD_ARGUMENTS" in error, error
        assert "Unexpected character" in error, error
        assert "Connection refused" not in error, error
    finally:
        node1.query("DROP DATABASE IF EXISTS test_hive_host_filter_nul")
