import io

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager
from helpers.s3_tools import prepare_s3_bucket
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1", user_configs=["configs/users.xml"], with_zookeeper=True, with_minio=True
)
node2 = cluster.add_instance(
    "node2", user_configs=["configs/users.xml"], with_zookeeper=True
)

NO_WAIT = {"distributed_ddl_task_timeout": 0}


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        # `URL` reads the objects without credentials.
        prepare_s3_bucket(cluster)
        yield cluster
    finally:
        cluster.shutdown()


def refuse_connections(pm, node, port):
    for ipv6 in [False, True] if node.ipv6_address else [False]:
        pm.add_rule(
            {
                "instance": node,
                "chain": "OUTPUT",
                "destination_port": port,
                "protocol": "tcp",
                "action": "REJECT --reject-with tcp-reset",
                "__ipv6": ipv6,
            }
        )


def create_collection(node, collection, url, credentials, options=""):
    # `URL` refuses the keys with the credentials.
    if credentials:
        options += f", access_key_id = '{cluster.minio_access_key}', secret_access_key = '{cluster.minio_secret_key}'"
    node.query(f"CREATE NAMED COLLECTION {collection} AS url = '{url}'{options}")


# A column list keeps the table function in the definition.
ENGINE_AND_TABLE_FUNCTION = pytest.mark.parametrize(
    "name, definition, credentials",
    [
        pytest.param("engine", "(x UInt64) ENGINE = S3({})", True, id="engine"),
        pytest.param(
            "table_function",
            "(x UInt64) AS s3({}, structure = 'x UInt64')",
            True,
            id="table_function",
        ),
        pytest.param(
            "url_engine", "(x UInt64) ENGINE = URL({})", False, id="url_engine"
        ),
        pytest.param(
            "url_table_function",
            "(x UInt64) AS url({}, structure = 'x UInt64')",
            False,
            id="url_table_function",
        ),
    ],
)


@ENGINE_AND_TABLE_FUNCTION
def test_replica_retries_create_until_format_is_detected(
    started_cluster, name, definition, credentials
):
    # A replica that cannot detect the format of a new table retries the `CREATE`, so it makes the same table as the initiator.
    db = f"db_create_{name}"
    collection = f"nc_create_{name}"
    key = f"create_{name}/data_without_extension"
    started_cluster.minio_client.put_object(
        started_cluster.minio_bucket, key, io.BytesIO(b"1\n2\n"), 4
    )
    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{key}"
    for i, node in enumerate([node1, node2], start=1):
        create_collection(node, collection, url, credentials)
        node.query(
            f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', 's1', 'r{i}')"
        )
    try:
        with PartitionManager() as pm:
            # The endpoint is down for node2 only.
            refuse_connections(pm, node2, started_cluster.minio_port)
            node1.query(f"CREATE TABLE {db}.t {definition.format(collection)}", settings=NO_WAIT)
            assert node1.query(f"SELECT * FROM {db}.t ORDER BY ALL") == "1\n2\n"
            # `S3` logs the address after a colon, `URL` logs it in quotes.
            node2.wait_for_log_line(f"Failed to make request to:? '?{url}")

        assert_eq_with_retry(
            node2,
            f"SELECT * FROM {db}.t ORDER BY ALL",
            "1\n2\n",
            retry_count=120,
            sleep_time=1,
            ignore_error=True,
        )
        assert node2.query(f"SHOW CREATE TABLE {db}.t") == node1.query(
            f"SHOW CREATE TABLE {db}.t"
        )
    finally:
        for node in [node1, node2]:
            node.query(f"DROP DATABASE IF EXISTS {db} SYNC")
            node.query(f"DROP NAMED COLLECTION IF EXISTS {collection}")


@ENGINE_AND_TABLE_FUNCTION
def test_replica_loads_stored_definition_without_format(
    started_cluster, name, definition, credentials
):
    # A stored definition loads with its format unresolved on a secondary replica too: neither the recovery of a new replica nor
    # `ATTACH TABLE` blocks its DDL queue.
    db = f"db_load_{name}"
    collection = f"nc_load_{name}"
    key = f"load_{name}/data_without_extension"
    data = (started_cluster.minio_bucket, key, io.BytesIO(b"1\n2\n"), 4)
    started_cluster.minio_client.put_object(*data)
    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{key}"
    for node in [node1, node2]:
        create_collection(node, collection, url, credentials, ", format = 'TSV'")
    create_database = f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', 's1', '{{}}')"
    try:
        node1.query(create_database.format("r1"))
        node1.query(f"CREATE TABLE {db}.t {definition.format(collection)}")
        for node in [node1, node2]:
            node.query(f"ALTER NAMED COLLECTION {collection} SET format = 'auto'")
        started_cluster.minio_client.remove_object(started_cluster.minio_bucket, key)

        node2.query(create_database.format("r2"))
        node2.query(f"SYSTEM SYNC DATABASE REPLICA {db}", timeout=60)
        assert node2.query(f"EXISTS TABLE {db}.t") == "1\n"

        node1.query(f"DETACH TABLE {db}.t PERMANENTLY")
        node1.query(f"ATTACH TABLE {db}.t")
        for node in [node1, node2]:
            assert "The data format cannot be detected" in node.query_and_get_error(
                f"SELECT * FROM {db}.t"
            )

        data[2].seek(0)
        started_cluster.minio_client.put_object(*data)
        for node in [node1, node2]:
            assert "run DETACH TABLE" in node.query_and_get_error(
                f"SELECT * FROM {db}.t"
            )
        node1.query(f"DETACH TABLE {db}.t PERMANENTLY")
        node1.query(f"ATTACH TABLE {db}.t")
        for node in [node1, node2]:
            assert node.query(f"SELECT * FROM {db}.t ORDER BY ALL") == "1\n2\n"
    finally:
        for node in [node1, node2]:
            node.query(f"DROP DATABASE IF EXISTS {db} SYNC")
            node.query(f"DROP NAMED COLLECTION IF EXISTS {collection}")
