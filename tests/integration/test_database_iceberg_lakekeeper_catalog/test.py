import os
import requests
import time
import uuid
from urllib.parse import urlsplit

import pandas as pd
import pyarrow as pa
import pytest
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    DoubleType,
    IntegerType,
    NestedField,
    StringType,
)

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import minio_secret_key, minio_access_key
from helpers.mock_servers import start_mock_servers
from helpers.test_tools import TSV, csv_compare, wait_condition

BASE_URL = "http://lakekeeper:8181/catalog"
# Vended credentials are cached until 60 seconds before they expire, so the ones passed
# through this proxy stay cached for 10 seconds, well below the default cache TTL.
PROXY_PORT = 8182
PROXY_CREDENTIALS_EXPIRE_IN_MS = 70_000
PROXY_URL = f"http://localhost:{PROXY_PORT}/catalog"
CATALOG_NAME = "demo"
WAREHOUSE_NAME = "demo"


def get_lakekeeper_local_url(cluster):
    return f"http://localhost:{cluster.iceberg_rest_catalog_port}"

DEFAULT_CREATE_TABLE = "CREATE TABLE {}.`{}.{}`\n(\n    `id` Nullable(Float64),\n    `data` Nullable(String)\n)\nENGINE = Iceberg('http://minio1:9001/warehouse-rest/data/', 'minio', '[HIDDEN]')\n"


def create_warehouse(cluster, minio_ip, minio_port):
    minio_endpoint = f"http://{minio_ip}:{minio_port}"

    warehouse_data = {
        "warehouse-name": "demo",
        "project-id": "00000000-0000-0000-0000-000000000000",
        "storage-profile": {
            "type": "s3",
            "bucket": "warehouse-rest",
            "key-prefix": "",
            "assume-role-arn": None,
            "endpoint": minio_endpoint,
            "region": "local-01",
            "path-style-access": True,
            "flavor": "minio",
            "sts-enabled": True
        },
        "storage-credential": {
            "type": "s3",
            "credential-type": "access-key",
            "aws-access-key-id": "minio",
            "aws-secret-access-key": "ClickHouse_Minio_P@ssw0rd"
        }
    }

    try:
        response = requests.post(
            f"{get_lakekeeper_local_url(cluster)}/management/v1/warehouse",
            headers={"Content-Type": "application/json"},
            json=warehouse_data,
            timeout=30
        )

        if response.status_code == 201:
            pass
        elif response.status_code == 409:
            pass
        else:
            response.raise_for_status()

    except requests.exceptions.RequestException:
        raise


def load_catalog_impl(started_cluster):
    minio_ip = started_cluster.minio_ip
    minio_port = started_cluster.minio_port
    s3_endpoint = f"http://{minio_ip}:{minio_port}"

    return RestCatalog(
        name="my_catalog",
        warehouse=WAREHOUSE_NAME,
        uri=f"{get_lakekeeper_local_url(started_cluster)}/catalog",
        token="dummy",
        **{
            "s3.endpoint": s3_endpoint,
            "s3.access-key-id": minio_access_key,
            "s3.secret-access-key": minio_secret_key,
        },
    )


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "node1",
            main_configs=[],
            user_configs=[],
            stay_alive=True,
            with_iceberg_catalog=True,
            extra_parameters={
                "docker_compose_file_name": "docker_compose_iceberg_lakekeeper_catalog.yml"
            },
        )

        cluster.start()

        time.sleep(15)

        minio_ip = cluster.minio_ip
        minio_port = cluster.minio_port
        create_warehouse(cluster, minio_ip, minio_port)
        start_mock_servers(
            cluster,
            os.path.dirname(__file__),
            [("rest_catalog_proxy.py", "node1", PROXY_PORT, [str(PROXY_CREDENTIALS_EXPIRE_IN_MS)])],
        )

        yield cluster

    finally:
        cluster.shutdown()

def test_list_tables(started_cluster):
    node = started_cluster.instances["node1"]

    namespace_prefix = f"clickhouse_{uuid.uuid4().hex[:8]}"
    namespace_1 = f"{namespace_prefix}_testA"
    namespace_2 = f"{namespace_prefix}_testB"
    namespace_1_tables = ["tableA", "tableB"]
    namespace_2_tables = ["tableC", "tableD"]

    catalog = load_catalog_impl(started_cluster)

    for namespace in [namespace_1, namespace_2]:
        catalog.create_namespace((namespace,))

    for namespace in [namespace_1, namespace_2]:
        assert len(catalog.list_tables((namespace,))) == 0

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    tables_list = ""
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=DoubleType(), required=False),
        NestedField(field_id=2, name="data", field_type=StringType(), required=False),
    )

    for table in namespace_1_tables:
        catalog.create_table(
            (namespace_1, table),
            schema=schema,
            properties={"write.metadata.compression-codec": "none"},
        )
        if len(tables_list) > 0:
            tables_list += "\n"
        tables_list += f"{namespace_1}.{table}"

    for table in namespace_2_tables:
        catalog.create_table(
            (namespace_2, table),
            schema=schema,
            properties={"write.metadata.compression-codec": "none"},
        )
        if len(tables_list) > 0:
            tables_list += "\n"
        tables_list += f"{namespace_2}.{table}"

    # Verify tables were created via PyIceberg
    assert len(catalog.list_tables((namespace_1,))) == 2
    assert len(catalog.list_tables((namespace_2,))) == 2

    assert (
        tables_list
        == node.query(
            f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' and name ILIKE '{namespace_prefix}%' ORDER BY name SETTINGS show_data_lake_catalogs_in_system_tables = true"
        ).strip()
    )


def test_select(started_cluster):
    """Test select operations with Lakekeeper catalog"""

    node = started_cluster.instances["node1"]

    catalog = load_catalog_impl(started_cluster)

    test_ref = f"test_select_{uuid.uuid4().hex[:8]}"
    test_namespace = (f"{test_ref}_namespace",)
    existing_namespaces = catalog.list_namespaces()

    if test_namespace not in existing_namespaces:
        catalog.create_namespace(test_namespace)

    test_table_name = f"{test_ref}_table"
    test_table_identifier = test_namespace + (test_table_name,)

    try:
        existing_tables = catalog.list_tables(namespace=test_namespace)

        if test_table_identifier in existing_tables:
            catalog.drop_table(test_table_identifier)
    except Exception:
        pass

    simple_schema = Schema(
        NestedField(field_id=1, name="id", field_type=DoubleType(), required=False),
        NestedField(field_id=2, name="data", field_type=StringType(), required=False),
    )

    table = catalog.create_table(
        test_table_identifier,
        schema=simple_schema,
        properties={"write.metadata.compression-codec": "none"},
    )

    df = pd.DataFrame(
        {
            "id": [1.0, 2.0, 3.0, 4.0, 5.0],
            "data": ["hello", "world", "from", "lakekeeper", "test"],
        }
    )

    pa_df = pa.Table.from_pandas(df)

    table.append(pa_df)

    scan_result = table.scan().to_pandas()

    assert len(scan_result) == 5
    assert list(scan_result["id"]) == [1.0, 2.0, 3.0, 4.0, 5.0]
    assert list(scan_result["data"]) == ["hello", "world", "from", "lakekeeper", "test"]

    catalog.list_namespaces()

    catalog.list_tables(namespace=test_namespace)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    assert int(node.query(f"SELECT count(*) FROM {CATALOG_NAME}.`{test_namespace[0]}.{test_table_name}`")) == len(scan_result)

    result = node.query(f"SELECT id, data FROM {CATALOG_NAME}.`{test_namespace[0]}.{test_table_name}` ORDER BY id FORMAT TSV")
    expected = TSV("""
1   hello
2	world
3	from
4	lakekeeper
5	test
""")
    assert csv_compare(result, expected), f"got\n{result}\nwant\n{expected}"




def create_clickhouse_iceberg_database(
    started_cluster, node, name, additional_settings={}
):
    settings = {
        "catalog_type": "rest",
        "warehouse": "demo",
        "storage_endpoint": "http://minio1:9001/warehouse-rest",
    }

    settings.update(additional_settings)

    node.query(
        f"""
DROP DATABASE IF EXISTS {name};
SET allow_database_iceberg=true;
CREATE DATABASE {name} ENGINE = DataLakeCatalog('{BASE_URL}', 'minio', '{minio_secret_key}')
SETTINGS {",".join((k+"="+repr(v) for k, v in settings.items()))}
    """
    )
    show_result = node.query(f"SHOW DATABASE {name}")
    assert minio_secret_key not in show_result
    assert "HIDDEN" in show_result


def test_hide_sensitive_info(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_hide_sensitive_info_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    namespace = (root_namespace,)
    catalog = load_catalog_impl(started_cluster)

    existing_namespaces = catalog.list_namespaces()
    if namespace not in existing_namespaces:
        catalog.create_namespace(namespace)

    schema = Schema(
        NestedField(field_id=1, name="id", field_type=DoubleType(), required=False),
        NestedField(field_id=2, name="data", field_type=StringType(), required=False),
    )
    catalog.create_table(
        namespace + (table_name,),
        schema=schema,
        properties={"write.metadata.compression-codec": "none"},
    )

    def check_secret_hidden(secret, additional_settings):
        settings = {
            "catalog_type": "rest",
            "warehouse": "demo",
            "storage_endpoint": "http://minio1:9001/warehouse-rest",
        }
        settings.update(additional_settings)

        node.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME}")
        try:
            node.query(
                f"""SET allow_database_iceberg=true;
CREATE DATABASE {CATALOG_NAME} ENGINE = DataLakeCatalog('{BASE_URL}', 'minio', '{minio_secret_key}')
SETTINGS {",".join((k + "=" + repr(v) for k, v in settings.items()))}"""
            )
        except QueryRuntimeException as e:
            message = str(e).split("\n(query:")[0]
            assert secret not in message, (
                f"Secret {secret!r} leaked into CREATE DATABASE error message"
            )
            assert minio_secret_key not in message, (
                "minio secret key leaked into CREATE DATABASE error message"
            )
            return

        show_result = node.query(f"SHOW CREATE DATABASE {CATALOG_NAME}")
        assert secret not in show_result
        assert minio_secret_key not in show_result

    check_secret_hidden("SECRET_1", {"catalog_credential": "id:SECRET_1"})
    check_secret_hidden("SECRET_2", {"auth_header": "Authorization: SECRET_2"})

def test_tables_with_same_location(started_cluster):

    node = started_cluster.instances["node1"]

    test_ref = f"test_tables_with_same_location_{uuid.uuid4().hex[:8]}"
    namespace = (f"{test_ref}_namespace",)
    catalog = load_catalog_impl(started_cluster)

    table_name = f"{test_ref}_table"
    table_name_2 = f"{test_ref}_table_2"

    existing_namespaces = catalog.list_namespaces()
    if namespace not in existing_namespaces:
        catalog.create_namespace(namespace)

    schema = Schema(
        NestedField(field_id=1, name="id", field_type=DoubleType(), required=False),
        NestedField(field_id=2, name="symbol", field_type=StringType(), required=False),
    )
    table = catalog.create_table(
        namespace + (table_name,),
        schema=schema,
        properties={"write.metadata.compression-codec": "none"},
    )
    table_2 = catalog.create_table(
        namespace + (table_name_2,),
        schema=schema,
        properties={"write.metadata.compression-codec": "none"},
    )

    df1 = pd.DataFrame({"id": [1.0, 2.0, 3.0], "symbol": ["aaa", "aaa", "aaa"]})
    df2 = pd.DataFrame({"id": [1.0, 2.0, 3.0], "symbol": ["bbb", "bbb", "bbb"]})

    table.append(pa.Table.from_pandas(df1))
    table_2.append(pa.Table.from_pandas(df2))

    scan_result_1 = table.scan().to_pandas()
    scan_result_2 = table_2.scan().to_pandas()
    assert len(scan_result_1) == 3
    assert len(scan_result_2) == 3

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    assert 'aaa\naaa\naaa' == node.query(
        f"SELECT symbol FROM {CATALOG_NAME}.`{namespace[0]}.{table_name}`"
    ).strip()
    assert 'bbb\nbbb\nbbb' == node.query(
        f"SELECT symbol FROM {CATALOG_NAME}.`{namespace[0]}.{table_name_2}`"
    ).strip()


def test_static_credentials_when_vended_credentials_disabled(started_cluster):
    """Regression test for the table-read credential wiring in `DatabaseDataLake::tryGetTableImpl`.

    When `vended_credentials = false` and the database engine has no credential
    arguments, static credentials from the database settings (`aws_access_key_id`,
    `aws_secret_access_key`) must be forwarded to the table storage, and the
    catalog-vended credentials refresh callback must not be passed to the object
    storage. Lakekeeper vends working storage credentials, so if the refresh
    callback leaked through, a read with a wrong static pair would fail the first
    request, invoke the callback, silently obtain working vended credentials and
    succeed - defeating both the static pair and the `vended_credentials` setting.
    """
    node = started_cluster.instances["node1"]

    test_ref = f"test_static_creds_{uuid.uuid4().hex[:8]}"
    namespace = (f"{test_ref}_namespace",)
    table_name = f"{test_ref}_table"

    catalog = load_catalog_impl(started_cluster)
    if namespace not in catalog.list_namespaces():
        catalog.create_namespace(namespace)

    schema = Schema(
        NestedField(field_id=1, name="id", field_type=DoubleType(), required=False),
        NestedField(field_id=2, name="data", field_type=StringType(), required=False),
    )
    table = catalog.create_table(
        namespace + (table_name,),
        schema=schema,
        properties={"write.metadata.compression-codec": "none"},
    )
    df = pd.DataFrame({"id": [1.0, 2.0, 3.0], "data": ["a", "b", "c"]})
    table.append(pa.Table.from_pandas(df))

    db_name = f"{test_ref}_db"

    def create_database(secret_access_key):
        node.query(f"DROP DATABASE IF EXISTS {db_name}")
        node.query(
            f"""
            CREATE DATABASE {db_name}
            ENGINE = DataLakeCatalog('{BASE_URL}')
            SETTINGS
                catalog_type = 'rest',
                warehouse = 'demo',
                storage_endpoint = 'http://minio1:9001/warehouse-rest',
                vended_credentials = false,
                aws_access_key_id = 'minio',
                aws_secret_access_key = '{secret_access_key}'
            """,
            settings={"allow_database_iceberg": 1},
        )

    # A wrong static pair must fail the read: the catalog-vended refresh
    # callback must not silently rescue it with working vended credentials.
    # This case runs first so no server-side cache is warmed by a successful
    # read of the same table.
    create_database("wrong_secret_key")
    with pytest.raises(Exception):
        node.query(
            f"SELECT id, data FROM {db_name}.`{namespace[0]}.{table_name}` ORDER BY id"
        )

    # The correct static pair from database settings must be used for the
    # read: without it the object storage requests would be anonymous and
    # rejected by MinIO.
    create_database(minio_secret_key)
    result = node.query(
        f"SELECT id, data FROM {db_name}.`{namespace[0]}.{table_name}` ORDER BY id FORMAT TSV"
    )
    assert result == "1\ta\n2\tb\n3\tc\n", f"unexpected result:\n{result}"

    node.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_create_without_engine_arguments_vended_credentials(started_cluster):
    """A pathless CREATE lets the catalog choose the location and write the first metadata file."""
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_vended_{uuid.uuid4().hex[:8]}"
    namespace = f"{test_ref}_namespace"
    table_name = f"{test_ref}_table"
    db_name = f"{test_ref}_db"

    node.query(
        f"""
        CREATE DATABASE {db_name}
        ENGINE = DataLakeCatalog('{BASE_URL}')
        SETTINGS
            catalog_type = 'rest',
            warehouse = 'demo',
            storage_endpoint = 'http://minio1:9001/warehouse-rest',
            vended_credentials = 1
        """,
        settings={"allow_database_iceberg": 1},
    )
    try:
        node.query(
            f"CREATE TABLE {db_name}.`{namespace}.{table_name}` (id Int64, data String) ENGINE = IcebergS3",
            settings={"allow_experimental_database_iceberg": 1},
        )
        node.query(
            f"CREATE TABLE IF NOT EXISTS {db_name}.`{namespace}.{table_name}` (id Int64, data String) ENGINE = IcebergS3",
            settings={"allow_experimental_database_iceberg": 1},
        )
        with pytest.raises(QueryRuntimeException) as exc:
            node.query(
                f"CREATE TABLE {db_name}.`{namespace}.{table_name}` (id Int64, data String) ENGINE = IcebergS3",
                settings={"allow_experimental_database_iceberg": 1},
            )
        assert "already exists" in str(exc.value), str(exc.value)

        node.query(
            f"INSERT INTO {db_name}.`{namespace}.{table_name}` VALUES (1, 'a'), (2, 'b')",
            settings={"allow_insert_into_iceberg": 1},
        )
        result = node.query(
            f"SELECT id, data FROM {db_name}.`{namespace}.{table_name}` ORDER BY id FORMAT TSV"
        )
        assert result == "1\ta\n2\tb\n", f"unexpected result:\n{result}"

        catalog = load_catalog_impl(started_cluster)
        table = catalog.load_table(f"{namespace}.{table_name}")
        assert table.metadata_location.startswith("s3://warehouse-rest/"), table.metadata_location
        assert table.metadata.location.startswith("s3://warehouse-rest/"), table.metadata.location
    finally:
        node.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_invalid_auth_header_format(started_cluster):
    node = started_cluster.instances["node1"]

    node.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME};")
    with pytest.raises(Exception) as err:
        node.query(
            f"""
            SET allow_database_iceberg = 1;
            CREATE DATABASE {CATALOG_NAME}
            ENGINE = DataLakeCatalog('{BASE_URL}', 'minio', 'dummy')
            SETTINGS
                catalog_type = 'rest',
                warehouse = 'demo',
                auth_header = 'wrong.header'
            """
        )
    assert "Invalid auth header format" in str(err.value)


def get_credentials_profile_events(node, query_id):
    node.query("SYSTEM FLUSH LOGS")
    result = node.query(
        "SELECT ProfileEvents['DataLakeRestCatalogCredentialsVended'], "
        "ProfileEvents['DataLakeRestCatalogCredentialsCacheHits'] "
        f"FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
    )
    return tuple(int(value) for value in result.split())


def create_int_table(catalog, namespace, table_name, rows=1):
    if namespace not in catalog.list_namespaces():
        catalog.create_namespace(namespace)
    table = catalog.create_table(
        namespace + (table_name,),
        schema=Schema(NestedField(field_id=1, name="id", field_type=IntegerType(), required=False)),
        properties={"write.metadata.compression-codec": "none"},
    )
    table.append(pa.table({"id": pa.array(range(rows), type=pa.int32())}))


def test_vended_credentials_cache_disabled(started_cluster):
    node = started_cluster.instances["node1"]
    catalog = load_catalog_impl(started_cluster)

    test_ref = f"test_vended_credentials_cache_disabled_{uuid.uuid4().hex[:8]}"
    namespace = (f"{test_ref}_namespace",)
    table_name = f"{test_ref}_table"
    db_name = f"{test_ref}_database"

    create_int_table(catalog, namespace, table_name)
    create_clickhouse_iceberg_database(
        started_cluster, node, db_name,
        additional_settings={"vended_credentials_cache_ttl": 0},
    )
    query = f"SELECT count() FROM {db_name}.`{namespace[0]}.{table_name}`"

    for attempt in range(2):
        qid = f"{test_ref}-{attempt}"
        node.query(query, query_id=qid)
        vended, hits = get_credentials_profile_events(node, qid)
        assert vended >= 1 and hits == 0


def test_vended_credentials_cache_invalidated_on_table_replace(started_cluster):
    node = started_cluster.instances["node1"]
    catalog = load_catalog_impl(started_cluster)

    test_ref = f"test_vended_credentials_cache_replace_{uuid.uuid4().hex[:8]}"
    namespace = (f"{test_ref}_namespace",)
    table_name = f"{test_ref}_table"
    db_name = f"{test_ref}_database"

    create_int_table(catalog, namespace, table_name)
    create_clickhouse_iceberg_database(started_cluster, node, db_name)
    query = f"SELECT count() FROM {db_name}.`{namespace[0]}.{table_name}`"

    node.query(query)
    qid = f"{test_ref}-2"
    node.query(query, query_id=qid)
    vended, hits = get_credentials_profile_events(node, qid)
    assert vended == 0 and hits >= 1

    catalog.drop_table(namespace + (table_name,))
    create_int_table(catalog, namespace, table_name, rows=2)

    qid = f"{test_ref}-3"
    assert node.query(query, query_id=qid).strip() == "2"
    vended, _ = get_credentials_profile_events(node, qid)
    assert vended >= 1

    qid = f"{test_ref}-4"
    node.query(query, query_id=qid)
    vended, hits = get_credentials_profile_events(node, qid)
    assert vended == 0 and hits >= 1


def test_vended_credentials_cache_cleared_on_auth_change(started_cluster):
    node = started_cluster.instances["node1"]
    catalog = load_catalog_impl(started_cluster)

    test_ref = f"test_vended_credentials_cache_auth_{uuid.uuid4().hex[:8]}"
    namespace = (f"{test_ref}_namespace",)
    table_name = f"{test_ref}_table"
    db_name = f"{test_ref}_database"

    create_int_table(catalog, namespace, table_name)

    node.query(f"DROP DATABASE IF EXISTS {db_name}")
    node.query(
        f"""
        CREATE DATABASE {db_name}
        ENGINE = DataLakeCatalog('{BASE_URL}')
        SETTINGS
            catalog_type = 'rest',
            warehouse = 'demo',
            storage_endpoint = 'http://minio1:9001/warehouse-rest',
            auth_header = 'Authorization: Bearer initial_dummy'
        """,
        settings={"allow_experimental_database_iceberg": 1},
    )

    query = f"SELECT count() FROM {db_name}.`{namespace[0]}.{table_name}`"

    node.query(query)
    qid = f"{test_ref}-2"
    node.query(query, query_id=qid)
    vended, hits = get_credentials_profile_events(node, qid)
    assert vended == 0 and hits >= 1

    node.query(
        f"ALTER DATABASE {db_name} MODIFY SETTING auth_header = 'Authorization: Bearer altered_dummy'"
    )

    qid = f"{test_ref}-3"
    node.query(query, query_id=qid)
    vended, _ = get_credentials_profile_events(node, qid)
    assert vended >= 1

    node.query(f"DROP DATABASE IF EXISTS {db_name}")


def wait_for_credentials_vend(node, query, test_ref, timeout):
    deadline = time.monotonic() + timeout
    attempt = 0
    while time.monotonic() < deadline:
        attempt += 1
        qid = f"{test_ref}-poll-{attempt}"
        node.query(query, query_id=qid)
        vended, _ = get_credentials_profile_events(node, qid)
        if vended >= 1:
            return
        time.sleep(1)
    assert False, f"Credentials were not vended again within {timeout} seconds"


def test_vended_credentials_cache_expires_after_ttl(started_cluster):
    node = started_cluster.instances["node1"]
    catalog = load_catalog_impl(started_cluster)

    test_ref = f"test_vended_credentials_cache_ttl_{uuid.uuid4().hex[:8]}"
    namespace = (f"{test_ref}_namespace",)
    table_name = f"{test_ref}_table"
    db_name = f"{test_ref}_database"

    create_int_table(catalog, namespace, table_name)
    create_clickhouse_iceberg_database(
        started_cluster, node, db_name,
        additional_settings={"vended_credentials_cache_ttl": 10},
    )
    query = f"SELECT count() FROM {db_name}.`{namespace[0]}.{table_name}`"

    node.query(query)
    qid = f"{test_ref}-2"
    node.query(query, query_id=qid)
    vended, hits = get_credentials_profile_events(node, qid)
    assert vended == 0 and hits >= 1

    wait_for_credentials_vend(node, query, test_ref, timeout=60)

    node.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_vended_credentials_cache_capped_by_token_expiry(started_cluster):
    node = started_cluster.instances["node1"]
    catalog = load_catalog_impl(started_cluster)

    test_ref = f"test_vended_credentials_cache_expiry_{uuid.uuid4().hex[:8]}"
    namespace = (f"{test_ref}_namespace",)
    table_name = f"{test_ref}_table"
    db_name = f"{test_ref}_database"

    create_int_table(catalog, namespace, table_name)

    node.query(f"DROP DATABASE IF EXISTS {db_name}")
    node.query(
        f"""
        CREATE DATABASE {db_name}
        ENGINE = DataLakeCatalog('{PROXY_URL}')
        SETTINGS
            catalog_type = 'rest',
            warehouse = 'demo',
            storage_endpoint = 'http://minio1:9001/warehouse-rest'
        """,
        settings={"allow_experimental_database_iceberg": 1},
    )
    query = f"SELECT count() FROM {db_name}.`{namespace[0]}.{table_name}`"

    node.query(query)
    qid = f"{test_ref}-2"
    node.query(query, query_id=qid)
    vended, hits = get_credentials_profile_events(node, qid)
    assert vended == 0 and hits >= 1

    wait_for_credentials_vend(node, query, test_ref, timeout=60)

    node.query(f"DROP DATABASE IF EXISTS {db_name}")


@pytest.mark.parametrize("depth", [1, 2])
def test_namespace_writes(started_cluster, depth):
    node = started_cluster.instances["node1"]
    catalog = load_catalog_impl(started_cluster)
    suffix = uuid.uuid4().hex
    namespace = (f"writes_{suffix}", "raw")[:depth]
    # The catalog reports the warehouse root as the location of every namespace, so table names must be unique.
    table_name = f"events_{suffix}"
    db = "namespace_writes"
    table = f"{db}.`{'.'.join(namespace)}.{table_name}`"
    identifier = namespace + (table_name,)
    settings = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}

    if depth > 1:
        catalog.create_namespace(namespace[:1])
    create_clickhouse_iceberg_database(started_cluster, node, db)
    try:
        node.query(
            f"CREATE TABLE {table} (id Int32) ENGINE = Iceberg",
            settings=settings,
        )
        assert identifier in catalog.list_tables(namespace)
        assert table_name in node.query(f"SHOW TABLES FROM {db}")

        node.query(f"INSERT INTO {table} VALUES (1)", settings=settings)
        node.query(
            f"ALTER TABLE {table} ADD COLUMN data Nullable(String)",
            settings=settings,
        )
        assert "data" in catalog.load_table(identifier).schema().column_names
        node.query(f"INSERT INTO {table} VALUES (2, 'new')", settings=settings)

        metadata = catalog.load_table(identifier).metadata
        assert len(metadata.snapshots) == 2
        current = metadata.current_snapshot_id
        expired = next(s.snapshot_id for s in metadata.snapshots if s.snapshot_id != current)
        node.query(
            f"ALTER TABLE {table} EXECUTE expire_snapshots("
            f"snapshot_ids = [{expired}])",
            settings={**settings, "allow_experimental_expire_snapshots": 1},
        )
        assert [s.snapshot_id for s in catalog.load_table(identifier).metadata.snapshots] == [current]
        assert node.query(f"SELECT id, data FROM {table} ORDER BY id") == "1\t\\N\n2\tnew\n"
        node.query(f"DROP TABLE {table}", settings=settings)
        assert identifier not in catalog.list_tables(namespace)
    finally:
        node.query(f"DROP DATABASE {db}")


@pytest.fixture
def commit_response_proxy(started_cluster):
    node = started_cluster.instances["node1"]
    port = 18081
    proxy_path = "/var/lib/clickhouse/commit_response_proxy.py"
    proxy_log = "/var/lib/clickhouse/commit_response_proxy.log"
    node.copy_file_to_container(
        os.path.join(os.path.dirname(__file__), "commit_response_proxy.py"), proxy_path
    )
    node.exec_in_container(
        ["bash", "-c", f"python3 {proxy_path} {port} > {proxy_log} 2>&1 & echo $! > {proxy_path}.pid"]
    )
    control_url = f"http://{node.ip_address}:{port}/control"

    def ready():
        try:
            return requests.get(f"{control_url}/ready", timeout=1).status_code == 200
        except requests.ConnectionError:
            return False

    try:
        wait_condition(ready, bool, max_attempts=100)
        yield f"http://localhost:{port}/catalog", control_url
    finally:
        try:
            requests.post(f"{control_url}/release", timeout=5).raise_for_status()
        finally:
            node.exec_in_container(
                ["bash", "-c", f"kill $(cat {proxy_path}.pid)"], nothrow=True
            )


@pytest.mark.parametrize(
    "response_mode,readback_mode,operation",
    [
        ("drop", "normal", "insert"),
        ("server_error", "normal", "insert"),
        ("drop", "superseded", "insert"),
        ("drop", "read_error", "insert"),
        ("drop", "missing", "insert"),
        ("drop", "mismatch", "insert"),
        # Force a replay before allowing reconciliation.
        ("drop", "read_error_once", "insert"),
        # A later rejection must not authorize cleanup of an earlier commit.
        ("replay_reject", "read_error", "insert"),
        ("replay_unavailable", "read_error", "insert"),
        ("drop", "read_error", "mutation"),
        ("drop", "read_error", "compaction"),
        ("drop", "read_error", "drop_partition"),
    ],
)
def test_preserves_files_after_lost_commit_response(
    started_cluster, commit_response_proxy, response_mode, readback_mode, operation
):
    node = started_cluster.instances["node1"]
    catalog = load_catalog_impl(started_cluster)
    proxy_url, control_url = commit_response_proxy
    suffix = uuid.uuid4().hex
    namespace = f"lost_commit_{suffix}"
    database = f"lost_commit_{suffix}"
    identifier = (namespace, "events")
    table_name = f"{database}.`{namespace}.events`"
    settings = {
        "allow_insert_into_iceberg": 1,
        "write_full_path_in_iceberg_metadata": 1,
    }
    cancel = response_mode == "replay_unavailable"
    if cancel:
        settings["async_insert"] = 0
    query_id = f"lost_commit_{suffix}"
    node.query(
        f"CREATE DATABASE {database} ENGINE = DataLakeCatalog("
        f"'{proxy_url}', 'minio', '{minio_secret_key}') "
        "SETTINGS catalog_type = 'rest', warehouse = 'demo', "
        "storage_endpoint = 'http://minio1:9001/warehouse-rest'",
        settings={"allow_database_iceberg": 1},
    )
    insert = None
    try:
        partition = "PARTITION BY id" if operation == "drop_partition" else ""
        node.query(
            f"CREATE TABLE {table_name} (id Int32) ENGINE = Iceberg {partition}",
            settings=settings,
        )
        node.query(f"INSERT INTO {table_name} VALUES (1)", settings=settings)
        assert node.query(f"SELECT id FROM {table_name}") == "1\n"
        if operation != "insert":
            node.query(f"INSERT INTO {table_name} VALUES (2)", settings=settings)
        baseline_id = catalog.load_table(identifier).metadata.current_snapshot_id

        # Intercept the next snapshot commit for this table.
        requests.post(
            f"{control_url}/arm",
            json={
                "identifier": {"namespace": [namespace], "name": "events"},
                "response_mode": response_mode,
                "readback_mode": readback_mode,
            },
            timeout=5,
        ).raise_for_status()
        queries = {
            "insert": f"INSERT INTO {table_name} VALUES (2)",
            "mutation": f"ALTER TABLE {table_name} DELETE WHERE id = 2",
            "compaction": (
                f"OPTIMIZE TABLE {table_name} MANIFEST SETTINGS "
                "allow_experimental_iceberg_compaction = 1, iceberg_manifest_min_count_to_compact = 1"
            ),
            "drop_partition": f"ALTER TABLE {table_name} DROP PARTITION 2",
        }
        insert = node.get_query_request(
            queries[operation], settings=settings, timeout=180, query_id=query_id
        )
        # waits until the proxy has forwarded that commit to the catalog
        response = requests.get(f"{control_url}/committed", timeout=65)
        response.raise_for_status()
        attempted_snapshot = response.json()
        # NOTE: at this point the catalog has committed the new snapshot, while
        #       ClickHouse is still waiting.
        snapshot_id = attempted_snapshot["snapshot-id"]
        assert snapshot_id != baseline_id

        # Read directly from the real catalog while ClickHouse still awaits its response.
        committed_table = catalog.load_table(identifier)
        assert committed_table.metadata.current_snapshot_id == snapshot_id
        snapshot = committed_table.current_snapshot()
        assert snapshot.manifest_list == attempted_snapshot["manifest-list"]
        referenced = {snapshot.manifest_list}
        referenced.update(manifest.manifest_path for manifest in snapshot.manifests(committed_table.io))
        for task in committed_table.scan().plan_files():
            referenced.add(task.file.file_path)
            referenced.update(file.file_path for file in task.delete_files)

        def missing_files():
            return sorted(path for path in referenced if not committed_table.io.new_input(path).exists())

        assert not missing_files(), "Committed files must exist before dropping the response"
        expected_ids = [1] if operation in {"mutation", "drop_partition"} else [1, 2]
        assert sorted(committed_table.scan().to_arrow().column("id").to_pylist()) == expected_ids

        expected_snapshot_id = snapshot_id
        if readback_mode == "superseded":
            node.query(f"INSERT INTO {table_name} VALUES (3)", settings=settings)
            expected_ids.append(3)
            expected_snapshot_id = catalog.load_table(identifier).metadata.current_snapshot_id
            assert expected_snapshot_id != snapshot_id

        # Release the injected failure after verifying the committed files.
        requests.post(f"{control_url}/release", timeout=5).raise_for_status()
        if cancel:
            # The eighth failure starts the default ten-second backoff.
            node.wait_for_log_line(
                f"Retrying Iceberg commit for {namespace}.events after attempt 8/10", timeout=60
            )
            counts = requests.get(f"{control_url}/counts", timeout=5)
            counts.raise_for_status()
            attempts = counts.json()["attempts"]
            assert attempts == 8, counts.json()
            node.query(f"KILL QUERY WHERE query_id = '{query_id}' SYNC", timeout=5)
        _, insert_error = insert.get_answer_and_error()
        insert = None
        if cancel:
            assert (
                "QUERY_WAS_CANCELLED" in insert_error
                or "ICEBERG_COMMIT_STATE_UNKNOWN" in insert_error
            ), insert_error
        elif readback_mode in {"read_error", "missing", "mismatch"}:
            assert "ICEBERG_COMMIT_STATE_UNKNOWN" in insert_error, insert_error
        else:
            assert not insert_error, insert_error
        counts = requests.get(f"{control_url}/counts", timeout=5)
        counts.raise_for_status()
        counts = counts.json()
        if cancel:
            assert counts["attempts"] == attempts, counts
        elif readback_mode in {"read_error", "missing", "mismatch", "read_error_once"}:
            assert counts["attempts"] == 2, counts
            expected_status = 400 if response_mode == "replay_reject" else 409
            assert counts["statuses"] == [expected_status], counts
            assert counts["reads"] == 2, counts
        requests.post(f"{control_url}/reset", timeout=5).raise_for_status()
        current = catalog.load_table(identifier)
        assert current.metadata.current_snapshot_id == expected_snapshot_id
        missing = missing_files()
        read_result, read_error = node.get_query_request(
            f"SELECT id FROM {table_name} ORDER BY id", timeout=60
        ).get_answer_and_error()
        assert not missing, (
            f"Snapshot {snapshot_id} remains committed, but ClickHouse deleted its "
            f"referenced files after losing the commit response: {missing}. "
            f"Insert error: {insert_error}\nRead error: {read_error}"
        )
        assert not read_error, f"Reading committed snapshot {snapshot_id} failed: {read_error}"
        assert read_result == "".join(f"{value}\n" for value in expected_ids)
        assert sorted(current.scan().to_arrow().column("id").to_pylist()) == expected_ids
    finally:
        requests.post(f"{control_url}/release", timeout=5).raise_for_status()
        if insert is not None:
            insert.get_answer_and_error()
        requests.post(f"{control_url}/reset", timeout=5).raise_for_status()
        node.query(f"DROP DATABASE {database}")


def test_insert_retries_before_commit(started_cluster, commit_response_proxy):
    node = started_cluster.instances["node1"]
    catalog = load_catalog_impl(started_cluster)
    proxy_url, control_url = commit_response_proxy
    namespace = f"retry_commit_{uuid.uuid4().hex}"
    database = namespace
    table_name = f"{database}.`{namespace}.events`"
    settings = {
        "allow_insert_into_iceberg": 1,
        "write_full_path_in_iceberg_metadata": 1,
        "async_insert": 0,
    }
    node.query(
        f"CREATE DATABASE {database} ENGINE = DataLakeCatalog("
        f"'{proxy_url}', 'minio', '{minio_secret_key}') "
        "SETTINGS catalog_type = 'rest', warehouse = 'demo', "
        "storage_endpoint = 'http://minio1:9001/warehouse-rest'",
        settings={"allow_database_iceberg": 1},
    )
    try:
        node.query(f"CREATE TABLE {table_name} (id Int32) ENGINE = Iceberg", settings=settings)
        node.query(f"INSERT INTO {table_name} VALUES (1)", settings=settings)
        requests.post(
            f"{control_url}/arm",
            json={
                "identifier": {"namespace": [namespace], "name": "events"},
                "response_mode": "unavailable",
            },
            timeout=5,
        ).raise_for_status()
        requests.post(f"{control_url}/release", timeout=5).raise_for_status()
        node.query(f"INSERT INTO {table_name} VALUES (2)", settings=settings)

        counts = requests.get(f"{control_url}/counts", timeout=5)
        counts.raise_for_status()
        assert counts.json() == {"attempts": 2, "statuses": [503, 200], "reads": 1}
        attempted = requests.get(f"{control_url}/intercepted", timeout=5)
        attempted.raise_for_status()
        table = catalog.load_table((namespace, "events"))
        assert table.metadata.current_snapshot_id == attempted.json()["snapshot-id"]
        assert len(table.metadata.snapshots) == 2
        assert sorted(table.scan().to_arrow().column("id").to_pylist()) == [1, 2]
        assert node.query(f"SELECT id FROM {table_name} ORDER BY id") == "1\n2\n"
    finally:
        requests.post(f"{control_url}/reset", timeout=5).raise_for_status()
        node.query(f"DROP DATABASE {database}")


def test_insert_cleans_files_after_rejected_commit(started_cluster, commit_response_proxy):
    node = started_cluster.instances["node1"]
    catalog = load_catalog_impl(started_cluster)
    proxy_url, control_url = commit_response_proxy
    namespace = f"rejected_commit_{uuid.uuid4().hex}"
    database = namespace
    identifier = (namespace, "events")
    table_name = f"{database}.`{namespace}.events`"
    settings = {
        "allow_insert_into_iceberg": 1,
        "write_full_path_in_iceberg_metadata": 1,
        "async_insert": 0,
    }
    node.query(
        f"CREATE DATABASE {database} ENGINE = DataLakeCatalog("
        f"'{proxy_url}', 'minio', '{minio_secret_key}') "
        "SETTINGS catalog_type = 'rest', warehouse = 'demo', "
        "storage_endpoint = 'http://minio1:9001/warehouse-rest'",
        settings={"allow_database_iceberg": 1},
    )
    insert = None
    try:
        node.query(
            f"CREATE TABLE {table_name} (id Int32) ENGINE = Iceberg", settings=settings
        )
        node.query(f"INSERT INTO {table_name} VALUES (1)", settings=settings)
        baseline = catalog.load_table(identifier)
        baseline_id = baseline.metadata.current_snapshot_id
        location = urlsplit(baseline.metadata.location)

        def table_files():
            return {
                obj.object_name
                for obj in started_cluster.minio_client.list_objects(
                    location.netloc,
                    prefix=location.path.lstrip("/").rstrip("/") + "/",
                    recursive=True,
                )
            }

        baseline_files = table_files()
        requests.post(
            f"{control_url}/arm",
            json={
                "identifier": {"namespace": [namespace], "name": "events"},
                "response_mode": "reject",
            },
            timeout=5,
        ).raise_for_status()
        insert = node.get_query_request(
            f"INSERT INTO {table_name} VALUES (2)", settings=settings, timeout=180
        )
        response = requests.get(f"{control_url}/intercepted", timeout=65)
        response.raise_for_status()
        attempted_snapshot_id = response.json()["snapshot-id"]
        assert attempted_snapshot_id != baseline_id
        uploaded_files = table_files() - baseline_files
        assert any(path.endswith(".parquet") for path in uploaded_files)
        assert any(path.endswith(".avro") for path in uploaded_files)

        requests.post(f"{control_url}/release", timeout=5).raise_for_status()
        _, error = insert.get_answer_and_error()
        insert = None
        assert "Injected commit rejection" in error
        assert "ICEBERG_COMMIT_REJECTED" in error
        counts = requests.get(f"{control_url}/counts", timeout=5)
        counts.raise_for_status()
        assert counts.json() == {"attempts": 1, "statuses": [400], "reads": 0}
        assert catalog.load_table(identifier).metadata.current_snapshot_id == baseline_id
        assert not uploaded_files.intersection(table_files())
        assert node.query(f"SELECT id FROM {table_name} ORDER BY id") == "1\n"
    finally:
        requests.post(f"{control_url}/release", timeout=5).raise_for_status()
        if insert is not None:
            insert.get_answer_and_error()
        node.query(f"DROP DATABASE {database}")
