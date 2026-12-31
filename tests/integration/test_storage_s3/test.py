import gzip
import io
import json
import logging
import os
import random
import time
import uuid


import pytest
from pathlib import Path

import helpers.client
from helpers.cluster import (
    CLICKHOUSE_CI_MIN_TESTED_VERSION,
    ClickHouseCluster,
)
from helpers.config_cluster import minio_secret_key
from helpers.mock_servers import start_mock_servers
from helpers.s3_tools import prepare_s3_bucket
from helpers.test_tools import assert_eq_with_retry, exec_query_with_retry
from helpers.s3_queue_common import generate_random_string

from minio.commonconfig import Tags
from minio.versioningconfig import ENABLED, VersioningConfig

MINIO_INTERNAL_PORT = 9001

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
CONFIG_DIR = os.path.join(os.path.dirname(os.path.realpath(__file__)), "configs")
S3_DATA = [
    "minio_data/archive1.tar",
    "minio_data/archive2.tar",
    "minio_data/archive3.tar.gz",
]


def put_s3_file_content(started_cluster, bucket, filename, data):
    buf = io.BytesIO(data)
    started_cluster.minio_client.put_object(bucket, filename, buf, len(data))


# Returns content of given S3 file as string.
def get_s3_file_content(started_cluster, bucket, filename, decode=True):
    # type: (ClickHouseCluster, str, str, bool) -> str

    data = started_cluster.minio_client.get_object(bucket, filename)
    data_str = b""
    for chunk in data.stream():
        data_str += chunk
    if decode:
        return data_str.decode()
    return data_str


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "restricted_dummy",
            main_configs=[
                "configs/config_for_test_remote_host_filter.xml",
                "configs/remote_servers.xml",
            ],
            user_configs=["configs/allow_server_credentials.xml"],
            with_minio=True,
        )
        cluster.add_instance(
            "dummy",
            with_minio=True,
            main_configs=[
                "configs/remote_servers.xml",
                "configs/defaultS3.xml",
                "configs/named_collections.xml",
                "configs/schema_cache.xml",
                "configs/blob_log.xml",
                "configs/filesystem_caches.xml",
                "configs/page_cache.xml",
                "configs/text_log.xml",
            ],
            user_configs=[
                "configs/access.xml",
                "configs/users.xml",
                "configs/s3_retry.xml",
                "configs/sync_insert.xml",
                "configs/allow_server_credentials.xml",
            ],
        )
        cluster.add_instance(
            "dummy_without_named_collections",
            with_minio=True,
            stay_alive=True,
            main_configs=[
                "configs/defaultS3.xml",
                "configs/named_collections.xml",
                "configs/schema_cache.xml",
                "configs/requester_pays.xml",
            ],
            user_configs=[
                "configs/access.xml",
                "configs/sync_insert.xml",
            ],
        )
        cluster.add_instance(
            "s3_max_redirects",
            with_minio=True,
            main_configs=["configs/defaultS3.xml"],
            user_configs=[
                "configs/s3_max_redirects.xml",
                "configs/s3_retry.xml",
                "configs/sync_insert.xml",
                "configs/allow_server_credentials.xml",
            ],
        )
        cluster.add_instance(
            "s3_non_default",
            with_minio=True,
            main_configs=["configs/forbid_request_payer.xml"],
            user_configs=["configs/allow_server_credentials.xml"],
        )
        cluster.add_instance(
            "s3_with_environment_credentials",
            with_minio=True,
            env_variables={
                "AWS_ACCESS_KEY_ID": "minio",
                "AWS_SECRET_ACCESS_KEY": "ClickHouse_Minio_P@ssw0rd",
            },
            main_configs=["configs/use_environment_credentials.xml"],
            user_configs=["configs/sync_insert.xml", "configs/allow_server_credentials.xml"],
        )
        # Same as above (ambient/environment credentials available, global <s3> use_environment_credentials),
        # but WITHOUT allow_server_credentials.xml, so the default restriction applies. Used to exercise the
        # anonymous metadata-load fallback on restart. stay_alive lets the test restart the server.
        cluster.add_instance(
            "s3_environment_credentials_restricted",
            with_minio=True,
            env_variables={
                "AWS_ACCESS_KEY_ID": "minio",
                "AWS_SECRET_ACCESS_KEY": "ClickHouse_Minio_P@ssw0rd",
            },
            main_configs=["configs/use_environment_credentials.xml"],
            user_configs=["configs/sync_insert.xml"],
            stay_alive=True,
        )
        # Dedicated node for the dynamic S3 disk reload test. A MergeTree table on a disk that loses access on
        # restart cannot attach (it reads its parts at attach time) and stays in a failed-load state that cannot
        # be dropped without the credentials, so it is kept off the shared restricted node to avoid affecting
        # other tests.
        cluster.add_instance(
            "s3_environment_credentials_restricted_disk",
            with_minio=True,
            env_variables={
                "AWS_ACCESS_KEY_ID": "minio",
                "AWS_SECRET_ACCESS_KEY": "ClickHouse_Minio_P@ssw0rd",
            },
            main_configs=["configs/use_environment_credentials.xml"],
            user_configs=["configs/sync_insert.xml"],
            stay_alive=True,
        )
        # Like s3_environment_credentials_restricted, but with the server setting that exempts
        # `system`-database S3 disks from the restriction (server-internal system-table infrastructure).
        cluster.add_instance(
            "s3_system_table_disk",
            with_minio=True,
            env_variables={
                "AWS_ACCESS_KEY_ID": "minio",
                "AWS_SECRET_ACCESS_KEY": "ClickHouse_Minio_P@ssw0rd",
            },
            main_configs=[
                "configs/use_environment_credentials.xml",
                "configs/allow_system_table_disk_server_credentials.xml",
            ],
            user_configs=["configs/sync_insert.xml"],
            stay_alive=True,
        )
        cluster.add_instance(
            "dummy2",
            with_minio=True,
            main_configs=[
                "configs/remote_servers.xml",
                "configs/defaultS3.xml",
                "configs/named_collections.xml",
                "configs/schema_cache.xml",
                "configs/blob_log.xml",
                "configs/filesystem_caches.xml",
                "configs/test_logging.xml",
            ],
            user_configs=[
                "configs/access.xml",
                "configs/users.xml",
                "configs/s3_retry.xml",
                "configs/process_archives_as_whole_with_cluster.xml",
                "configs/sync_insert.xml",
            ],
        )
        cluster.add_instance(
            "dummy_old",
            with_minio=True,
            with_installed_binary=True,
            image="clickhouse/clickhouse-server",
            tag=CLICKHOUSE_CI_MIN_TESTED_VERSION,
            stay_alive=True,
            main_configs=[
                "configs/remote_servers.xml",
                "configs/defaultS3.xml",
                "configs/named_collections.xml",
                "configs/schema_cache.xml",
                "configs/blob_log.xml",
                "configs/filesystem_caches.xml",
            ],
            user_configs=[
                "configs/access.xml",
                "configs/users.xml",
                "configs/s3_retry.xml",
                "configs/sync_insert.xml",
            ],
        )

        logging.info("Starting cluster...")
        cluster.start()
        logging.info("Cluster started")

        prepare_s3_bucket(cluster)
        logging.info("S3 bucket created")
        run_s3_mocks(cluster)

        for file in S3_DATA:
            cluster.minio_client.fput_object(
                bucket_name=cluster.minio_bucket,
                object_name=file,
                file_path=os.path.join(SCRIPT_DIR, file),
            )

        yield cluster
    finally:
        cluster.shutdown()


def run_query(instance, query, *args, **kwargs):
    logging.info("Running query '{}'...".format(query))
    result = instance.query(query, *args, **kwargs)
    logging.info("Query finished")

    return result


# Test simple put. Also checks that wrong credentials produce an error with every compression method.
@pytest.mark.parametrize(
    "maybe_auth,positive,compression",
    [
        pytest.param("", True, "auto", id="positive"),
        pytest.param(
            f"'minio','{minio_secret_key}',", True, "auto", id="auth_positive"
        ),
        pytest.param("'wrongid','wrongkey',", False, "auto", id="auto"),
        pytest.param("'wrongid','wrongkey',", False, "gzip", id="gzip"),
        pytest.param("'wrongid','wrongkey',", False, "deflate", id="deflate"),
        pytest.param("'wrongid','wrongkey',", False, "brotli", id="brotli"),
        pytest.param("'wrongid','wrongkey',", False, "xz", id="xz"),
        pytest.param("'wrongid','wrongkey',", False, "zstd", id="zstd"),
    ],
)
def test_put(started_cluster, maybe_auth, positive, compression):
    # type: (ClickHouseCluster, str, bool, str) -> None

    bucket = (
        started_cluster.minio_bucket
        if not maybe_auth
        else started_cluster.minio_restricted_bucket
    )
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    values = "(1, 2, 3), (3, 2, 1), (78, 43, 45)"
    values_csv = "1,2,3\n3,2,1\n78,43,45\n"
    filename = "test.csv"
    put_query = f"""insert into table function s3('http://{started_cluster.minio_ip}:{started_cluster.minio_port}/{bucket}/{filename}',
                    {maybe_auth}'CSV', '{table_format}', '{compression}') settings s3_truncate_on_insert=1 values {values}"""

    try:
        run_query(instance, put_query)
    except helpers.client.QueryRuntimeException:
        if positive:
            raise
    else:
        assert positive
        assert values_csv == get_s3_file_content(started_cluster, bucket, filename)


def test_partition_by(started_cluster):
    id = uuid.uuid4()
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    partition_by = "column3"
    values = "(1, 2, 3), (3, 2, 1), (78, 43, 45)"
    filename = "test_{_partition_id}.csv"
    put_query = f"""INSERT INTO TABLE FUNCTION
        s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/{filename}', 'CSV', '{table_format}', partition_strategy='wildcard')
        PARTITION BY {partition_by} VALUES {values}"""

    run_query(instance, put_query)

    assert "1,2,3\n" == get_s3_file_content(started_cluster, bucket, f"{id}/test_3.csv")
    assert "3,2,1\n" == get_s3_file_content(started_cluster, bucket, f"{id}/test_1.csv")
    assert "78,43,45\n" == get_s3_file_content(
        started_cluster, bucket, f"{id}/test_45.csv"
    )

    filename = "test2_{_partition_id}.csv"
    instance.query(
        f"create table p ({table_format}) engine=S3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/{filename}', 'CSV', partition_strategy='wildcard') partition by column3"
    )
    instance.query(f"insert into p values {values}")
    assert "1,2,3\n" == get_s3_file_content(
        started_cluster, bucket, f"{id}/test2_3.csv"
    )
    assert "3,2,1\n" == get_s3_file_content(
        started_cluster, bucket, f"{id}/test2_1.csv"
    )
    assert "78,43,45\n" == get_s3_file_content(
        started_cluster, bucket, f"{id}/test2_45.csv"
    )

    instance.query("drop table p")


def test_partition_by_string_column(started_cluster):
    id = uuid.uuid4()
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    table_format = "col_num UInt32, col_str String"
    partition_by = "col_str"
    values = "(1, 'foo/bar'), (3, 'йцук'), (78, '你好')"
    filename = "test_{_partition_id}.csv"
    put_query = f"""INSERT INTO TABLE FUNCTION
        s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/{filename}', 'CSV', '{table_format}', partition_strategy='wildcard')
        PARTITION BY {partition_by} VALUES {values}"""

    run_query(instance, put_query)

    assert '1,"foo/bar"\n' == get_s3_file_content(
        started_cluster, bucket, f"{id}/test_foo/bar.csv"
    )
    assert '3,"йцук"\n' == get_s3_file_content(
        started_cluster, bucket, f"{id}/test_йцук.csv"
    )
    assert '78,"你好"\n' == get_s3_file_content(
        started_cluster, bucket, f"{id}/test_你好.csv"
    )


def test_partition_by_const_column(started_cluster):
    id = uuid.uuid4()
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    values = "(1, 2, 3), (3, 2, 1), (78, 43, 45)"
    partition_by = "'88'"
    values_csv = "1,2,3\n3,2,1\n78,43,45\n"
    filename = "test_{_partition_id}.csv"
    put_query = f"""INSERT INTO TABLE FUNCTION
        s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/{filename}', 'CSV', '{table_format}', partition_strategy='wildcard')
        PARTITION BY {partition_by} VALUES {values}"""

    run_query(instance, put_query)

    assert values_csv == get_s3_file_content(
        started_cluster, bucket, f"{id}/test_88.csv"
    )


@pytest.mark.parametrize("special", ["space", "plus"])
def test_get_file_with_special(started_cluster, special):
    symbol = {"space": " ", "plus": "+"}[special]
    urlsafe_symbol = {"space": "%20", "plus": "%2B"}[special]
    auth = f"'minio','{minio_secret_key}',"
    bucket = started_cluster.minio_restricted_bucket
    instance = started_cluster.instances["dummy"]
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    values = [
        [12549, 2463, 19893],
        [64021, 38652, 66703],
        [81611, 39650, 83516],
        [11079, 59507, 61546],
        [51764, 69952, 6876],
        [41165, 90293, 29095],
        [40167, 78432, 48309],
        [81629, 81327, 11855],
        [55852, 21643, 98507],
        [6738, 54643, 41155],
    ]
    values_csv = (
        "\n".join((",".join(map(str, row)) for row in values)) + "\n"
    ).encode()
    filename = f"get_file_with_{special}_{symbol}two.csv"
    put_s3_file_content(started_cluster, bucket, filename, values_csv)

    get_query = f"SELECT * FROM s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/get_file_with_{special}_{urlsafe_symbol}two.csv', {auth}'CSV', '{table_format}') FORMAT TSV"
    assert [
        list(map(int, l.split())) for l in run_query(instance, get_query).splitlines()
    ] == values

    get_query = f"SELECT * FROM s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/get_file_with_{special}*.csv', {auth}'CSV', '{table_format}') FORMAT TSV"
    assert [
        list(map(int, l.split())) for l in run_query(instance, get_query).splitlines()
    ] == values

    get_query = f"SELECT * FROM s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/get_file_with_{special}_{urlsafe_symbol}*.csv', {auth}'CSV', '{table_format}') FORMAT TSV"
    assert [
        list(map(int, l.split())) for l in run_query(instance, get_query).splitlines()
    ] == values


@pytest.mark.parametrize("special", ["space", "plus", "plus2"])
def test_get_path_with_special(started_cluster, special):
    symbol = {"space": "%20", "plus": "%2B", "plus2": "%2B"}[special]
    safe_symbol = {"space": "%20", "plus": "+", "plus2": "%2B"}[special]
    auth = "'minio','{minio_secret_key}',"
    table_format = "column1 String"
    instance = started_cluster.instances["dummy"]
    get_query = f"SELECT * FROM s3('http://resolver:8082/get-my-path/{safe_symbol}.csv', {auth}'CSV', '{table_format}') FORMAT TSV"
    assert run_query(instance, get_query).splitlines() == [f"/{symbol}.csv"]


# The echo mock returns the raw request path it observed, so this asserts the
# on-wire behavior of `enable_url_encoding` regardless of how any S3 server
# decodes paths (stateless CI runs SeaweedFS, which URL-decodes the raw path
# before routing, so 02833_url_without_path_encoding cannot check this there).
def test_url_encoding_on_wire(started_cluster):
    instance = started_cluster.instances["dummy"]

    # With enable_url_encoding=0 the path must reach the server unchanged.
    get_query = "SELECT * FROM url('http://resolver:8082/get-my-path/test%2Fa.csv', 'CSV', 'column1 String') SETTINGS enable_url_encoding=0 FORMAT TSV"
    assert run_query(instance, get_query).splitlines() == ["/test%2Fa.csv"]

    # With enable_url_encoding=1 the path is decoded before sending.
    get_query = "SELECT * FROM url('http://resolver:8082/get-my-path/test%2Fa.csv', 'CSV', 'column1 String') SETTINGS enable_url_encoding=1 FORMAT TSV"
    assert run_query(instance, get_query).splitlines() == ["/test/a.csv"]


# A non-empty object whose key ends with '/' is a legal S3 key shape. SeaweedFS
# stores such a key as a directory and silently drops its content, so stateless
# CI cannot cover it (03271_s3_table_function_asterisk_glob) - the coverage
# lives here on MinIO.
def test_asterisk_glob_non_empty_trailing_slash_object(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]
    id = uuid.uuid4()
    base_url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/trailing_slash_{id}"
    auth = f"'minio', '{minio_secret_key}'"

    run_query(
        instance,
        f"INSERT INTO FUNCTION s3('{base_url}/', {auth}, 'Parquet') SELECT 0 AS num",
    )
    run_query(
        instance,
        f"INSERT INTO FUNCTION s3('{base_url}/file1', {auth}, 'Parquet') SELECT 1 AS num",
    )
    run_query(
        instance,
        f"INSERT INTO FUNCTION s3('{base_url}/file2', {auth}, 'Parquet') SELECT 2 AS num",
    )

    query = f"SELECT * FROM s3('{base_url}/*', {auth}, 'Parquet') ORDER BY ALL SETTINGS s3_skip_empty_files=0"
    assert run_query(instance, query).splitlines() == ["0", "1", "2"]

    query = f"SELECT * FROM s3Cluster(cluster, '{base_url}/*', {auth}, 'Parquet') ORDER BY ALL SETTINGS s3_skip_empty_files=0"
    assert run_query(instance, query).splitlines() == ["0", "1", "2"]


# Test put no data to S3.
@pytest.mark.parametrize(
    "auth", [pytest.param(f"'minio','{minio_secret_key}',", id="minio")]
)
def test_empty_put(started_cluster, auth):
    # type: (ClickHouseCluster, str) -> None
    id = uuid.uuid4()
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"

    drop_empty_table_query = "DROP TABLE IF EXISTS empty_table"
    create_empty_table_query = (
        f"CREATE TABLE empty_table ({table_format}) ENGINE = Null()"
    )

    run_query(instance, drop_empty_table_query)
    run_query(instance, create_empty_table_query)

    filename = "empty_put_test.csv"
    put_query = f"""insert into table function
        s3('http://{started_cluster.minio_ip}:{MINIO_INTERNAL_PORT}/{bucket}/{id}/{filename}', {auth} 'CSV', '{table_format}')
        select * from empty_table"""

    run_query(instance, put_query)

    assert (
        run_query(
            instance,
            f"""select count(*) from
            s3('http://{started_cluster.minio_ip}:{MINIO_INTERNAL_PORT}/{bucket}/{id}/{filename}', {auth} 'CSV', '{table_format}')""",
        )
        == "0\n"
    )


# Test put values in CSV format.
@pytest.mark.parametrize(
    "maybe_auth,positive",
    [
        pytest.param("", True, id="positive"),
        pytest.param(f"'minio', '{minio_secret_key}',", True, id="auth_positive"),
        pytest.param("'wrongid','wrongkey',", False, id="negative"),
    ],
)
def test_put_csv(started_cluster, maybe_auth, positive):
    # type: (ClickHouseCluster, bool, str) -> None

    bucket = (
        started_cluster.minio_bucket
        if not maybe_auth
        else started_cluster.minio_restricted_bucket
    )
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    filename = "test.csv"
    put_query = "insert into table function s3('http://{}:{}/{}/{}', {}'CSV', '{}') settings s3_truncate_on_insert=1 format CSV".format(
        started_cluster.minio_ip,
        MINIO_INTERNAL_PORT,
        bucket,
        filename,
        maybe_auth,
        table_format,
    )
    csv_data = "8,9,16\n11,18,13\n22,14,2\n"

    try:
        run_query(instance, put_query, stdin=csv_data)
    except helpers.client.QueryRuntimeException:
        if positive:
            raise
    else:
        assert positive
        assert csv_data == get_s3_file_content(started_cluster, bucket, filename)


# Test put and get with S3 server redirect.
def test_put_get_with_redirect(started_cluster):
    # type: (ClickHouseCluster) -> None

    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    values = "(1, 1, 1), (1, 1, 1), (11, 11, 11)"
    values_csv = "1,1,1\n1,1,1\n11,11,11\n"
    filename = "test.csv"
    query = "insert into table function s3('http://{}:{}/{}/{}', 'CSV', '{}') settings s3_truncate_on_insert=1 values {}".format(
        started_cluster.minio_redirect_host,
        started_cluster.minio_redirect_port,
        bucket,
        filename,
        table_format,
        values,
    )
    run_query(instance, query)

    assert values_csv == get_s3_file_content(started_cluster, bucket, filename)

    query = "select *, column1*column2*column3 from s3('http://{}:{}/{}/{}', 'CSV', '{}')".format(
        started_cluster.minio_redirect_host,
        started_cluster.minio_redirect_port,
        bucket,
        filename,
        table_format,
    )
    stdout = run_query(instance, query)

    assert list(map(str.split, stdout.splitlines())) == [
        ["1", "1", "1", "1"],
        ["1", "1", "1", "1"],
        ["11", "11", "11", "1331"],
    ]


# Test put with restricted S3 server redirect.
def test_put_with_zero_redirect(started_cluster):
    # type: (ClickHouseCluster) -> None

    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["s3_max_redirects"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    values = "(1, 1, 1), (1, 1, 1), (11, 11, 11)"
    filename = "test.csv"

    # Should work without redirect
    query = "insert into table function s3('http://{}:{}/{}/{}', 'CSV', '{}') settings s3_truncate_on_insert=1 values {}".format(
        started_cluster.minio_ip,
        MINIO_INTERNAL_PORT,
        bucket,
        filename,
        table_format,
        values,
    )
    run_query(instance, query)

    # Should not work with redirect
    query = "insert into table function s3('http://{}:{}/{}/{}', 'CSV', '{}') settings s3_truncate_on_insert=1 values {}".format(
        started_cluster.minio_redirect_host,
        started_cluster.minio_redirect_port,
        bucket,
        filename,
        table_format,
        values,
    )
    exception_raised = False
    try:
        run_query(instance, query)
    except Exception as e:
        assert str(e).find("Too many redirects while trying to access") != -1
        exception_raised = True
    finally:
        assert exception_raised


def test_put_get_with_globs(started_cluster):
    # type: (ClickHouseCluster) -> None
    unique_prefix = random.randint(1, 10000)
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    max_path = ""
    for i in range(10):
        for j in range(10):
            path = "{}/{}_{}/{}.csv".format(
                unique_prefix, i, random.choice(["a", "b", "c", "d"]), j
            )
            max_path = max(path, max_path)
            values = "({},{},{})".format(i, j, i + j)
            query = "insert into table function s3('http://{}:{}/{}/{}', 'CSV', '{}') values {}".format(
                started_cluster.minio_ip,
                MINIO_INTERNAL_PORT,
                bucket,
                path,
                table_format,
                values,
            )
            run_query(instance, query)

    query = "select sum(column1), sum(column2), sum(column3), min(_file), max(_path) from s3('http://{}:{}/{}/{}/*_{{a,b,c,d}}/%3f.csv', 'CSV', '{}')".format(
        started_cluster.minio_redirect_host,
        started_cluster.minio_redirect_port,
        bucket,
        unique_prefix,
        table_format,
    )
    assert run_query(instance, query).splitlines() == [
        "450\t450\t900\t0.csv\t{bucket}/{max_path}".format(
            bucket=bucket, max_path=max_path
        )
    ]

    minio = started_cluster.minio_client
    for obj in list(
        minio.list_objects(
            started_cluster.minio_bucket,
            prefix="{}/".format(unique_prefix),
            recursive=True,
        )
    ):
        minio.remove_object(started_cluster.minio_bucket, obj.object_name)


# Test multipart put.
@pytest.mark.parametrize(
    "maybe_auth,positive",
    [
        pytest.param("", True, id="positive"),
        pytest.param("'wrongid','wrongkey'", False, id="negative"),
        # ("'minio','{minio_secret_key}',",True), Redirect with credentials not working with nginx.
    ],
)
def test_multipart(started_cluster, maybe_auth, positive):
    # type: (ClickHouseCluster, str, bool) -> None

    id = uuid.uuid4()
    bucket = (
        started_cluster.minio_bucket
        if not maybe_auth
        else started_cluster.minio_restricted_bucket
    )
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"

    # Minimum size of part is 5 Mb for Minio.
    # See: https://github.com/minio/minio/blob/master/docs/minio-limits.md
    min_part_size_bytes = 5 * 1024 * 1024
    csv_size_bytes = int(min_part_size_bytes * 1.5)  # To have 2 parts.

    one_line_length = 6  # 3 digits, 2 commas, 1 line separator.

    total_rows = csv_size_bytes // one_line_length
    # Generate data having size more than one part
    int_data = [[1, 2, 3] for i in range(total_rows)]
    csv_data = "".join(["{},{},{}\n".format(x, y, z) for x, y, z in int_data])

    assert len(csv_data) > min_part_size_bytes

    filename = f"{id}/test_multipart.csv"
    put_query = "insert into table function s3('http://{}:{}/{}/{}', {}'CSV', '{}') format CSV".format(
        started_cluster.minio_redirect_host,
        started_cluster.minio_redirect_port,
        bucket,
        filename,
        maybe_auth,
        table_format,
    )
    put_query_id = uuid.uuid4().hex
    try:
        run_query(
            instance,
            put_query,
            stdin=csv_data,
            settings={
                "s3_min_upload_part_size": min_part_size_bytes,
                "s3_max_single_part_upload_size": 0,
            },
            query_id=put_query_id,
        )
    except helpers.client.QueryRuntimeException:
        if positive:
            raise
    else:
        assert positive

        # Use proxy access logs to count number of parts uploaded to Minio.
        proxy_logs = started_cluster.get_container_logs("proxy1")  # type: str
        assert proxy_logs.count("PUT /{}/{}".format(bucket, filename)) >= 2

        assert csv_data == get_s3_file_content(started_cluster, bucket, filename)

    # select uploaded data from many threads
    select_query = (
        "select sum(column1), sum(column2), sum(column3) "
        "from s3('http://{host}:{port}/{bucket}/{filename}', {auth}'CSV', '{table_format}')".format(
            host=started_cluster.minio_redirect_host,
            port=started_cluster.minio_redirect_port,
            bucket=bucket,
            filename=filename,
            auth=maybe_auth,
            table_format=table_format,
        )
    )
    try:
        select_result = run_query(
            instance,
            select_query,
            settings={
                "max_download_threads": random.randint(4, 16),
                "max_download_buffer_size": 1024 * 1024,
            },
        )
    except helpers.client.QueryRuntimeException:
        if positive:
            raise
    else:
        assert positive
        assert (
            select_result
            == "\t".join(map(str, [total_rows, total_rows * 2, total_rows * 3])) + "\n"
        )

    if positive:
        instance.query("SYSTEM FLUSH LOGS")
        blob_storage_log = instance.query("SELECT * FROM system.blob_storage_log")

        result = instance.query(
            f"""SELECT
                countIf(event_type == 'MultiPartUploadCreate'),
                countIf(event_type == 'MultiPartUploadWrite'),
                countIf(event_type == 'MultiPartUploadComplete'),
                count()
            FROM system.blob_storage_log WHERE query_id = '{put_query_id}'"""
        )
        r = result.strip().split("\t")
        assert int(r[0]) == 1, blob_storage_log
        assert int(r[1]) >= 1, blob_storage_log
        assert int(r[2]) == 1, blob_storage_log
        assert int(r[0]) + int(r[1]) + int(r[2]) == int(r[3]), blob_storage_log


def test_remote_host_filter(started_cluster):
    instance = started_cluster.instances["restricted_dummy"]
    format = "column1 UInt32, column2 UInt32, column3 UInt32"
    other_values = "(1, 1, 1), (1, 1, 1), (11, 11, 11)"
    blocked_url = f"http://invalid_host:{MINIO_INTERNAL_PORT}/{started_cluster.minio_bucket}"
    queries = (
        f"DESCRIBE TABLE s3('{blocked_url}/test.csv', 'CSV')",
        f"SELECT count() FROM s3Cluster('cluster', '{blocked_url}/test.csv', 'CSV')",
        f"DESCRIBE TABLE icebergS3('{blocked_url}/')",
        f"SELECT count() FROM icebergS3('{blocked_url}/')",
        f"SELECT count() FROM icebergS3Cluster('cluster', '{blocked_url}/')",
        f"CREATE TABLE remote_host_filter_iceberg (x UInt32) ENGINE = IcebergS3('{blocked_url}/')",
        f"SELECT *, column1 * column2 * column3 FROM s3('{blocked_url}/test.csv', 'CSV', '{format}')",
        f"INSERT INTO TABLE FUNCTION s3('{blocked_url}/test.csv', 'CSV', '{format}') VALUES {other_values}",
    )

    for query in queries:
        assert "UNACCEPTABLE_URL" in instance.query_and_get_error(query), query


def test_wrong_s3_syntax(started_cluster):
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    expected_err_msg = "Code: 42"  # NUMBER_OF_ARGUMENTS_DOESNT_MATCH

    query = "create table test_table_s3_syntax (id UInt32) ENGINE = S3('', '', '', '', '', '', '', '', '', '')"
    assert expected_err_msg in instance.query_and_get_error(query)

    expected_err_msg = "Code: 36"  # BAD_ARGUMENTS

    query = "create table test_table_s3_syntax (id UInt32) ENGINE = S3('')"
    assert expected_err_msg in instance.query_and_get_error(query)


# https://en.wikipedia.org/wiki/One_Thousand_and_One_Nights
def test_s3_glob_scheherazade(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"

    # Write all 1001 night_<i>/tale.csv objects with one server-side partitioned insert
    # per batch. column1 carries the night index, so each object gets a distinct value.
    # Batched to bound the number of concurrently open partition write buffers.
    batch = 100
    for start in range(0, 1001, batch):
        count = min(start + batch, 1001) - start
        run_query(
            instance,
            "insert into table function s3('http://{}:{}/{}/night_{{_partition_id}}/tale.csv', 'CSV', '{}', partition_strategy='wildcard') "
            "partition by column1 select number, 1, 1 from numbers({}, {}) settings s3_truncate_on_insert=1".format(
                started_cluster.minio_ip,
                MINIO_INTERNAL_PORT,
                bucket,
                table_format,
                start,
                count,
            ),
        )

    # Assert object cardinality directly: the point of scheherazade is that the glob
    # lists MORE than 1000 separate objects. A row-level count alone would still pass
    # if partitioned writes coalesced several partitions into fewer objects.
    night_objects = list(
        started_cluster.minio_client.list_objects(
            bucket, prefix="night_", recursive=True
        )
    )
    assert len(night_objects) == 1001

    query = "select count(), sum(column1), sum(column2), sum(column3) from s3('http://{}:{}/{}/night_*/tale.csv', 'CSV', '{}')".format(
        started_cluster.minio_redirect_host,
        started_cluster.minio_redirect_port,
        bucket,
        table_format,
    )
    # sum(column1) = 0 + 1 + ... + 1000 = 500500 confirms all 1001 distinct files exist.
    assert run_query(instance, query).splitlines() == ["1001\t500500\t1001\t1001"]


def test_s3_enum_glob_should_not_list(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    values = "(1, 1, 1)"
    jobs = []

    glob1 = [2, 3, 4, 5]
    glob2 = [1, 32, 48, 97, 11]
    nights = [x * 100 + y for x in glob1 for y in glob2]

    for night in nights:
        path = f"shard_{night // 100}/night_{night % 100}/tale.csv"
        print(path)
        query = "insert into table function s3('http://{}:{}/{}/{}', 'CSV', '{}') settings s3_truncate_on_insert=1 values {}".format(
            started_cluster.minio_ip,
            MINIO_INTERNAL_PORT,
            bucket,
            path,
            table_format,
            values,
        )
        run_query(instance, query)

    for job in jobs:
        job.join()

    # Enum of multiple elements
    query = "select count(), sum(column1), sum(column2), sum(column3) from s3('http://{}:{}/{}/shard_2/night_{{32,48,97,11}}/tale.csv', 'CSV', '{}')".format(
        started_cluster.minio_redirect_host,
        started_cluster.minio_redirect_port,
        bucket,
        table_format,
    )
    query_id = f"validate_no_s3_list_requests{uuid.uuid4()}"
    assert run_query(instance, query, query_id=query_id).splitlines() == ["4\t4\t4\t4"]

    # Enum of one element
    query = "select count(), sum(column1), sum(column2), sum(column3) from s3('http://{}:{}/{}/shard_2/night_{{32}}/tale.csv', 'CSV', '{}')".format(
        started_cluster.minio_redirect_host,
        started_cluster.minio_redirect_port,
        bucket,
        table_format,
    )
    query_id = f"validate_no_s3_list_requests{uuid.uuid4()}"
    assert run_query(instance, query, query_id=query_id).splitlines() == ["1\t1\t1\t1"]

    # Enum of one element of one char
    query = "select count(), sum(column1), sum(column2), sum(column3) from s3('http://{}:{}/{}/shard_2/night_{{1}}/tale.csv', 'CSV', '{}')".format(
        started_cluster.minio_redirect_host,
        started_cluster.minio_redirect_port,
        bucket,
        table_format,
    )
    query_id = f"validate_no_s3_list_requests{uuid.uuid4()}"
    assert run_query(instance, query, query_id=query_id).splitlines() == ["1\t1\t1\t1"]

    instance.query("SYSTEM FLUSH LOGS")
    list_request_count = instance.query(
        f"select ProfileEvents['S3ListObjects'] from system.query_log where query_id = '{query_id}' and type = 'QueryFinish'"
    )
    assert list_request_count == "0\n"


# a bit simplified version of scheherazade test
# checks e.g. `prefix{1,2}/file*.csv`, where there are more than 1000 files under prefix1.
def test_s3_glob_many_objects_under_selection(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"

    # Write 1008 folder1/file<i>.csv objects with server-side partitioned inserts.
    # column1 carries the file index, so each object gets a distinct value and the
    # file name in the path is _partition_id. Batched to bound the number of
    # concurrently open partition write buffers.
    batch = 100
    for start in range(0, 1008, batch):
        count = min(start + batch, 1008) - start
        run_query(
            instance,
            "insert into table function s3('http://{}:{}/{}/folder1/file{{_partition_id}}.csv', 'CSV', '{}', partition_strategy='wildcard') "
            "partition by column1 select number, 1, 1 from numbers({}, {}) settings s3_truncate_on_insert=1".format(
                started_cluster.minio_ip,
                MINIO_INTERNAL_PORT,
                bucket,
                table_format,
                start,
                count,
            ),
        )

    run_query(
        instance,
        "insert into table function s3('http://{}:{}/{}/folder2/file0.csv', 'CSV', '{}') "
        "settings s3_truncate_on_insert=1 values (1, 1, 1)".format(
            started_cluster.minio_ip,
            MINIO_INTERNAL_PORT,
            bucket,
            table_format,
        ),
    )

    # Assert object cardinality directly: the point of this test is that the glob
    # lists MORE than 1000 separate objects under folder1. A row-level count alone
    # would still pass if partitioned writes coalesced several partitions into
    # fewer objects.
    folder1_objects = list(
        started_cluster.minio_client.list_objects(
            bucket, prefix="folder1/", recursive=True
        )
    )
    assert len(folder1_objects) == 1008

    query = "select count(), sum(column1), sum(column2), sum(column3) from s3('http://{}:{}/{}/folder{{1,2}}/file*.csv', 'CSV', '{}')".format(
        started_cluster.minio_redirect_host,
        started_cluster.minio_redirect_port,
        bucket,
        table_format,
    )
    # sum(column1) = (0 + 1 + ... + 1007) + 1 = 507528 + 1 = 507529 confirms all
    # 1008 distinct folder1 files plus the single folder2 file exist.
    assert run_query(instance, query).splitlines() == ["1009\t507529\t1009\t1009"]


def run_s3_mocks(started_cluster):
    script_dir = os.path.join(os.path.dirname(__file__), "s3_mocks")
    start_mock_servers(
        started_cluster,
        script_dir,
        [
            ("mock_s3.py", "resolver", "8080"),
            ("unstable_server.py", "resolver", "8081"),
            ("echo.py", "resolver", "8082"),
            ("no_list_objects.py", "resolver", "8083"),
            ("gcs_transcode_mock.py", "resolver", "8084"),
            ("requester_pays.py", "resolver", "8085"),
        ],
    )


def replace_config(path, old, new):
    config = open(path, "r")
    config_lines = config.readlines()
    config.close()
    config_lines = [line.replace(old, new) for line in config_lines]
    config = open(path, "w")
    config.writelines(config_lines)
    config.close()


def test_custom_auth_headers(started_cluster):
    config_path = os.path.join(
        SCRIPT_DIR,
        "./{}/dummy/configs/config.d/defaultS3.xml".format(
            started_cluster.instances_dir_name
        ),
    )

    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    filename = "test.csv"
    get_query = "select * from s3('http://resolver:8080/{bucket}/{file}', 'CSV', '{table_format}')".format(
        bucket=started_cluster.minio_restricted_bucket,
        file=filename,
        table_format=table_format,
    )

    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    result = run_query(instance, get_query)
    assert result == "1\t2\t3\n"

    instance.query("DROP TABLE IF EXISTS test")
    instance.query(
        "CREATE TABLE test ({table_format}) ENGINE = S3('http://resolver:8080/{bucket}/{file}', 'CSV')".format(
            bucket=started_cluster.minio_restricted_bucket,
            file=filename,
            table_format=table_format,
        )
    )
    assert run_query(instance, "SELECT * FROM test") == "1\t2\t3\n"

    replace_config(
        config_path,
        "<header>Authorization: Bearer TOKEN",
        "<header>Authorization: Bearer INVALID_TOKEN",
    )
    instance.query("SYSTEM RELOAD CONFIG")
    ret, err = instance.query_and_get_answer_with_error("SELECT * FROM test")
    assert ret == "" and err != ""
    replace_config(
        config_path,
        "<header>Authorization: Bearer INVALID_TOKEN",
        "<header>Authorization: Bearer TOKEN",
    )
    instance.query("SYSTEM RELOAD CONFIG")
    assert run_query(instance, "SELECT * FROM test") == "1\t2\t3\n"
    instance.query("DROP TABLE test")


def test_custom_auth_headers_exclusion(started_cluster):
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    filename = "test.csv"
    get_query = f"SELECT * FROM s3('http://resolver:8080/{started_cluster.minio_restricted_bucket}/restricteddirectory/{filename}', 'CSV', '{table_format}')"

    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    with pytest.raises(helpers.client.QueryRuntimeException) as ei:
        result = run_query(instance, get_query)
        print(result)

    assert ei.value.returncode == 243
    assert "HTTP response code: 403" in ei.value.stderr


def test_request_payer(started_cluster):
    # The mock on port 8085 refuses every request without a signed `x-amz-request-payer: requester`.
    node = started_cluster.instances["dummy_without_named_collections"]
    base = f"http://resolver:8085/{started_cluster.minio_bucket}"
    keys = f"'minio', '{minio_secret_key}'"
    payer = {"s3_request_payer": "requester"}

    def denied(error):
        # The mock's 403, with its `Access Denied` body or without a body (HEAD).
        return "Access Denied" in error or "HTTP response code: 403" in error

    def check(query, events, settings={}):
        query_id = uuid.uuid4().hex
        result = node.query(query, settings={**settings, **payer}, query_id=query_id)
        assert denied(node.query_and_get_error(query, settings=settings)), query
        node.query("SYSTEM FLUSH LOGS query_log")
        sent = node.query(
            "SELECT "
            + ", ".join(f"ProfileEvents['{e}'] > 0" for e in events)
            + f" FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        )
        assert sent.split() == ["1"] * len(events), (query, sent)
        return result

    write = f"INSERT INTO FUNCTION s3('{base}/request_payer/a.csv', {keys}, 'CSV', 'x UInt64') SELECT number FROM numbers(1000)"
    multipart = ["S3CreateMultipartUpload", "S3UploadPart", "S3CompleteMultipartUpload"]
    check(
        write,
        multipart,
        {"s3_max_single_part_upload_size": 0, "s3_truncate_on_insert": 1},
    )
    read = f"SELECT count() FROM s3('{base}/request_payer/a.csv', {keys}, 'CSV', 'x UInt64')"
    assert check(read, ["S3HeadObject"]) == "1000\n"
    glob = f"SELECT count() FROM s3('{base}/request_payer/*.csv', {keys}, 'CSV', 'x UInt64')"
    assert check(glob, ["S3ListObjects"]) == "1000\n"
    assert "BAD_ARGUMENTS" in node.query_and_get_error(
        read, settings={"s3_request_payer": "owner"}
    )
    assert denied(node.query_and_get_error(read, settings={"s3_request_payer": "none"}))

    # The `request_payer` key of an endpoint section (without keys in the query and under the default restriction)
    # and of a disk. Both take precedence over the setting, so `none` must not reach them.
    no_payer = {"s3_request_payer": "none"}
    endpoint = f"{base}/requester_pays_endpoint/b.csv"
    disk = f"disk(type = s3, endpoint = '{base}/request_payer_disk/', access_key_id = 'minio', secret_access_key = '{minio_secret_key}'"
    create = "CREATE TABLE t_request_payer_disk (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = "
    assert denied(node.query_and_get_error(f"{create}{disk})"))
    try:
        node.query(
            f"INSERT INTO FUNCTION s3('{endpoint}', 'CSV', 'x UInt64') SELECT number FROM numbers(10) SETTINGS s3_truncate_on_insert = 1",
            settings=no_payer,
        )
        node.query(
            f"CREATE TABLE t_request_payer ENGINE = S3('{endpoint}', 'CSV')",
            settings=no_payer,
        )
        assert (
            node.query("SELECT count() FROM t_request_payer", settings=no_payer)
            == "10\n"
        )
        node.query(f"{create}{disk}, request_payer = 'requester')", settings=no_payer)
        node.query(
            "INSERT INTO t_request_payer_disk SELECT number FROM numbers(100)",
            settings=no_payer,
        )
        assert (
            node.query("SELECT count() FROM t_request_payer_disk", settings=no_payer)
            == "100\n"
        )

        # Both tables keep the header when they are loaded from their metadata at startup.
        node.restart_clickhouse()
        assert node.query("SELECT count() FROM t_request_payer") == "10\n"
        assert node.query("SELECT count() FROM t_request_payer_disk") == "100\n"
    finally:
        node.query("DROP TABLE IF EXISTS t_request_payer")
        node.query("DROP TABLE IF EXISTS t_request_payer_disk SYNC")

    node.query(
        "CREATE TABLE t_request_payer_src (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(100)"
    )
    backup = lambda: f"S3('{base}/request_payer_backup/{uuid.uuid4().hex}', {keys})"
    assert denied(
        node.query_and_get_error(f"BACKUP TABLE t_request_payer_src TO {backup()}")
    )
    destination = backup()
    node.query(f"BACKUP TABLE t_request_payer_src TO {destination}", settings=payer)
    node.query(
        f"RESTORE TABLE t_request_payer_src AS t_request_payer_restored FROM {destination}",
        settings=payer,
    )
    assert node.query("SELECT count() FROM t_request_payer_restored") == "100\n"
    node.query("DROP TABLE t_request_payer_src SYNC")
    node.query("DROP TABLE t_request_payer_restored SYNC")

    # A restore into a disk with `request_payer` from a backup on the same endpoint that is not requester-pays:
    # the native copy is refused, so the disk's client uploads the object and checks it after the upload.
    payer_disk = f"{disk}, request_payer = 'requester')"
    owner_backup = f"S3('{base}/owner_pays/{uuid.uuid4().hex}', {keys})"
    node.query(
        f"CREATE TABLE t_request_payer_src (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = {payer_disk} AS SELECT number FROM numbers(100)"
    )
    node.query(f"BACKUP TABLE t_request_payer_src TO {owner_backup}")
    query_id = uuid.uuid4().hex
    node.query(
        f"RESTORE TABLE t_request_payer_src AS t_request_payer_restored FROM {owner_backup}",
        settings={"s3_check_objects_after_upload": 1},
        query_id=query_id,
    )
    assert node.query("SELECT count() FROM t_request_payer_restored") == "100\n"
    node.query("SYSTEM FLUSH LOGS query_log")
    assert (
        node.query(
            f"SELECT ProfileEvents['S3CopyObject'] > 0 FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        )
        == "1\n"
    )
    # `DROP TABLE ... SYNC` does not wait for the removal of the blobs (`disk_transaction_wait_for_blob_removal` is
    # disabled in the tests): the disk removes them in background, with requests through the mock. Wait for them,
    # otherwise the mock records them during `test_request_payer_does_not_send_endpoint_headers`.
    disk_name = node.query(
        "SELECT DISTINCT disk_name FROM system.parts WHERE table IN ('t_request_payer_src', 't_request_payer_restored')"
    ).strip()
    node.query("DROP TABLE t_request_payer_src SYNC")
    node.query("DROP TABLE t_request_payer_restored SYNC")
    node.query(f"SYSTEM WAIT BLOBS CLEANUP '{disk_name}'")

    # `<http_forbid_headers>` refuses the header before any request is sent.
    other = started_cluster.instances["s3_non_default"]
    other.query(
        "CREATE TABLE IF NOT EXISTS t_request_payer_src (x UInt64) ENGINE = MergeTree ORDER BY x"
    )
    for query in [read, f"BACKUP TABLE t_request_payer_src TO {backup()}"]:
        error = other.query_and_get_error(query, settings=payer)
        assert 'HTTP header "x-amz-request-payer" is forbidden' in error, error
    other.query("DROP TABLE t_request_payer_src SYNC")


def test_request_payer_does_not_send_endpoint_headers(started_cluster):
    # Both endpoint sections of `requester_pays.xml` also have `Authorization: Bearer endpoint-header-token`. Under the
    # default `s3_allow_server_credentials_in_user_queries = 0` it must reach no request next to `request_payer`,
    # including the redirected requests and those of `S3` tables loaded at startup.
    node = started_cluster.instances["dummy_without_named_collections"]
    resolver = started_cluster.get_container_id("resolver")
    base = f"http://resolver:8085/{started_cluster.minio_bucket}"
    keyed = f"{base}/requester_pays_endpoint/headers.csv"
    keyless = f"{base}/requester_pays_keyless/headers.csv"

    def sent(redirected, query, error=False):
        # `redirected`: whether the mock accepted the request (signed with the payer header) and redirected it.
        started_cluster.exec_in_container(
            resolver, ["curl", "-s", "-X", "POST", "http://localhost:8085/__reset"]
        )
        result = node.query_and_get_error(query) if error else node.query(query)
        requests = json.loads(
            started_cluster.exec_in_container(
                resolver, ["curl", "-s", "http://localhost:8085/__requests"]
            )
        )
        assert requests, query
        assert redirected == any(
            r["path"].startswith("/__redirected/") for r in requests
        ), (query, requests)
        assert not any(
            "endpoint-header-token" in value
            for r in requests
            for _, value in r["headers"]
        ), (query, requests)
        return result

    def denied(error):
        return "Access Denied" in error or "HTTP response code: 403" in error

    tables = ["t_rp_headers", "t_rp_headers_keyless", "t_rp_headers_src"]
    try:
        sent(
            True,
            f"INSERT INTO FUNCTION s3('{keyed}', 'CSV', 'x UInt64') SELECT number FROM numbers(10) SETTINGS s3_truncate_on_insert = 1",
        )
        assert (
            sent(True, f"SELECT count() FROM s3('{keyed}', 'CSV', 'x UInt64')")
            == "10\n"
        )
        assert denied(
            sent(
                False,
                f"SELECT count() FROM s3('{keyless}', 'CSV', 'x UInt64')",
                error=True,
            )
        )
        node.query(
            f"CREATE TABLE t_rp_headers (x UInt64) ENGINE = S3('{keyed}', 'CSV')"
        )
        node.query(
            f"CREATE TABLE t_rp_headers_keyless (x UInt64) ENGINE = S3('{keyless}', 'CSV')"
        )
        node.query(
            "CREATE TABLE t_rp_headers_src (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT 1"
        )
        sent(
            True,
            f"BACKUP TABLE t_rp_headers_src TO S3('{base}/requester_pays_endpoint/backup_{uuid.uuid4().hex}')",
        )
        for restart in [False, True]:
            if restart:
                node.restart_clickhouse()
            assert sent(True, "SELECT count() FROM t_rp_headers") == "10\n"
            assert denied(
                sent(False, "SELECT count() FROM t_rp_headers_keyless", error=True)
            )
    finally:
        for table in tables:
            node.query(f"DROP TABLE IF EXISTS {table} SYNC")


def test_infinite_redirect(started_cluster):
    bucket = "redirected"
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    filename = "test.csv"
    get_query = f"select * from s3('http://resolver:{started_cluster.minio_redirect_port}/{bucket}/{filename}', 'CSV', '{table_format}')"
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    exception_raised = False
    try:
        run_query(instance, get_query)
    except Exception as e:
        assert str(e).find("Too many redirects while trying to access") != -1
        exception_raised = True
    finally:
        assert exception_raised


@pytest.mark.parametrize(
    "extension,method",
    [pytest.param("bin", "gzip", id="bin"), pytest.param("gz", "auto", id="gz")],
)
def test_storage_s3_get_gzip(started_cluster, extension, method):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]
    filename = f"test_get_gzip.{extension}"
    name = f"test_get_gzip_{extension}"
    data = [
        "Sophia Intrieri,55",
        "Jack Taylor,71",
        "Christopher Silva,66",
        "Clifton Purser,35",
        "Richard Aceuedo,43",
        "Lisa Hensley,31",
        "Alice Wehrley,1",
        "Mary Farmer,47",
        "Samara Ramirez,19",
        "Shirley Lloyd,51",
        "Santos Cowger,0",
        "Richard Mundt,88",
        "Jerry Gonzalez,15",
        "Angela James,10",
        "Norman Ortega,33",
        "",
    ]
    run_query(instance, f"DROP TABLE IF EXISTS {name}")

    buf = io.BytesIO()
    compressed = gzip.GzipFile(fileobj=buf, mode="wb")
    compressed.write(("\n".join(data)).encode())
    compressed.close()
    put_s3_file_content(started_cluster, bucket, filename, buf.getvalue())

    run_query(
        instance,
        f"""CREATE TABLE {name} (name String, id UInt32) ENGINE = S3(
                                'http://{started_cluster.minio_ip}:{MINIO_INTERNAL_PORT}/{bucket}/{filename}',
                                'CSV',
                                '{method}')""",
    )

    run_query(instance, f"SELECT sum(id) FROM {name}").splitlines() == ["565"]
    run_query(instance, f"DROP TABLE {name}")


def test_storage_s3_get_unstable(started_cluster):
    instance = started_cluster.instances["dummy"]
    table_format = "column1 Int64, column2 Int64, column3 Int64, column4 Int64"
    get_query = f"SELECT count(), sum(column3), sum(column4) FROM s3('http://resolver:8081/{started_cluster.minio_bucket}/test.csv', 'CSV', '{table_format}') SETTINGS s3_max_single_read_retries=30 FORMAT CSV"
    result = run_query(instance, get_query)
    assert result.splitlines() == ["500001,500000,0"]


def test_storage_s3_get_slow(started_cluster):
    instance = started_cluster.instances["dummy"]
    table_format = "column1 Int64, column2 Int64, column3 Int64, column4 Int64"
    get_query = f"SELECT count(), sum(column3), sum(column4) FROM s3('http://resolver:8081/{started_cluster.minio_bucket}/slow_send_test.csv', 'CSV', '{table_format}') FORMAT CSV"
    result = run_query(instance, get_query)
    assert result.splitlines() == ["500001,500000,0"]


def test_storage_s3_put_uncompressed(started_cluster):
    id = uuid.uuid4()
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]
    filename = f"{id}/test_put_uncompressed.bin"
    name = "test_put_uncompressed"
    data = [
        "'Gloria Thompson',99",
        "'Matthew Tang',98",
        "'Patsy Anderson',23",
        "'Nancy Badillo',93",
        "'Roy Hunt',5",
        "'Adam Kirk',51",
        "'Joshua Douds',28",
        "'Jolene Ryan',0",
        "'Roxanne Padilla',50",
        "'Howard Roberts',41",
        "'Ricardo Broughton',13",
        "'Roland Speer',83",
        "'Cathy Cohan',58",
        "'Kathie Dawson',100",
        "'Gregg Mcquistion',11",
    ]
    run_query(
        instance,
        "CREATE TABLE {} (name String, id UInt32) ENGINE = S3('http://{}:{}/{}/{}', 'CSV')".format(
            name, started_cluster.minio_ip, MINIO_INTERNAL_PORT, bucket, filename
        ),
    )
    insert_query_id = uuid.uuid4().hex
    data_sep = "),("
    run_query(
        instance,
        "INSERT INTO {} VALUES ({})".format(name, data_sep.join(data)),
        query_id=insert_query_id,
    )

    run_query(instance, "SELECT sum(id) FROM {}".format(name)).splitlines() == ["753"]

    uncompressed_content = get_s3_file_content(started_cluster, bucket, filename)
    assert sum([int(i.split(",")[1]) for i in uncompressed_content.splitlines()]) == 753

    instance.query("SYSTEM FLUSH LOGS")
    blob_storage_log = instance.query("SELECT * FROM system.blob_storage_log")

    result = instance.query(
        f"""SELECT
            countIf(event_type == 'Upload'),
            countIf(remote_path == '{filename}'),
            countIf(bucket == '{bucket}'),
            count()
        FROM system.blob_storage_log WHERE query_id = '{insert_query_id}'"""
    )
    r = result.strip().split("\t")
    assert int(r[0]) >= 1, blob_storage_log
    assert all(col == r[0] for col in r), blob_storage_log
    run_query(instance, f"DROP TABLE {name}")


@pytest.mark.parametrize(
    "extension,method",
    [pytest.param("bin", "gzip", id="bin"), pytest.param("gz", "auto", id="gz")],
)
def test_storage_s3_put_gzip(started_cluster, extension, method):
    id = uuid.uuid4()
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]
    filename = f"{id}/test_put_gzip.{extension}"
    name = f"test_put_gzip_{extension}"
    data = [
        "'Joseph Tomlinson',5",
        "'Earnest Essary',44",
        "'Matha Pannell',24",
        "'Michael Shavers',46",
        "'Elias Groce',38",
        "'Pamela Bramlet',50",
        "'Lewis Harrell',49",
        "'Tamara Fyall',58",
        "'George Dixon',38",
        "'Alice Walls',49",
        "'Paula Mais',24",
        "'Myrtle Pelt',93",
        "'Sylvia Naffziger',18",
        "'Amanda Cave',83",
        "'Yolanda Joseph',89",
    ]
    run_query(
        instance,
        f"""CREATE TABLE {name} (name String, id UInt32) ENGINE = S3(
                                'http://{started_cluster.minio_ip}:{MINIO_INTERNAL_PORT}/{bucket}/{filename}',
                                'CSV',
                                '{method}')""",
    )

    run_query(instance, f"INSERT INTO {name} VALUES ({'),('.join(data)})")

    run_query(instance, f"SELECT sum(id) FROM {name}").splitlines() == ["708"]

    buf = io.BytesIO(
        get_s3_file_content(started_cluster, bucket, filename, decode=False)
    )
    f = gzip.GzipFile(fileobj=buf, mode="rb")
    uncompressed_content = f.read().decode()
    assert sum([int(i.split(",")[1]) for i in uncompressed_content.splitlines()]) == 708
    run_query(instance, f"DROP TABLE {name}")


def test_truncate_table(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    name = "truncate"

    instance.query(
        "CREATE TABLE {} (id UInt32) ENGINE = S3('http://{}:{}/{}/{}', 'CSV')".format(
            name, started_cluster.minio_ip, MINIO_INTERNAL_PORT, bucket, name
        )
    )

    instance.query("INSERT INTO {} SELECT number FROM numbers(10)".format(name))
    result = instance.query("SELECT * FROM {}".format(name))
    assert result == instance.query("SELECT number FROM numbers(10)")
    instance.query("TRUNCATE TABLE {}".format(name))

    minio = started_cluster.minio_client
    timeout = 30
    while timeout > 0:
        if (
            len(list(minio.list_objects(started_cluster.minio_bucket, "truncate/")))
            == 0
        ):
            break
        timeout -= 1
        time.sleep(1)
    assert len(list(minio.list_objects(started_cluster.minio_bucket, "truncate/"))) == 0
    # FIXME: there was a bug in test and it was never checked.
    # Currently read from truncated table fails with
    # DB::Exception: Failed to get object info: No response body..
    # HTTP response code: 404: while reading truncate: While executing S3Source
    # assert instance.query("SELECT * FROM {}".format(name)) == ""
    instance.query(f"DROP TABLE {name} SYNC")
    assert (
        instance.query(f"SELECT count() FROM system.tables where name='{name}'")
        == "0\n"
    )


def test_predefined_connection_configuration(started_cluster):
    uuid.uuid4()
    instance = started_cluster.instances[
        "dummy_without_named_collections"
    ]  # type: ClickHouseInstance
    name = "test_table"

    instance.query("CREATE USER user")
    instance.query("GRANT CREATE ON *.* TO user")
    instance.query("GRANT SOURCES ON *.* TO user")
    instance.query("GRANT SELECT ON *.* TO user")

    instance.query(f"drop table if exists {name}", user="user")
    error = instance.query_and_get_error(
        f"CREATE TABLE {name} (id UInt32) ENGINE = S3(s3_conf1, format='CSV')",
        user="user",
    )
    assert (
        "To execute this query, it's necessary to have the grant NAMED COLLECTION ON s3_conf1"
        in error
    )

    instance.query("GRANT NAMED COLLECTION ON s3_conf1 TO user", user="admin")
    instance.query(
        f"CREATE TABLE {name} (id UInt32) ENGINE = S3(s3_conf1, format='CSV')",
        user="user",
    )

    instance.query(
        f"INSERT INTO {name} SELECT number FROM numbers(10) SETTINGS s3_truncate_on_insert=1"
    )
    result = instance.query(f"SELECT * FROM {name}")
    assert result == instance.query("SELECT number FROM numbers(10)")

    result = instance.query(
        "SELECT * FROM s3(s3_conf1, format='CSV', structure='id UInt32')", user="user"
    )
    assert result == instance.query("SELECT number FROM numbers(10)")

    error = instance.query_and_get_error("SELECT * FROM s3(no_collection)", user="user")
    assert (
        "To execute this query, it's necessary to have the grant NAMED COLLECTION ON no_collection"
        in error
    )
    instance2 = started_cluster.instances["dummy"]  # has named collection access
    error = instance2.query_and_get_error("SELECT * FROM s3(no_collection)")
    assert "There is no named collection `no_collection`" in error
    instance.query("DROP USER user")
    instance.query(f"DROP TABLE {name}")


def test_url_reconnect_in_the_middle(started_cluster):
    instance = started_cluster.instances["dummy"]
    table_format = "column1 Int64, column2 Int64, column3 Int64, column4 Int64"
    query_id = uuid.uuid4().hex
    # The mock cuts every response after at most 1.3 MB and a cut range resumes only in whole MiB, hence 2 MiB ranges and 30 tries.
    result = instance.query(
        f"SELECT count(), sum(column3), sum(column4) FROM url('http://resolver:8081/{started_cluster.minio_bucket}/test.csv', 'CSV', '{table_format}') "
        "SETTINGS http_max_tries = 30, http_retry_max_backoff_ms = 2000, max_download_threads = 4, max_download_buffer_size = 2097152 FORMAT CSV",
        query_id=query_id,
    )
    assert result.splitlines() == ["500001,500000,0"]
    assert instance.contains_in_log(
        f"{query_id}.*Using ParallelReadBuffer with 4 workers with chunks of 2097152 bytes"
    )
    assert instance.contains_in_log(f"{query_id}.*Parallel reading is used")
    assert instance.contains_in_log(f"{query_id}.*Unexpected EOF")


# At the time of writing the actual read bytes are respectively 148 and 169, so -10% to not be flaky
@pytest.mark.parametrize(
    "format_name,expected_bytes_read", [("Parquet", 133), ("ORC", 150)]
)
def test_seekable_formats(started_cluster, format_name, expected_bytes_read):
    expected_lines = 1500000
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance

    table_function = f"s3(s3_{format_name.lower()}, structure='a Int32, b String', format='{format_name}')"
    exec_query_with_retry(
        instance,
        f"INSERT INTO TABLE FUNCTION {table_function} SELECT number, randomString(100) FROM numbers({expected_lines}) settings s3_truncate_on_insert=1",
        timeout=300,
    )

    result = instance.query(f"SELECT count() FROM {table_function}")
    assert int(result) == expected_lines

    result = instance.query(
        f"SELECT count() FROM {table_function} SETTINGS max_memory_usage='60M', max_download_threads=1"
    )
    assert int(result) == expected_lines

    instance.query(f"SELECT * FROM {table_function} SETTINGS use_page_cache_for_object_storage = 0 FORMAT Null")

    instance.query("SYSTEM FLUSH LOGS")
    result = instance.query(
        "SELECT formatReadableSize(ProfileEvents['ReadBufferFromS3Bytes']) FROM system.query_log WHERE startsWith(query, 'SELECT * FROM s3') AND memory_usage > 0 AND type='QueryFinish' ORDER BY event_time_microseconds DESC LIMIT 1"
    )
    result = result.strip()
    assert result.endswith("MiB")
    result = result[: result.index(".")]
    assert int(result) > 140


def _write_wide_parquet(instance, started_cluster, shape):
    # 20 rows carrying ~12 MB each, so ~240 MB of payload in one object, laid
    # out either as a single row group or as one row group per row.
    rows_per_row_group = 1000000 if shape == "one_row_group" else 1
    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/wide_{shape}.parquet"
    table_function = f"s3('{url}', 'minio', '{minio_secret_key}', 'Parquet')"
    exec_query_with_retry(
        instance,
        f"INSERT INTO TABLE FUNCTION {table_function} "
        "SELECT toString(number) AS id, "
        "arrayStringConcat(arrayMap(i -> repeat('a', 1000000), range(12))) AS payload "
        "FROM numbers(20) SETTINGS s3_truncate_on_insert=1, "
        f"output_format_parquet_row_group_size={rows_per_row_group}, "
        "output_format_parquet_row_group_size_bytes=8000000000",
        timeout=300,
    )
    return table_function


# Limits sit above what the reader needs on a healthy build and below the peaks
# these shapes used to reach. Measured on 26.2.19.43 from system.query_log:
# reads 1.25 GiB from one row group and 257-337 MiB from many, inserts 1.25 GiB
# and 871 MiB. On master the inserts vary from run to run, up to 946 MiB and
# 727 MiB, with how many of the writer's 16 MiB buffers are alive at once.
READ_MEMORY_LIMIT = {"one_row_group": "1Gi", "many_row_groups": "512Mi"}
INSERT_MEMORY_LIMIT = {"one_row_group": "1152Mi", "many_row_groups": "800Mi"}

# Empty in tree: master has one Parquet reader, and
# `input_format_parquet_use_native_reader_v3` no longer selects between two.
# wide_rows_memory_matrix.sh rewrites this in its checkout of an older release,
# where the setting still picks Arrow or v3, to compare the two.
WIDE_ROWS_EXTRA_SETTINGS = ""


@pytest.mark.parametrize("shape", ["one_row_group", "many_row_groups"])
def test_parquet_wide_rows_read_memory(started_cluster, shape):
    instance = started_cluster.instances["dummy"]
    source = _write_wide_parquet(instance, started_cluster, shape)
    assert (
        int(
            instance.query(
                f"SELECT max(length(payload)) FROM {source} "
                f"SETTINGS max_memory_usage='{READ_MEMORY_LIMIT[shape]}'"
                + WIDE_ROWS_EXTRA_SETTINGS
            )
        )
        == 12000000
    )


@pytest.mark.parametrize("shape", ["one_row_group", "many_row_groups"])
def test_parquet_wide_rows_insert_memory(started_cluster, shape):
    instance = started_cluster.instances["dummy"]
    source = _write_wide_parquet(instance, started_cluster, shape)
    dest_url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/wide_out_{shape}.parquet"
    dest = f"s3('{dest_url}', 'minio', '{minio_secret_key}', 'Parquet')"
    instance.query(
        f"INSERT INTO TABLE FUNCTION {dest} SELECT * FROM {source} "
        f"SETTINGS max_memory_usage='{INSERT_MEMORY_LIMIT[shape]}', s3_truncate_on_insert=1, "
        "output_format_parquet_row_group_size=1, "
        "output_format_parquet_row_group_size_bytes=33554432" + WIDE_ROWS_EXTRA_SETTINGS
    )
    assert int(instance.query(f"SELECT count() FROM {dest}")) == 20


@pytest.mark.parametrize("format_name", ["Parquet", "ORC"])
def test_seekable_formats_url(started_cluster, format_name):
    bucket = started_cluster.minio_bucket
    expected_lines = 1500000
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance

    format_name_lower = format_name.lower()
    table_function = f"s3(s3_{format_name_lower}, structure='a Int32, b String', format='{format_name}')"
    exec_query_with_retry(
        instance,
        f"INSERT INTO TABLE FUNCTION {table_function} SELECT number, randomString(100) FROM numbers({expected_lines}) settings s3_truncate_on_insert=1",
        timeout=300,
    )

    result = instance.query(f"SELECT count() FROM {table_function}")
    assert int(result) == expected_lines

    url_function = f"url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_{format_name_lower}', '{format_name}', 'a Int32, b String')"
    result = instance.query(
        f"SELECT count() FROM {url_function} SETTINGS max_memory_usage='60M'"
    )
    assert int(result) == expected_lines


def test_empty_file(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    name = "empty"
    url = f"http://{started_cluster.minio_ip}:{MINIO_INTERNAL_PORT}/{bucket}/{name}"

    minio = started_cluster.minio_client
    minio.put_object(bucket, name, io.BytesIO(b""), 0)

    table_function = f"s3('{url}', 'CSV', 'id Int32')"
    result = instance.query(f"SELECT count() FROM {table_function}")
    assert int(result) == 0


def test_insert_with_path_with_globs(started_cluster):
    instance = started_cluster.instances["dummy"]

    table_function_3 = f"s3('http://minio1:9001/root/test_parquet*', 'minio', '{minio_secret_key}', 'Parquet', 'a Int32, b String')"
    instance.query_and_get_error(
        f"insert into table function {table_function_3} SELECT number, randomString(100) FROM numbers(500)"
    )


def test_s3_schema_inference(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    instance.query(
        "insert into table function s3(s3_native, structure='a Int32, b String', format='Native') select number, randomString(100) from numbers(5000000) SETTINGS s3_truncate_on_insert=1"
    )
    result = instance.query("desc s3(s3_native, format='Native')")
    assert result == "a\tInt32\t\t\t\t\t\nb\tString\t\t\t\t\t\n"

    result = instance.query("select count(*) from s3(s3_native, format='Native')")
    assert int(result) == 5000000

    instance.query(
        "create table schema_inference engine=S3(s3_native, format='Native')"
    )
    result = instance.query("desc schema_inference")
    assert result == "a\tInt32\t\t\t\t\t\nb\tString\t\t\t\t\t\n"

    result = instance.query("select count(*) from schema_inference")
    assert int(result) == 5000000

    table_function = f"url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_native', 'Native')"
    result = instance.query(f"desc {table_function}")
    assert result == "a\tInt32\t\t\t\t\t\nb\tString\t\t\t\t\t\n"

    result = instance.query(f"select count(*) from {table_function}")
    assert int(result) == 5000000

    instance.query(
        f"create table schema_inference_2 engine=URL('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_native', 'Native')"
    )
    result = instance.query("desc schema_inference_2")
    assert result == "a\tInt32\t\t\t\t\t\nb\tString\t\t\t\t\t\n"

    result = instance.query("select count(*) from schema_inference_2")
    assert int(result) == 5000000

    table_function = f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_native', 'Native')"
    result = instance.query(f"desc {table_function}")
    assert result == "a\tInt32\t\t\t\t\t\nb\tString\t\t\t\t\t\n"

    result = instance.query(f"select count(*) from {table_function}")
    assert int(result) == 5000000

    instance.query("drop table schema_inference")
    instance.query("drop table schema_inference_2")


def test_overwrite(started_cluster):
    instance = started_cluster.instances["dummy"]

    table_function = "s3(s3_parquet, structure='a Int32, b String', format='Parquet')"
    instance.query(f"create table test_overwrite as {table_function}")
    instance.query("truncate table test_overwrite")
    instance.query(
        "insert into test_overwrite select number, randomString(100) from numbers(50) settings s3_truncate_on_insert=1"
    )
    instance.query_and_get_error(
        "insert into test_overwrite select number, randomString(100) from numbers(100)"
    )
    instance.query(
        "insert into test_overwrite select number, randomString(100) from numbers(200) settings s3_truncate_on_insert=1"
    )

    result = instance.query("select count() from test_overwrite")
    assert int(result) == 200
    instance.query("drop table test_overwrite")


def test_create_new_files_on_insert(started_cluster):
    instance = started_cluster.instances["dummy"]

    table_function = "s3(s3_parquet, structure='a Int32, b String', format='Parquet')"
    instance.query(f"create table test_multiple_inserts as {table_function}")
    instance.query("truncate table test_multiple_inserts")
    instance.query(
        "insert into test_multiple_inserts select number, randomString(100) from numbers(10) settings s3_truncate_on_insert=1"
    )
    instance.query(
        "insert into test_multiple_inserts select number, randomString(100) from numbers(20) settings s3_create_new_file_on_insert=1"
    )
    instance.query(
        "insert into test_multiple_inserts select number, randomString(100) from numbers(30) settings s3_create_new_file_on_insert=1"
    )

    result = instance.query("select count() from test_multiple_inserts")
    assert int(result) == 60

    instance.query("drop table test_multiple_inserts")

    table_function = (
        "s3(s3_parquet_gz, structure='a Int32, b String', format='Parquet')"
    )
    instance.query(f"create table test_multiple_inserts as {table_function}")
    instance.query("truncate table test_multiple_inserts")
    instance.query(
        "insert into test_multiple_inserts select number, randomString(100) from numbers(10) settings s3_truncate_on_insert=1"
    )
    instance.query(
        "insert into test_multiple_inserts select number, randomString(100) from numbers(20) settings s3_create_new_file_on_insert=1"
    )
    instance.query(
        "insert into test_multiple_inserts select number, randomString(100) from numbers(30) settings s3_create_new_file_on_insert=1"
    )

    result = instance.query("select count() from test_multiple_inserts")
    assert int(result) == 60
    instance.query("drop table test_multiple_inserts")


def test_create_new_files_on_insert_multipart_gcs(started_cluster):
    instance = started_cluster.instances["dummy"]
    # The S3 client deduces the GCS provider from the endpoint, so reach MinIO under the GCS host name.
    instance.exec_in_container(
        ["bash", "-c", f"echo '{started_cluster.minio_ip} storage.googleapis.com' >> /etc/hosts"],
        privileged=True,
        user="root",
    )
    bucket = started_cluster.minio_bucket
    name = f"gcs_new_file_{generate_random_string()}"
    url = f"http://storage.googleapis.com:{started_cluster.minio_port}/{bucket}/{name}"
    settings = {"s3_max_single_part_upload_size": 1048576}
    for path, partition_by in [(f"{url}.csv", ""), (f"{url}_{{_partition_id}}.csv", "PARTITION BY 'p'")]:
        insert = f"INSERT INTO FUNCTION s3('{path}', 'minio', '{minio_secret_key}', 'CSV', 's String') {partition_by} SELECT repeat('a', 1000) FROM numbers(2000)"
        instance.query(insert, settings=settings)
        instance.query(insert, settings={**settings, "s3_create_new_file_on_insert": 1})

    result = instance.query(
        f"SELECT _file, count() FROM s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{name}*.csv', 'minio', '{minio_secret_key}', 'CSV', 's String') GROUP BY _file ORDER BY _file"
    )
    assert result == f"{name}.1.csv\t2000\n{name}.csv\t2000\n{name}_p.1.csv\t2000\n{name}_p.csv\t2000\n"


def test_format_detection(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    instance.query("create table arrow_table_s3 (x UInt64) engine=S3(s3_arrow)")
    instance.query(
        "insert into arrow_table_s3 select 1 settings s3_truncate_on_insert=1"
    )
    result = instance.query("select * from s3(s3_arrow)")
    assert int(result) == 1

    result = instance.query(
        f"select * from url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test.arrow')"
    )
    assert int(result) == 1

    result = instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test.arrow')"
    )
    assert int(result) == 1

    instance.query("create table parquet_table_s3 (x UInt64) engine=S3(s3_parquet2)")
    instance.query(
        "insert into parquet_table_s3 select 1 settings s3_truncate_on_insert=1"
    )
    result = instance.query("select * from s3(s3_parquet2)")
    assert int(result) == 1

    result = instance.query(
        f"select * from url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test.parquet')"
    )
    assert int(result) == 1

    result = instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test.parquet')"
    )
    assert int(result) == 1
    instance.query("drop table arrow_table_s3")
    instance.query("drop table parquet_table_s3")


def test_schema_inference_from_globs(started_cluster):
    id = uuid.uuid4()
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    instance.query(
        f"insert into table function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/test1.jsoncompacteachrow', 'JSONCompactEachRow', 'x Nullable(UInt32)') select NULL"
    )
    instance.query(
        f"insert into table function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/test2.jsoncompacteachrow', 'JSONCompactEachRow', 'x Nullable(UInt32)') select 0"
    )

    url_filename = "test{1,2}.jsoncompacteachrow"
    result = instance.query(
        f"desc url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/{url_filename}') settings input_format_json_infer_incomplete_types_as_strings=0"
    )
    assert result.strip() == "c1\tNullable(Int64)"

    result = instance.query(
        f"select * from url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/{url_filename}') settings input_format_json_infer_incomplete_types_as_strings=0"
    )
    assert sorted(result.split()) == ["0", "\\N"]

    result = instance.query(
        f"desc s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/test*.jsoncompacteachrow') settings input_format_json_infer_incomplete_types_as_strings=0"
    )
    assert result.strip() == "c1\tNullable(Int64)"

    result = instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/test*.jsoncompacteachrow') settings input_format_json_infer_incomplete_types_as_strings=0"
    )
    assert sorted(result.split()) == ["0", "\\N"]

    instance.query(
        f"insert into table function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/test3.jsoncompacteachrow', 'JSONCompactEachRow', 'x Nullable(UInt32)') select NULL"
    )

    url_filename = "test{1,3}.jsoncompacteachrow"

    result = instance.query_and_get_error(
        f"desc s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/{url_filename}') settings schema_inference_use_cache_for_s3=0, input_format_json_infer_incomplete_types_as_strings=0"
    )

    assert "All attempts to extract table structure from files failed" in result

    result = instance.query_and_get_error(
        f"desc url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/{url_filename}') settings schema_inference_use_cache_for_url=0, input_format_json_infer_incomplete_types_as_strings=0"
    )

    assert "All attempts to extract table structure from files failed" in result

    instance.query(
        f"insert into table function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/test0.jsoncompacteachrow', 'TSV', 'x String') select '[123;]'"
    )

    result = instance.query_and_get_error(
        f"desc s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/test*.jsoncompacteachrow') settings schema_inference_use_cache_for_s3=0, input_format_json_infer_incomplete_types_as_strings=0"
    )

    assert "CANNOT_EXTRACT_TABLE_STRUCTURE" in result

    url_filename = "test{0,1,2,3}.jsoncompacteachrow"

    result = instance.query_and_get_error(
        f"desc url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/{url_filename}') settings schema_inference_use_cache_for_url=0, input_format_json_infer_incomplete_types_as_strings=0"
    )

    assert "CANNOT_EXTRACT_TABLE_STRUCTURE" in result


def test_signatures(started_cluster):
    session_token = "session token that will not be checked by MiniIO"
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    instance.query("create table test_signatures (x UInt64) engine=S3(s3_arrow)")
    instance.query("truncate table test_signatures")
    instance.query("insert into test_signatures select 1")

    result = instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test.arrow')"
    )
    assert int(result) == 1

    result = instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test.arrow', 'Arrow', 'x UInt64')"
    )
    assert int(result) == 1

    result = instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test.arrow', 'minio', '{minio_secret_key}')"
    )
    assert int(result) == 1

    error = instance.query_and_get_error(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test.arrow', 'minio', '{minio_secret_key}', '{session_token}')"
    )
    assert "S3_ERROR" in error

    result = instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test.arrow', 'Arrow', 'x UInt64', 'auto')"
    )
    assert int(result) == 1

    result = instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test.arrow', 'minio', '{minio_secret_key}', 'Arrow')"
    )
    assert int(result) == 1

    error = instance.query_and_get_error(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test.arrow', 'minio', '{minio_secret_key}', '{session_token}', 'Arrow')"
    )
    assert "S3_ERROR" in error

    error = instance.query_and_get_error(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test.arrow', 'minio', '{minio_secret_key}', '{session_token}', 'Arrow', 'x UInt64')"
    )
    assert "S3_ERROR" in error

    error = instance.query_and_get_error(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test.arrow', 'minio', '{minio_secret_key}', '{session_token}', 'Arrow', 'x UInt64', 'auto')"
    )
    assert "S3_ERROR" in error

    instance.query("drop table test_signatures")


def test_select_columns(started_cluster):
    id = uuid.uuid4()
    instance = started_cluster.instances["dummy"]
    name = "test_table2"
    structure = "id UInt32, value1 Int32, value2 Int32"

    instance.query(f"drop table if exists {name}")
    instance.query(
        f"CREATE TABLE {name} ({structure}) ENGINE = S3(s3_conf1, format='Parquet')"
    )

    limit = 10000000
    instance.query(
        f"INSERT INTO {name} SELECT * FROM generateRandom('{structure}') LIMIT {limit} SETTINGS s3_truncate_on_insert=1"
    )
    # The instance has a page cache, which is used for object storage by default: the second query would read
    # the column of the first one from it and not from S3.
    no_page_cache = "SETTINGS use_page_cache_for_object_storage = 0"
    instance.query(f"SELECT value2, '{id}' FROM {name} {no_page_cache}")

    instance.query("SYSTEM FLUSH LOGS")
    result1 = instance.query(
        f"SELECT ProfileEvents['ReadBufferFromS3Bytes'] FROM system.query_log WHERE type='QueryFinish' and query LIKE 'SELECT value2, ''{id}'' FROM {name} {no_page_cache}'"
    )

    instance.query(f"SELECT *, '{id}' FROM {name} {no_page_cache}")
    instance.query("SYSTEM FLUSH LOGS")
    result2 = instance.query(
        f"SELECT ProfileEvents['ReadBufferFromS3Bytes'] FROM system.query_log WHERE type='QueryFinish' and query LIKE 'SELECT *, ''{id}'' FROM {name} {no_page_cache}'"
    )

    assert round(int(result2) / int(result1)) == 3


def test_insert_select_schema_inference(started_cluster):
    id = uuid.uuid4()
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/test_insert_select.native') select toUInt64(1) as x"
    )
    result = instance.query(
        f"desc s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/test_insert_select.native')"
    )
    assert result.strip() == "x\tUInt64"

    result = instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{id}/test_insert_select.native')"
    )
    assert int(result) == 1


def test_parallel_reading_with_memory_limit(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_memory_limit.native') select * from numbers(1000000) SETTINGS s3_truncate_on_insert=1"
    )

    # max_download_buffer_size=1048576 -> Trigger parallel http reads
    # max_memory_usage=1000 -> Cause an exception in parallel read and server should not crash
    # max_block_size=65409/max_untracked_memory=2097152 -> Ensure that query does not succeed
    result = instance.query_and_get_error(
        f"select * from url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_memory_limit.native') settings max_memory_usage=1000,max_untracked_memory=2097152,max_block_size=65409,max_download_buffer_size=1048576"
    )

    assert "Query memory limit exceeded" in result

    time.sleep(5)

    # Check that server didn't crash
    result = instance.query("select 1")
    assert int(result) == 1


def test_wrong_format_usage(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_wrong_format.native') select * from numbers(10e6) SETTINGS s3_truncate_on_insert=1"
    )
    # size(test_wrong_format.native) = 10e6*8+16(header) ~= 76MiB

    # ensure that not all file will be loaded into memory
    result = instance.query_and_get_error(
        f"desc s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_wrong_format.native', 'Parquet') settings input_format_allow_seeks=0, max_memory_usage='10Mi'"
    )

    assert "Not a Parquet file" in result


def check_profile_event_for_query(
    instance, file, storage_name, started_cluster, bucket, profile_event, amount
):
    instance.query("system flush logs")
    query_pattern = f"{storage_name}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file}'".replace(
        "'", "\\'"
    )
    res = int(
        instance.query(
            f"select ProfileEvents['{profile_event}'] from system.query_log where query like '%{query_pattern}%' and query not like '%ProfileEvents%' and type = 'QueryFinish' order by query_start_time_microseconds desc limit 1"
        )
    )

    assert res == amount


def check_cache_misses(instance, file, storage_name, started_cluster, bucket, amount=1):
    check_profile_event_for_query(
        instance,
        file,
        storage_name,
        started_cluster,
        bucket,
        "SchemaInferenceCacheMisses",
        amount,
    )


def check_cache_hits(instance, file, storage_name, started_cluster, bucket, amount=1):
    check_profile_event_for_query(
        instance,
        file,
        storage_name,
        started_cluster,
        bucket,
        "SchemaInferenceCacheHits",
        amount,
    )


def check_cache_invalidations(
    instance, file, storage_name, started_cluster, bucket, amount=1
):
    check_profile_event_for_query(
        instance,
        file,
        storage_name,
        started_cluster,
        bucket,
        "SchemaInferenceCacheInvalidations",
        amount,
    )


def check_cache_evictions(
    instance, file, storage_name, started_cluster, bucket, amount=1
):
    check_profile_event_for_query(
        instance,
        file,
        storage_name,
        started_cluster,
        bucket,
        "SchemaInferenceCacheEvictions",
        amount,
    )


def check_cahce_num_rows_hits(
    instance, file, storage_name, started_cluster, bucket, amount=1
):
    check_profile_event_for_query(
        instance,
        file,
        storage_name,
        started_cluster,
        bucket,
        "SchemaInferenceCacheNumRowsHits",
        amount,
    )


def run_describe_query(instance, file, storage_name, started_cluster, bucket):
    query = f"desc {storage_name}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file}')"
    instance.query(query)


def run_count_query(instance, file, storage_name, started_cluster, bucket):
    query = f"select count() from {storage_name}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file}', auto, 'x UInt64')"
    return instance.query(query)


def check_cache(instance, expected_files):
    sources = instance.query("select source from system.schema_inference_cache")
    assert sorted(map(lambda x: x.strip().split("/")[-1], sources.split())) == sorted(
        expected_files
    )


def test_schema_inference_cache(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    def test(storage_name):
        instance.query("system clear schema cache")
        instance.query(
            f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_cache0.jsonl') select * from numbers(100) settings s3_truncate_on_insert=1"
        )
        time.sleep(1)

        run_describe_query(
            instance, "test_cache0.jsonl", storage_name, started_cluster, bucket
        )
        check_cache(instance, ["test_cache0.jsonl"])
        check_cache_misses(
            instance, "test_cache0.jsonl", storage_name, started_cluster, bucket
        )

        run_describe_query(
            instance, "test_cache0.jsonl", storage_name, started_cluster, bucket
        )
        check_cache_hits(
            instance, "test_cache0.jsonl", storage_name, started_cluster, bucket
        )

        instance.query(
            f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_cache0.jsonl') select * from numbers(100) settings s3_truncate_on_insert=1"
        )
        time.sleep(1)

        run_describe_query(
            instance, "test_cache0.jsonl", storage_name, started_cluster, bucket
        )
        check_cache_invalidations(
            instance, "test_cache0.jsonl", storage_name, started_cluster, bucket
        )

        instance.query(
            f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_cache1.jsonl') select * from numbers(100) settings s3_truncate_on_insert=1"
        )
        time.sleep(1)

        run_describe_query(
            instance, "test_cache1.jsonl", storage_name, started_cluster, bucket
        )
        check_cache(instance, ["test_cache0.jsonl", "test_cache1.jsonl"])
        check_cache_misses(
            instance, "test_cache1.jsonl", storage_name, started_cluster, bucket
        )

        run_describe_query(
            instance, "test_cache1.jsonl", storage_name, started_cluster, bucket
        )
        check_cache_hits(
            instance, "test_cache1.jsonl", storage_name, started_cluster, bucket
        )

        instance.query(
            f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_cache2.jsonl') select * from numbers(100) settings s3_truncate_on_insert=1"
        )
        time.sleep(1)

        run_describe_query(
            instance, "test_cache2.jsonl", storage_name, started_cluster, bucket
        )
        check_cache(instance, ["test_cache1.jsonl", "test_cache2.jsonl"])
        check_cache_misses(
            instance, "test_cache2.jsonl", storage_name, started_cluster, bucket
        )
        check_cache_evictions(
            instance, "test_cache2.jsonl", storage_name, started_cluster, bucket
        )

        run_describe_query(
            instance, "test_cache2.jsonl", storage_name, started_cluster, bucket
        )
        check_cache_hits(
            instance, "test_cache2.jsonl", storage_name, started_cluster, bucket
        )

        run_describe_query(
            instance, "test_cache1.jsonl", storage_name, started_cluster, bucket
        )
        check_cache_hits(
            instance, "test_cache1.jsonl", storage_name, started_cluster, bucket
        )

        run_describe_query(
            instance, "test_cache0.jsonl", storage_name, started_cluster, bucket
        )
        check_cache(instance, ["test_cache0.jsonl", "test_cache1.jsonl"])
        check_cache_misses(
            instance, "test_cache0.jsonl", storage_name, started_cluster, bucket
        )
        check_cache_evictions(
            instance, "test_cache0.jsonl", storage_name, started_cluster, bucket
        )

        run_describe_query(
            instance, "test_cache2.jsonl", storage_name, started_cluster, bucket
        )
        check_cache(instance, ["test_cache0.jsonl", "test_cache2.jsonl"])
        check_cache_misses(
            instance, "test_cache2.jsonl", storage_name, started_cluster, bucket
        )
        check_cache_evictions(
            instance, "test_cache2.jsonl", storage_name, started_cluster, bucket
        )

        run_describe_query(
            instance, "test_cache2.jsonl", storage_name, started_cluster, bucket
        )
        check_cache_hits(
            instance, "test_cache2.jsonl", storage_name, started_cluster, bucket
        )

        run_describe_query(
            instance, "test_cache0.jsonl", storage_name, started_cluster, bucket
        )
        check_cache_hits(
            instance, "test_cache0.jsonl", storage_name, started_cluster, bucket
        )

        instance.query(
            f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_cache3.jsonl') select * from numbers(100) settings s3_truncate_on_insert=1"
        )
        time.sleep(1)

        files = "test_cache{0,1,2,3}.jsonl"
        run_describe_query(instance, files, storage_name, started_cluster, bucket)
        check_cache_hits(instance, files, storage_name, started_cluster, bucket)

        instance.query(f"system clear schema cache for {storage_name}")
        check_cache(instance, [])

        run_describe_query(instance, files, storage_name, started_cluster, bucket)
        check_cache_misses(instance, files, storage_name, started_cluster, bucket, 4)

        instance.query("system clear schema cache")
        check_cache(instance, [])

        run_describe_query(instance, files, storage_name, started_cluster, bucket)
        check_cache_misses(instance, files, storage_name, started_cluster, bucket, 4)

        instance.query("system clear schema cache")

        instance.query(
            f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_cache0.csv') select * from numbers(100) settings s3_truncate_on_insert=1"
        )
        time.sleep(1)

        res = run_count_query(
            instance, "test_cache0.csv", storage_name, started_cluster, bucket
        )

        assert int(res) == 100

        check_cache(instance, ["test_cache0.csv"])
        check_cache_misses(
            instance, "test_cache0.csv", storage_name, started_cluster, bucket
        )

        res = run_count_query(
            instance, "test_cache0.csv", storage_name, started_cluster, bucket
        )
        assert int(res) == 100

        check_cache_hits(
            instance, "test_cache0.csv", storage_name, started_cluster, bucket
        )

        instance.query(
            f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_cache0.csv') select * from numbers(200) settings s3_truncate_on_insert=1"
        )
        time.sleep(1)

        res = run_count_query(
            instance, "test_cache0.csv", storage_name, started_cluster, bucket
        )

        assert int(res) == 200

        check_cache_invalidations(
            instance, "test_cache0.csv", storage_name, started_cluster, bucket
        )

        instance.query(
            f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_cache1.csv') select * from numbers(100) settings s3_truncate_on_insert=1"
        )
        time.sleep(1)

        res = run_count_query(
            instance, "test_cache1.csv", storage_name, started_cluster, bucket
        )

        assert int(res) == 100
        check_cache(instance, ["test_cache0.csv", "test_cache1.csv"])
        check_cache_misses(
            instance, "test_cache1.csv", storage_name, started_cluster, bucket
        )

        res = run_count_query(
            instance, "test_cache1.csv", storage_name, started_cluster, bucket
        )
        assert int(res) == 100
        check_cache_hits(
            instance, "test_cache1.csv", storage_name, started_cluster, bucket
        )

        res = run_count_query(
            instance, "test_cache{0,1}.csv", storage_name, started_cluster, bucket
        )
        assert int(res) == 300
        check_cache_hits(
            instance, "test_cache{0,1}.csv", storage_name, started_cluster, bucket, 2
        )

        instance.query(f"system clear schema cache for {storage_name}")
        check_cache(instance, [])

        res = run_count_query(
            instance, "test_cache{0,1}.csv", storage_name, started_cluster, bucket
        )
        assert int(res) == 300
        check_cache_misses(
            instance, "test_cache{0,1}.csv", storage_name, started_cluster, bucket, 2
        )

        instance.query(f"system clear schema cache for {storage_name}")
        check_cache(instance, [])

        instance.query(
            f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_cache.parquet') select * from numbers(100) settings s3_truncate_on_insert=1"
        )
        time.sleep(1)

        res = instance.query(
            f"select count() from {storage_name}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_cache.parquet')"
        )
        assert int(res) == 100
        check_cache_misses(
            instance, "test_cache.parquet", storage_name, started_cluster, bucket
        )
        check_cache_hits(
            instance, "test_cache.parquet", storage_name, started_cluster, bucket
        )
        check_cahce_num_rows_hits(
            instance, "test_cache.parquet", storage_name, started_cluster, bucket
        )

    test("s3")
    test("url")


def test_ast_auth_headers(started_cluster):
    bucket = started_cluster.minio_restricted_bucket
    instance = started_cluster.instances["s3_non_default"]  # type: ClickHouseInstance
    filename = "test.csv"

    result = instance.query_and_get_error(
        f"select count() from s3('http://resolver:8080/{bucket}/{filename}', 'CSV', 'dummy String')"
    )

    assert "HTTP response code: 403" in result
    assert "S3_ERROR" in result

    result = instance.query(
        f"select * from s3('http://resolver:8080/{bucket}/{filename}', 'CSV', headers(Authorization=`Bearer TOKEN`))"
    )

    assert result.strip() == "1\t2\t3"


def test_environment_credentials(started_cluster):
    bucket = started_cluster.minio_restricted_bucket

    instance = started_cluster.instances["s3_with_environment_credentials"]
    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_cache3.jsonl') select * from numbers(100) settings s3_truncate_on_insert=1"
    )
    assert (
        "100"
        == instance.query(
            f"select count() from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_cache3.jsonl')"
        ).strip()
    )

    # manually defined access key should override from env
    with pytest.raises(helpers.client.QueryRuntimeException) as ei:
        instance.query(
            f"select count() from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_cache4.jsonl', 'aws', 'aws123')"
        )

        assert ei.value.returncode == 243
        assert "HTTP response code: 403" in ei.value.stderr


def test_s3_server_credentials_anonymous_on_reload(started_cluster):
    # A stored `S3` table whose definition resolves the server's own (environment) credentials must, after a
    # restart, be loaded with an anonymous client instead of silently regaining the server identity -- and
    # the server must still start. This exercises the metadata-load fallback in `getClient`, governed by the
    # server setting `s3_load_table_anonymously_if_credentials_restricted` (default 1), which depends on
    # `is_loading_from_existing_metadata` being propagated through the storage constructor.
    instance = started_cluster.instances["s3_environment_credentials_restricted"]
    bucket = started_cluster.minio_restricted_bucket
    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/server_credentials_reload.jsonl"

    # Creating the table resolves the server credentials (the bare URL uses the global <s3>
    # use_environment_credentials), so it requires opting in; the default is to refuse such user queries.
    allow = {"s3_allow_server_credentials_in_user_queries": 1, "s3_truncate_on_insert": 1}

    instance.query("DROP TABLE IF EXISTS t_server_credentials_reload")
    assert "ACCESS_DENIED" in instance.query_and_get_error(
        f"CREATE TABLE t_server_credentials_reload (number UInt64) ENGINE = S3('{url}', 'JSONEachRow')"
    )
    instance.query(
        f"CREATE TABLE t_server_credentials_reload (number UInt64) ENGINE = S3('{url}', 'JSONEachRow')",
        settings=allow,
    )
    instance.query(
        "INSERT INTO t_server_credentials_reload SELECT * FROM numbers(100)",
        settings=allow,
    )
    # The client built at creation uses the server credentials. Reading back must opt in too: the create-time
    # client is only reused by sessions with the same restriction mode, so a non-opted-in read rebuilds the
    # client anonymously and would not see the data.
    assert (
        instance.query(
            "SELECT count() FROM t_server_credentials_reload", settings=allow
        ).strip()
        == "100"
    )

    # On restart the table is loaded from existing metadata under the default restriction. The server must
    # still start (the table must not abort startup) and the table is loaded with an anonymous client.
    instance.restart_clickhouse()

    assert instance.query("SELECT 1").strip() == "1"
    assert "t_server_credentials_reload" in instance.query("SHOW TABLES")

    # A default (non-opted-in) read keeps the anonymous client built at load time, so it cannot read the
    # private bucket and must not silently fall back to the server identity.
    with pytest.raises(helpers.client.QueryRuntimeException):
        instance.query("SELECT count() FROM t_server_credentials_reload")

    # An opted-in read does not upgrade the client either: it is shared with restricted sessions, which may
    # be reading through it at the same time.
    with pytest.raises(helpers.client.QueryRuntimeException):
        instance.query("SELECT count() FROM t_server_credentials_reload", settings=allow)

    instance.query("DROP TABLE IF EXISTS t_server_credentials_reload")


def test_s3_table_function_server_credentials_anonymous_on_reload(started_cluster):
    # A table stored as `AS s3(...)` or `AS url('s3://...')` has the same fallback as `ENGINE = S3`.
    instance = started_cluster.instances["s3_environment_credentials_restricted"]
    endpoint = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}"
    path = f"{started_cluster.minio_restricted_bucket}/table_function_reload.csv"
    tables = {
        "t_s3_function_reload": f"s3('{endpoint}/{path}', 'CSV', 'x UInt8')",
        "t_url_function_reload": f"url('s3://{path}', 'CSV', 'x UInt8')",
        "t_s3_function_no_structure_reload": f"s3('{endpoint}/{path}', 'CSV')",
    }
    # Sorted after `use_environment_credentials.xml`.
    config_path = "/etc/clickhouse-server/config.d/zz_table_function_reload.xml"

    def write_config(use_environment_credentials):
        instance.replace_config(
            config_path,
            f"<clickhouse><s3><use_environment_credentials>{use_environment_credentials}</use_environment_credentials></s3>"
            f"<url_scheme_mappers><s3><to>{endpoint}/{{bucket}}</to></s3></url_scheme_mappers></clickhouse>",
        )

    try:
        write_config(0)
        instance.query("SYSTEM RELOAD CONFIG")
        for table, function in tables.items():
            instance.query(f"CREATE TABLE {table} (x UInt8) AS {function}")

        write_config(1)
        instance.restart_clickhouse()

        for table, function in tables.items():
            error = instance.query_and_get_error(f"SELECT * FROM {table}")
            assert "HTTP response code: 403" in error and "(S3_ERROR)" in error, error
            # A new table is still refused, except without a structure: that one creates its client at the first read.
            if table != "t_s3_function_no_structure_reload":
                error = instance.query_and_get_error(f"CREATE TABLE {table}_new (x UInt8) AS {function}")
                assert "(ACCESS_DENIED)" in error, error
    finally:
        instance.exec_in_container(["rm", "-f", config_path])
        instance.query("SYSTEM RELOAD CONFIG")
        for table in tables:
            instance.query(f"DROP TABLE IF EXISTS {table}")


def test_stored_table_sends_own_headers_after_restart(started_cluster):
    # The mock refuses a request without the header of the table, or with the `Authorization` of `defaultS3.xml`.
    node = started_cluster.instances["dummy_without_named_collections"]
    tables = {
        "t_own_headers_keys": "'user', 'secret'",
        "t_own_headers_nosign": "NOSIGN",
    }
    try:
        for table, credentials in tables.items():
            node.query(
                f"CREATE TABLE {table} (x UInt64) ENGINE = S3('http://resolver:8080/tenant-token/k.csv', "
                f"{credentials}, 'CSV', headers('X-Tenant-Token' = 'TOKEN'))"
            )
        for restart in [False, True]:
            if restart:
                node.restart_clickhouse()
            for table in tables:
                assert node.query(f"SELECT * FROM {table}") == "1\n", (table, restart)
    finally:
        for table in tables:
            node.query(f"DROP TABLE IF EXISTS {table}")


def test_dynamic_s3_disk_persisted_opt_in_survives_reload(started_cluster):
    # A dynamic `disk(type = s3, ...)` created with the credential opt-in records the allowance in its stored
    # definition (a `_server_credentials_allowed` marker), so on restart it keeps using the server credentials
    # instead of being downgraded to anonymous. The table stays readable across restart without re-opting in.
    instance = started_cluster.instances["s3_environment_credentials_restricted_disk"]
    bucket = started_cluster.minio_restricted_bucket
    disk_endpoint = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/dynamic_disk_reload/"
    allow = {"s3_allow_server_credentials_in_user_queries": 1}
    disk_def = f"disk(type = s3, endpoint = '{disk_endpoint}', use_environment_credentials = 1)"

    instance.query("DROP TABLE IF EXISTS t_dynamic_disk SYNC")
    # Creating the table requires opting in -- the disk resolves the server's environment credentials.
    assert "ACCESS_DENIED" in instance.query_and_get_error(
        f"CREATE TABLE t_dynamic_disk (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = {disk_def}"
    )
    instance.query(
        f"CREATE TABLE t_dynamic_disk (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = {disk_def}",
        settings=allow,
    )
    instance.query("INSERT INTO t_dynamic_disk SELECT * FROM numbers(100)", settings=allow)
    assert instance.query("SELECT count() FROM t_dynamic_disk").strip() == "100"

    # The opt-in is persisted in the disk definition, so after a restart (no session opt-in in the reload
    # context) the disk keeps its server credentials and the table is still readable -- no anonymous downgrade.
    instance.restart_clickhouse()
    assert instance.query("SELECT count() FROM t_dynamic_disk").strip() == "100"

    instance.query("DROP TABLE t_dynamic_disk SYNC")


def test_dynamic_s3_disk_user_marker_is_not_honored(started_cluster):
    # The `_server_credentials_allowed` marker is an internal mechanism written by the server only for a disk
    # that needed server credentials while the session opted in. A user must not be able to pre-seed it in a
    # disk definition to bypass the restriction on a later reload, so any user-supplied marker is stripped.
    instance = started_cluster.instances["s3_environment_credentials_restricted_disk"]
    bucket = started_cluster.minio_restricted_bucket
    disk_endpoint = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/user_marker/"

    # A disk that resolves the server credentials is still refused at create time even if the marker is
    # pre-seeded: the marker is ignored on a fresh create (it is only honored when loading from metadata).
    instance.query("DROP TABLE IF EXISTS t_user_marker SYNC")
    assert "ACCESS_DENIED" in instance.query_and_get_error(
        f"CREATE TABLE t_user_marker (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS "
        f"disk = disk(type = s3, endpoint = '{disk_endpoint}', use_environment_credentials = 1, "
        f"_server_credentials_allowed = 1)"
    )

    # A disk with explicit keys is allowed (it does not rely on server credentials), but the pre-seeded marker
    # is stripped from the stored definition, so it cannot be trusted to relax the check on a later reload.
    instance.query(
        f"CREATE TABLE t_user_marker (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS "
        f"disk = disk(type = s3, endpoint = '{disk_endpoint}', access_key_id = 'minio', "
        f"secret_access_key = 'ClickHouse_Minio_P@ssw0rd', _server_credentials_allowed = 1)"
    )
    create_query = instance.query(
        "SELECT create_table_query FROM system.tables WHERE database = 'default' AND name = 't_user_marker'"
    )
    assert "_server_credentials_allowed" not in create_query, create_query
    instance.query("DROP TABLE t_user_marker SYNC")

    # The disk configuration parser accepts and ignores extra values, so a marker with one is stripped too.
    instance.query(
        f"CREATE TABLE t_user_marker (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS "
        f"disk = disk(type = s3, endpoint = '{disk_endpoint}', access_key_id = 'minio', "
        f"secret_access_key = 'ClickHouse_Minio_P@ssw0rd', equals(_server_credentials_allowed, 1, 'extra'))"
    )
    create_query = instance.query(
        "SELECT create_table_query FROM system.tables WHERE database = 'default' AND name = 't_user_marker'"
    )
    assert "_server_credentials_allowed" not in create_query, create_query

    instance.query("DROP TABLE t_user_marker SYNC")


def test_system_table_s3_disk_uses_server_credentials_with_server_setting(started_cluster):
    # A dynamic S3 disk of a `system`-database table is server-internal infrastructure (the cloud operator
    # attaches system tables to S3 with the server's identity). With the server setting
    # s3_allow_server_credentials_for_system_table_disks = 1 it may use the server's ambient credentials despite
    # the default user-query restriction, and -- unlike the session opt-in -- this survives a restart, because
    # the exemption is re-evaluated from server config on metadata reload. In production a regular user cannot
    # create a `system` table (the permission is removed), so only the operator reaches this exemption.
    instance = started_cluster.instances["s3_system_table_disk"]
    bucket = started_cluster.minio_restricted_bucket
    disk_endpoint = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/system_disk/"
    disk_def = f"disk(type = s3, endpoint = '{disk_endpoint}', use_environment_credentials = 1)"

    instance.query("DROP TABLE IF EXISTS system.t_sys_s3 SYNC")
    instance.query(
        f"CREATE TABLE system.t_sys_s3 (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = {disk_def}"
    )
    instance.query("INSERT INTO system.t_sys_s3 SELECT * FROM numbers(100)")
    assert instance.query("SELECT count() FROM system.t_sys_s3").strip() == "100"

    # The exemption is server-level, so the disk keeps the server credentials after a restart (no anonymous
    # downgrade) and the table is still readable.
    instance.restart_clickhouse()
    assert instance.query("SELECT count() FROM system.t_sys_s3").strip() == "100"

    instance.query("DROP TABLE system.t_sys_s3 SYNC")


def test_system_table_s3_disk_restricted_without_server_setting(started_cluster):
    # Without the server setting, a `system`-database S3 disk that resolves the server credentials is still
    # refused, so the exemption is genuinely opt-in per service.
    instance = started_cluster.instances["s3_environment_credentials_restricted"]
    bucket = started_cluster.minio_restricted_bucket
    disk_endpoint = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/system_disk_norestr/"
    disk_def = f"disk(type = s3, endpoint = '{disk_endpoint}', use_environment_credentials = 1)"

    instance.query("DROP TABLE IF EXISTS system.t_sys_s3_norestr SYNC")
    assert "ACCESS_DENIED" in instance.query_and_get_error(
        f"CREATE TABLE system.t_sys_s3_norestr (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = {disk_def}"
    )


def test_s3_list_objects_failure(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]  # type: ClickHouseInstance
    filename = "test_no_list_{_partition_id}.csv"

    put_query = f"""
        INSERT INTO TABLE FUNCTION
        s3('http://resolver:8083/{bucket}/{filename}', 'CSV', 'c1 UInt32', partition_strategy='wildcard')
        PARTITION BY c1 % 20
        SELECT number FROM numbers(100)
        SETTINGS s3_truncate_on_insert=1
    """

    run_query(instance, put_query)

    T = 10
    for _ in range(0, T):
        started_cluster.exec_in_container(
            started_cluster.get_container_id("resolver"),
            [
                "curl",
                "-X",
                "POST",
                f"http://localhost:8083/reset_counters?max={random.randint(1, 15)}",
            ],
        )

        get_query = """
            SELECT sleep({seconds}) FROM s3('http://resolver:8083/{bucket}/test_no_list_*', 'CSV', 'c1 UInt32')
            SETTINGS s3_list_object_keys_size = 1, max_threads = {max_threads}, enable_s3_requests_logging = 1
            """.format(
            bucket=bucket, seconds=random.random(), max_threads=random.randint(2, 20)
        )

        with pytest.raises(helpers.client.QueryRuntimeException) as ei:
            result = run_query(instance, get_query)
            print(result)

        assert ei.value.returncode == 243
        assert "Could not list objects" in ei.value.stderr


def test_skip_empty_files(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/skip_empty_files1.parquet', TSVRaw) select * from numbers(0) settings s3_truncate_on_insert=1"
    )

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/skip_empty_files2.parquet') select * from numbers(1) settings s3_truncate_on_insert=1"
    )

    def test(engine, setting):
        instance.query_and_get_error(
            f"select * from {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/skip_empty_files1.parquet') settings {setting}=0"
        )

        instance.query_and_get_error(
            f"select * from {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/skip_empty_files1.parquet', auto, 'number UINt64') settings {setting}=0"
        )

        instance.query_and_get_error(
            f"select * from {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/skip_empty_files1.parquet') settings {setting}=1"
        )

        res = instance.query(
            f"select * from {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/skip_empty_files1.parquet', auto, 'number UInt64') settings {setting}=1"
        )

        assert len(res) == 0

        instance.query_and_get_error(
            f"select * from {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/skip_empty_files{{1,2}}.parquet') settings {setting}=0"
        )

        instance.query_and_get_error(
            f"select * from {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/skip_empty_files{{1,2}}.parquet', auto, 'number UInt64') settings {setting}=0"
        )

        res = instance.query(
            f"select * from {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/skip_empty_files{{1,2}}.parquet') settings {setting}=1"
        )

        assert int(res) == 0

        res = instance.query(
            f"select * from {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/skip_empty_files{{1,2}}.parquet', auto, 'number UInt64') settings {setting}=1"
        )

        assert int(res) == 0

    test("s3", "s3_skip_empty_files")
    test("url", "engine_url_skip_empty_files")

    res = instance.query(
        f"select * from url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/skip_empty_files{{1|2}}.parquet') settings engine_url_skip_empty_files=1"
    )

    assert int(res) == 0

    res = instance.query(
        f"select * from url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/skip_empty_files{{11|1|22}}.parquet', auto, 'number UInt64') settings engine_url_skip_empty_files=1"
    )

    assert len(res.strip()) == 0


def test_read_subcolumns(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_subcolumns.tsv', auto, 'a Tuple(b Tuple(c UInt32, d UInt32), e UInt32)') select  ((1, 2), 3) SETTINGS s3_truncate_on_insert=1"
    )

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_subcolumns.jsonl', auto, 'a Tuple(b Tuple(c UInt32, d UInt32), e UInt32)') select  ((1, 2), 3)  SETTINGS s3_truncate_on_insert=1"
    )

    res = instance.query(
        f"select a.b.d, _path, a.b, _file, a.e from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_subcolumns.tsv', auto, 'a Tuple(b Tuple(c UInt32, d UInt32), e UInt32)')"
    )

    assert res == "2\troot/test_subcolumns.tsv\t(1,2)\ttest_subcolumns.tsv\t3\n"

    res = instance.query(
        f"select a.b.d, _path, a.b, _file, a.e from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_subcolumns.jsonl', auto, 'a Tuple(b Tuple(c UInt32, d UInt32), e UInt32)')"
    )

    assert res == "2\troot/test_subcolumns.jsonl\t(1,2)\ttest_subcolumns.jsonl\t3\n"

    res = instance.query(
        f"select x.b.d, _path, x.b, _file, x.e from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_subcolumns.jsonl', auto, 'x Tuple(b Tuple(c UInt32, d UInt32), e UInt32)')"
    )

    assert res == "0\troot/test_subcolumns.jsonl\t(0,0)\ttest_subcolumns.jsonl\t0\n"

    res = instance.query(
        f"select x.b.d, _path, x.b, _file, x.e from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_subcolumns.jsonl', auto, 'x Tuple(b Tuple(c UInt32, d UInt32), e UInt32) default ((42, 42), 42)')"
    )

    assert res == "42\troot/test_subcolumns.jsonl\t(42,42)\ttest_subcolumns.jsonl\t42\n"

    res = instance.query(
        f"select a.b.d, _path, a.b, _file, a.e from url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_subcolumns.tsv', auto, 'a Tuple(b Tuple(c UInt32, d UInt32), e UInt32)')"
    )

    assert res == "2\t/root/test_subcolumns.tsv\t(1,2)\ttest_subcolumns.tsv\t3\n"

    res = instance.query(
        f"select a.b.d, _path, a.b, _file, a.e from url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_subcolumns.jsonl', auto, 'a Tuple(b Tuple(c UInt32, d UInt32), e UInt32)')"
    )

    assert res == "2\t/root/test_subcolumns.jsonl\t(1,2)\ttest_subcolumns.jsonl\t3\n"

    res = instance.query(
        f"select x.b.d, _path, x.b, _file, x.e from url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_subcolumns.jsonl', auto, 'x Tuple(b Tuple(c UInt32, d UInt32), e UInt32)')"
    )

    assert res == "0\t/root/test_subcolumns.jsonl\t(0,0)\ttest_subcolumns.jsonl\t0\n"

    res = instance.query(
        f"select x.b.d, _path, x.b, _file, x.e from url('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_subcolumns.jsonl', auto, 'x Tuple(b Tuple(c UInt32, d UInt32), e UInt32) default ((42, 42), 42)')"
    )

    assert (
        res == "42\t/root/test_subcolumns.jsonl\t(42,42)\ttest_subcolumns.jsonl\t42\n"
    )


def test_read_subcolumn_time(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_subcolumn_time.tsv', auto, 'a UInt32') select  (42)  SETTINGS s3_truncate_on_insert=1"
    )

    res = instance.query(
        f"select a, dateDiff('minute', _time, now()) < 59 from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_subcolumn_time.tsv', auto, 'a UInt32')"
    )

    assert res == "42\t1\n"


def test_filtering_by_file_or_path(started_cluster):
    id = uuid.uuid4()
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_filter1.tsv', auto, 'x UInt64') select 1 SETTINGS s3_truncate_on_insert=1"
    )

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_filter2.tsv', auto, 'x UInt64') select 2 SETTINGS s3_truncate_on_insert=1"
    )

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_filter3.tsv', auto, 'x UInt64') select 3 SETTINGS s3_truncate_on_insert=1"
    )

    instance.query(
        f"select count(), '{id}' from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_filter*.tsv') where _file = 'test_filter1.tsv'"
    )

    instance.query("SYSTEM FLUSH LOGS")

    result = instance.query(
        f"SELECT ProfileEvents['EngineFileLikeReadFiles'] FROM system.query_log WHERE query like '%{id}%' AND type='QueryFinish'"
    )

    assert int(result) == 1

    assert 0 == int(
        instance.query(
            f"select count() from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_filter*.tsv') where _file = 'kek'"
        )
    )


def test_union_schema_inference_mode(started_cluster):
    id = uuid.uuid4()
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["s3_non_default"]
    file_name_prefix = f"test_union_schema_inference_{id}_"

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file_name_prefix}1.jsonl') select 1 as a SETTINGS s3_truncate_on_insert=1"
    )

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file_name_prefix}2.jsonl') select 2 as b SETTINGS s3_truncate_on_insert=1"
    )

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file_name_prefix}3.jsonl') select 2 as c SETTINGS s3_truncate_on_insert=1"
    )

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file_name_prefix}4.jsonl', TSV) select 'Error' SETTINGS s3_truncate_on_insert=1"
    )

    for engine in ["s3", "url"]:
        instance.query("system clear schema cache for s3")

        result = instance.query(
            f"desc {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file_name_prefix}{{1,2,3}}.jsonl') settings schema_inference_mode='union', describe_compact_output=1 format TSV"
        )
        assert result == "a\tNullable(Int64)\nb\tNullable(Int64)\nc\tNullable(Int64)\n"

        result = instance.query(
            f"select schema_inference_mode, splitByChar('/', source)[-1] as file, schema from system.schema_inference_cache where source like '%{file_name_prefix}%' order by file format TSV"
        )
        assert (
            result == f"UNION\t{file_name_prefix}1.jsonl\ta Nullable(Int64)\n"
            f"UNION\t{file_name_prefix}2.jsonl\tb Nullable(Int64)\n"
            f"UNION\t{file_name_prefix}3.jsonl\tc Nullable(Int64)\n"
        )
        result = instance.query(
            f"select * from {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file_name_prefix}{{1,2,3}}.jsonl') order by tuple(*) settings schema_inference_mode='union', describe_compact_output=1 format TSV"
        )
        assert result == "1\t\\N\t\\N\n" "\\N\t2\t\\N\n" "\\N\t\\N\t2\n"

        instance.query(f"system clear schema cache for {engine}")
        result = instance.query(
            f"desc {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file_name_prefix}2.jsonl') settings schema_inference_mode='union', describe_compact_output=1 format TSV"
        )
        assert result == "b\tNullable(Int64)\n"

        result = instance.query(
            f"desc {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file_name_prefix}{{1,2,3}}.jsonl') settings schema_inference_mode='union', describe_compact_output=1 format TSV"
        )
        assert (
            result == "a\tNullable(Int64)\n"
            "b\tNullable(Int64)\n"
            "c\tNullable(Int64)\n"
        )

        error = instance.query_and_get_error(
            f"desc {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file_name_prefix}{{1,2,3,4}}.jsonl') settings schema_inference_mode='union', describe_compact_output=1 format TSV"
        )
        assert "CANNOT_EXTRACT_TABLE_STRUCTURE" in error


def test_s3_format_detection(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    instance.query(
        f"insert into table function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_format_detection0', 'JSONEachRow', 'x UInt64, y String') select number, 'str_' || toString(number) from numbers(0) settings s3_truncate_on_insert=1"
    )

    instance.query(
        f"insert into table function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_format_detection1', 'JSONEachRow', 'x UInt64, y String') select number, 'str_' || toString(number) from numbers(5) settings s3_truncate_on_insert=1"
    )

    expected_result = instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_format_detection1', 'JSONEachRow', 'x UInt64, y String')"
    )

    expected_desc_result = instance.query(
        f"desc s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_format_detection1', 'JSONEachRow')"
    )

    for engine in ["s3", "url"]:
        desc_result = instance.query(
            f"desc {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_format_detection1')"
        )

        assert desc_result == expected_desc_result

        result = instance.query(
            f"select * from {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_format_detection1')"
        )

        assert result == expected_result

        result = instance.query(
            f"select * from {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_format_detection1', auto, 'x UInt64, y String')"
        )

        assert result == expected_result

        result = instance.query(
            f"select * from {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_format_detection{{0,1}}', auto, 'x UInt64, y String')"
        )

        assert result == expected_result

        instance.query(f"system clear schema cache for {engine}")

        result = instance.query(
            f"select * from {engine}('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_format_detection{{0,1}}', auto, 'x UInt64, y String')"
        )

        assert result == expected_result


def test_respect_object_existence_on_partitioned_write(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]

    instance.query(
        f"insert into table function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_partitioned_write42.csv', 'CSV', 'x UInt64') select 42 settings s3_truncate_on_insert=1"
    )

    result = instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_partitioned_write42.csv')"
    )

    assert int(result) == 42

    error = instance.query_and_get_error(
        f"insert into table function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_partitioned_write{{_partition_id}}.csv', 'CSV', 'x UInt64', partition_strategy='wildcard') partition by 42 select 42 settings s3_truncate_on_insert=0"
    )

    assert "BAD_ARGUMENTS" in error

    instance.query(
        f"insert into table function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_partitioned_write{{_partition_id}}.csv', 'CSV', 'x UInt64', partition_strategy='wildcard') partition by 42 select 43 settings s3_truncate_on_insert=1"
    )

    result = instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_partitioned_write42.csv')"
    )

    assert int(result) == 43

    instance.query(
        f"insert into table function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_partitioned_write{{_partition_id}}.csv', 'CSV', 'x UInt64', partition_strategy='wildcard') partition by 42 select 44 settings s3_truncate_on_insert=0, s3_create_new_file_on_insert=1"
    )

    result = instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_partitioned_write42.1.csv')"
    )

    assert int(result) == 44


def test_filesystem_cache(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]
    table_name = f"test_filesystem_cache-{uuid.uuid4()}"

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}.tsv', auto, 'x UInt64') select number from numbers(100) SETTINGS s3_truncate_on_insert=1"
    )

    query_id = f"{table_name}-{uuid.uuid4()}"
    instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}.tsv') SETTINGS filesystem_cache_name = 'cache1', enable_filesystem_cache=1",
        query_id=query_id,
    )

    instance.query("SYSTEM FLUSH LOGS")

    count = int(
        instance.query(
            f"SELECT ProfileEvents['CachedReadBufferCacheWriteBytes'] FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        )
    )

    assert count == 290
    assert 0 < int(
        instance.query(
            f"SELECT ProfileEvents['S3GetObject'] FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        )
    )

    instance.query("SYSTEM CLEAR SCHEMA CACHE")

    query_id = f"{table_name}-{uuid.uuid4()}"
    instance.query(
        f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}.tsv') SETTINGS filesystem_cache_name = 'cache1', enable_filesystem_cache=1",
        query_id=query_id,
    )

    instance.query("SYSTEM FLUSH LOGS")

    assert count * 2 == int(
        instance.query(
            f"SELECT ProfileEvents['CachedReadBufferReadFromCacheBytes'] FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        )
    )
    assert 0 == int(
        instance.query(
            f"SELECT ProfileEvents['CachedReadBufferCacheWriteBytes'] FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        )
    )
    assert 0 == int(
        instance.query(
            f"SELECT ProfileEvents['S3GetObject'] FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        )
    )
    instance.query("SYSTEM FLUSH LOGS")

    total_count = int(
        instance.query(
            f"SELECT count() FROM system.text_log WHERE query_id = '{query_id}' and message ilike '%Boundary alignment:%'"
        )
    )
    assert total_count > 0
    count = int(
        instance.query(
            f"SELECT count() FROM system.text_log WHERE query_id = '{query_id}' and message ilike '%Boundary alignment: 0%'"
        )
    )
    assert count == total_count


def test_page_cache(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]
    table_name = f"test_page_cache-{uuid.uuid4()}"

    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}.tsv', auto, 'x UInt64') select number from numbers(100) SETTINGS s3_truncate_on_insert=1"
    )

    query_id = f"{table_name}-{uuid.uuid4()}"
    assert "100\n" == instance.query(
        f"select sum(ignore(*) + 1) from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}.tsv') SETTINGS use_page_cache_for_object_storage=1",
        query_id=query_id,
    )

    instance.query("SYSTEM FLUSH LOGS")

    misses, gets = instance.query(
        f"SELECT ProfileEvents['PageCacheMisses'], ProfileEvents['S3GetObject'] FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
    ).split('\t')
    assert 0 < int(misses)
    assert 0 < int(gets)

    instance.query("SYSTEM CLEAR SCHEMA CACHE")

    query_id = f"{table_name}-{uuid.uuid4()}"
    assert "100\n" == instance.query(
        f"select sum(ignore(*) + 1) from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}.tsv') SETTINGS use_page_cache_for_object_storage=1",
        query_id=query_id,
    )

    instance.query("SYSTEM FLUSH LOGS")

    misses, hits, gets = instance.query(
        f"SELECT ProfileEvents['PageCacheMisses'], ProfileEvents['PageCacheHits'], ProfileEvents['S3GetObject'] FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
    ).split('\t')
    assert 0 < int(hits)
    assert 0 == int(misses)
    assert 0 == int(gets)

    # Overwrite the object to test cache invalidation (based on etag).
    instance.query(
        f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}.tsv', auto, 'x UInt64') select number from numbers(50) SETTINGS s3_truncate_on_insert=1"
    )

    query_id = f"{table_name}-{uuid.uuid4()}"
    assert "50\n" == instance.query(
        f"select sum(ignore(*) + 1) from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}.tsv') SETTINGS use_page_cache_for_object_storage=1",
        query_id=query_id,
    )

    instance.query("SYSTEM FLUSH LOGS")

    misses, gets = instance.query(
        f"SELECT ProfileEvents['PageCacheMisses'], ProfileEvents['S3GetObject'] FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
    ).split('\t')
    assert 0 < int(misses)
    assert 0 < int(gets)


def test_cache_key_includes_storage(started_cluster):
    # The same key with the same content, so the same ETag, in another bucket or behind another endpoint:
    # the filesystem cache and the page cache must not serve it the entry filled by the first object.
    instance = started_cluster.instances["dummy"]
    table_name = f"test_cache_key_includes_storage-{uuid.uuid4()}"
    host = f"{started_cluster.minio_host}:{started_cluster.minio_port}"
    ip = f"{started_cluster.minio_ip}:{started_cluster.minio_port}"

    for bucket in [started_cluster.minio_bucket, started_cluster.minio_bucket_2]:
        instance.query(
            f"insert into function s3('http://{host}/{bucket}/{table_name}.tsv', auto, 'x UInt64') select number from numbers(100) SETTINGS s3_truncate_on_insert=1"
        )

    urls = [
        f"http://{host}/{started_cluster.minio_bucket}/{table_name}.tsv",
        f"http://{ip}/{started_cluster.minio_bucket}/{table_name}.tsv",
        f"http://{host}/{started_cluster.minio_bucket_2}/{table_name}.tsv",
    ]
    for settings in ["filesystem_cache_name = 'cache1', enable_filesystem_cache=1", "use_page_cache_for_object_storage=1"]:
        for url in urls:
            query_id = f"{table_name}-{uuid.uuid4()}"
            assert "100\n" == instance.query(
                f"select sum(ignore(*) + 1) from s3('{url}', 'TSV', 'x UInt64') SETTINGS {settings}",
                query_id=query_id,
            )

            instance.query("SYSTEM FLUSH LOGS")

            assert 0 < int(
                instance.query(
                    f"SELECT ProfileEvents['S3GetObject'] FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
                )
            )


def test_archive(started_cluster):
    uuid.uuid4()

    node = started_cluster.instances["dummy"]
    node2 = started_cluster.instances["dummy2"]
    node_old = started_cluster.instances["dummy_old"]
    try:
        need_restart = CLICKHOUSE_CI_MIN_TESTED_VERSION not in node_old.query(
            "SELECT version()"
        )
    except Exception:
        need_restart = True
    if need_restart:
        node_old.restart_with_original_version(clear_data_dir=True)

    assert (
        "false"
        == node2.query(
            "SELECT getSetting('cluster_function_process_archive_on_multiple_nodes')"
        ).strip()
    )
    assert (
        "true"
        == node.query(
            "SELECT getSetting('cluster_function_process_archive_on_multiple_nodes')"
        ).strip()
    )

    function = f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/minio_data/archive* :: example*.csv', 'minio', '{minio_secret_key}')"

    expected_paths = 7
    expected_paths_list = node.query(f"SELECT distinct(_path) FROM {function}")

    cluster_function_old = f"s3Cluster(cluster_with_old_server, 'http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/minio_data/archive* :: example*.csv', 'minio', '{minio_secret_key}')"
    cluster_function_new = f"s3Cluster(cluster, 'http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/minio_data/archive* :: example*.csv', 'minio', '{minio_secret_key}')"

    paths_list_new = node.query(
        f"SELECT distinct(_path) FROM {cluster_function_new} SETTINGS cluster_function_process_archive_on_multiple_nodes = 1"
    )
    assert "Failed to get object info" in node.query_and_get_error(
        f"SELECT distinct(_path) FROM {cluster_function_old} SETTINGS max_threads=1"
    )

    assert expected_paths == int(node.query(f"SELECT uniqExact(_path) FROM {function}"))

    query_id = f"query_{uuid.uuid4()}"
    assert expected_paths == int(
        node2.query(
            f"SELECT uniqExact(_path) FROM {cluster_function_old}",
            query_id=query_id,
        )
    )
    node.query("SYSTEM FLUSH LOGS")
    node.contains_in_log("Will send over the whole archive")

    assert expected_paths == int(
        node.query(
            f"SELECT uniqExact(_path) FROM {cluster_function_new} SETTINGS cluster_function_process_archive_on_multiple_nodes = 1",
        )
    ), f"Processed files {paths_list_new}, expected: {expected_paths_list}"

    expected_count = 14
    assert expected_count == int(node.query(f"SELECT count() FROM {function}"))
    assert "Failed to get object info" in node.query_and_get_error(
        f"SELECT count() FROM {cluster_function_old} SETTINGS max_threads=1"
    )

    query_id = f"query_{uuid.uuid4()}"
    assert expected_count == int(
        node2.query(f"SELECT count() FROM {cluster_function_old}", query_id=query_id)
    )
    node2.query("SYSTEM FLUSH LOGS")
    assert 7 == int(
        node2.query(
            f"SELECT count() FROM system.text_log WHERE query_id = '{query_id}' AND message ilike '%send over the whole%'"
        )
    )

    assert expected_count == int(
        node.query(
            f"SELECT count() FROM {cluster_function_new} SETTINGS cluster_function_process_archive_on_multiple_nodes = 1"
        )
    )


def test_key_value_args(started_cluster):
    node = started_cluster.instances["dummy"]
    started_cluster.instances["restricted_dummy"]
    table_name = f"test_key_value_args_{generate_random_string()}"
    bucket = started_cluster.minio_bucket

    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}_data"

    # Check format.
    assert (
        "The data format cannot be detected by the contents"
        in node.query_and_get_error(
            f"insert into function s3('{url}', structure = 'a Int32, b String') select number, toString(number) from numbers(10) settings s3_truncate_on_insert=1"
        )
    )
    node.query(
        f"insert into function s3('{url}', format = TSVRaw, structure = 'a Int32, b String') select number, toString(number) from numbers(10) settings s3_truncate_on_insert=1"
    )
    node.query(
        f"insert into function s3('{url}', 'TSVRaw', structure = 'a Int32, b String') select number, toString(number) from numbers(10) settings s3_truncate_on_insert=1"
    )

    # Check structure.
    assert (
        "a\tInt32\t\t\t\t\t\nb\tString"
        in node.query(
            f"describe table s3('{url}', format = TSVRaw, structure = 'a Int32, b String')"
        ).strip()
    )
    assert 2 == int(
        node.query(
            f"select a from s3('{url}', format = TSVRaw, structure = 'a Int32, b String') where b = '2'"
        )
    )

    # Check access_key_id, secret_access_key
    assert (
        "The request signature we calculated does not match the signature you provided"
        in node.query_and_get_error(
            f"insert into function s3('{url}', structure = 'a Int32, b String', access_key_id = 'minio', secret_access_key = 'keko', format = 'TSVRaw') select number, toString(number) from numbers(10) settings s3_truncate_on_insert=1"
        )
    )
    node.query(
        f"insert into function s3('{url}', structure = 'a Int32, b String', access_key_id = 'minio', secret_access_key = '{minio_secret_key}', format = 'TSVRaw') select number, toString(number) from numbers(10) settings s3_truncate_on_insert=1"
    )
    assert 2 == int(
        node.query(
            f"select a from s3('{url}', format = TSVRaw, access_key_id = 'minio', secret_access_key = '{minio_secret_key}', structure = 'a Int32, b String') where b = '2'"
        )
    )

    # Check session_token
    assert "Failed to get object info" in node.query_and_get_error(
        f"select a from s3('{url}', format = TSVRaw, access_key_id = 'minio', secret_access_key = '{minio_secret_key}', structure = 'a Int32, b String', session_token = 'kek') where b = '2'"
    )

    # Check structure
    assert "CANNOT_PARSE_DATETIME" in node.query_and_get_error(
        f"select a from s3('{url}', format = TSVRaw, access_key_id = 'minio', secret_access_key = '{minio_secret_key}', structure = 'a Int32, b DateTime') where b = '2'"
    )

    # Check compression_method: reading non-gzip data as gzip must fail.
    # libdeflate reports "Not a gzip stream"; the zlib-ng fallback build reports "inflate failed".
    compression_error = node.query_and_get_error(
        f"select a from s3('{url}', format = TSVRaw, structure = 'a Int32, b String', access_key_id = 'minio', secret_access_key = '{minio_secret_key}', compression_method = 'gzip') where b = '2'"
    )
    assert (
        "Not a gzip stream" in compression_error
        or "inflate failed" in compression_error
    )
    assert 2 == int(
        node.query(
            f"select a from s3('{url}', format = TSVRaw, structure = 'a Int32, b String', access_key_id = 'minio', secret_access_key = '{minio_secret_key}', compression_method = 'none') where b = '2'"
        )
    )

    # Check partition strategy
    assert "is not supported" in node.query_and_get_error(
        f"insert into function s3('{url}', format = TSVRaw, structure = 'a Int32, b String', partition_strategy='hivy') partition by b select number, toString(number) from numbers(10) settings s3_truncate_on_insert=1"
    )
    node.query(
        f"insert into function s3('{url}', format = TSVRaw, structure = 'a Int32, b String', partition_strategy='hive') partition by b select number, toString(number) from numbers(10) settings s3_truncate_on_insert=1"
    )

    # Check order - positional args before key-value
    assert (
        "Expected positional arguments to go before key-value arguments"
        in node.query_and_get_error(
            f"insert into function s3('{url}', structure = 'a Int32, b String', partition_strategy='hive', TSV) partition by b select number, toString(number) from numbers(10) settings s3_truncate_on_insert=1"
        )
    )

    # Check s3Cluster
    assert 2 == int(
        node.query(
            f"select a from s3Cluster(cluster, '{url}', TSVRaw, structure = 'a Int32, b String', access_key_id = 'minio', secret_access_key = '{minio_secret_key}', compression_method = 'none') where b = '2'",
        )
    )
    assert 2 == int(
        node.query(
            f"select a from s3Cluster(cluster, '{url}', format = TSVRaw, structure = 'a Int32, b String', access_key_id = 'minio', secret_access_key = '{minio_secret_key}', compression_method = 'none') where b = '2'",
        )
    )
    assert 2 == int(
        node.query(
            f"select a from s3Cluster(cluster, '{url}', structure = 'a Int32, b String', access_key_id = 'minio', secret_access_key = '{minio_secret_key}', compression_method = 'none') where b = '2'",
        )
    )

    node.query(
        f"CREATE TABLE {table_name} (a Int32, b String) engine = S3('{url}', format = TSVRaw, access_key_id = 'minio', secret_access_key = '{minio_secret_key}', compression_method = 'gzip')"
    )
    assert (
        f"S3(\\'{url}\\', \\'TSVRaw\\', format = \\'TSVRaw\\', access_key_id = \\'minio\\', secret_access_key = \\'[HIDDEN]\\', compression_method = \\'gzip\\')"
        in node.query(f"SHOW CREATE TABLE {table_name}")
    )


def test_file_pruning_with_hive_style_partitioning(started_cluster):
    node = started_cluster.instances["dummy"]
    table_name = f"test_pruning_with_hive_style_partitioning_{generate_random_string()}"
    bucket = started_cluster.minio_bucket
    minio = started_cluster.minio_client

    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}"
    assert (
        "Partition strategy wildcard can not be used without a '_partition_id' wildcard"
        in node.query_and_get_error(
            f"""
    CREATE TABLE {table_name} (a Int32, b Int32, c String) ENGINE = S3('{url}', format = 'Parquet', partition_strategy = 'wildcard')
    PARTITION BY (b, c)
    """
        )
    )

    # `compatibility` older than `26.6` resolves
    # `file_like_engine_default_partition_strategy` to `wildcard`. Without an
    # explicit strategy, preserve the old read-only behavior instead of failing.
    node.query(
        f"""
    CREATE TABLE {table_name} (a Int32, b Int32, c String) ENGINE = S3('{url}', format = 'Parquet')
    PARTITION BY (b, c)
    """,
        settings={"compatibility": "26.5"},
    )
    node.query(f"DROP TABLE {table_name}")

    # From `26.6` onwards the default flips to `hive`, so the same statement
    # under `compatibility = '26.6'` must succeed.
    compat_table_name = f"{table_name}_compat"
    compat_url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{compat_table_name}"
    node.query(
        f"""
    CREATE TABLE {compat_table_name} (a Int32, b Int32, c String) ENGINE = S3('{compat_url}', format = 'Parquet')
    PARTITION BY (b, c)
    """,
        settings={"compatibility": "26.6"},
    )
    node.query(f"DROP TABLE {compat_table_name}")

    node.query(
        f"""
    CREATE TABLE {table_name} (a Int32, b Int32, c String) ENGINE = S3('{url}', format = 'Parquet')
    PARTITION BY (b, c)
    """
    )
    node.query(
        f"INSERT INTO {table_name} SELECT number, number % 5, toString(number % 2) FROM numbers(20)",
        settings={"use_hive_partitioning": True},
    )

    objects = []
    for obj in list(
        minio.list_objects(
            started_cluster.minio_bucket,
            prefix=table_name,
            recursive=True,
        )
    ):
        objects.append(obj.object_name)

    objects.sort()
    assert len(objects) == 10

    prefixes = []
    for object in objects:
        assert object.endswith(".parquet")
        path = Path(object)
        prefixes.append(str(path.parent))

    assert len(prefixes) == 10
    assert prefixes == [
        f"{table_name}/b=0/c=0",
        f"{table_name}/b=0/c=1",
        f"{table_name}/b=1/c=0",
        f"{table_name}/b=1/c=1",
        f"{table_name}/b=2/c=0",
        f"{table_name}/b=2/c=1",
        f"{table_name}/b=3/c=0",
        f"{table_name}/b=3/c=1",
        f"{table_name}/b=4/c=0",
        f"{table_name}/b=4/c=1",
    ]

    def check_read_files(expected, query_id, current_node):
        current_node.query("SYSTEM FLUSH LOGS")
        assert expected == int(
            current_node.query(
                f"SELECT ProfileEvents['EngineFileLikeReadFiles'] FROM system.query_log WHERE query_id = '{query_id}' AND type='QueryFinish'"
            )
        )

    # 5 files, each file contains 2 rows
    assert 5 == int(
        node.query(f"SELECT uniqExact(_path) FROM {table_name} WHERE c == '0'")
    )

    query_id = f"{table_name}_query_1"
    assert 10 == int(
        node.query(
            f"SELECT count() FROM {table_name} WHERE c == '0'", query_id=query_id
        )
    )
    # Check files are pruned.
    check_read_files(5, query_id, node)

    # 2 files, each contains 2 rows
    assert 2 == int(
        node.query(f"SELECT uniqExact(_path) FROM {table_name} WHERE b == 3")
    )

    query_id = f"{table_name}_query_2"
    assert 4 == int(
        node.query(f"SELECT count() FROM {table_name} WHERE b == 3", query_id=query_id)
    )
    # Check files are pruned.
    check_read_files(2, query_id, node)

    # 1 file with 2 rows.
    assert 1 == int(
        node.query(
            f"SELECT uniqExact(_path) FROM {table_name} WHERE b == 3 AND c == '1'"
        )
    )

    query_id = f"{table_name}_query_3"
    assert 2 == int(
        node.query(
            f"SELECT count() FROM {table_name} WHERE b == 3 AND c == '1'",
            query_id=query_id,
        )
    )
    # Check files are pruned.
    check_read_files(1, query_id, node)

    query_id = f"{table_name}_query_4"
    assert 1 == int(
        node.query(f"SELECT count() FROM {table_name} WHERE a == 1", query_id=query_id)
    )
    # Nothing is pruned, because `a` is not a partition column.
    check_read_files(10, query_id, node)

    query_id = f"{table_name}_query_5"
    node.query(
        f"""
    CREATE TABLE {table_name}_2 (a Int32, b Int32, c String) ENGINE = S3('{url}/**', format = 'Parquet')
    """
    )
    assert 5 == int(
        node.query(f"SELECT uniqExact(_path) FROM {table_name}_2 WHERE c == '0'", settings={"use_hive_partitioning": 1}, query_id=query_id)
    )
    check_read_files(5, query_id, node)

    query_id = f"{table_name}_query_6"
    node_old = started_cluster.instances["dummy_old"]
    try:
        need_restart = CLICKHOUSE_CI_MIN_TESTED_VERSION not in node_old.query(
            "SELECT version()"
        )
    except Exception:
        need_restart = True
    if need_restart:
        node_old.restart_with_original_version(clear_data_dir=True)

    # Explicit credentials: this table is queried again after `restart_with_latest_version`, and a bare-URL S3
    # table would resolve the server's environment credentials, which are restricted for user queries by
    # default and would make it inaccessible after the restart. The old version has no way to enable the
    # override (the setting does not exist there), so use explicit keys instead.
    node_old.query(
        f"""
    CREATE TABLE {table_name}_3 (a Int32) ENGINE = S3('{url}/**', 'minio', '{minio_secret_key}', 'Parquet')
    """
    )
    assert 5 == int(
        node_old.query(f"SELECT uniqExact(_path) FROM {table_name}_3 WHERE c == '0'", settings={"use_hive_partitioning": 1}, query_id=query_id)
    )
    check_read_files(5, query_id, node_old)

    query_id = f"{table_name}_query_7"
    node.query(
        f"""
    CREATE TABLE {table_name}_4 (a Int32) ENGINE = S3('{url}/**', format = 'Parquet')
    """
    )
    assert 5 == int(
        node.query(f"SELECT uniqExact(_path) FROM {table_name}_4 WHERE c == '0'", settings={"use_hive_partitioning": 1}, query_id=query_id)
    )
    check_read_files(5, query_id, node)

    node_old.restart_with_latest_version()
    query_id = f"{table_name}_query_8"
    assert 5 == int(
        node_old.query(f"SELECT uniqExact(_path) FROM {table_name}_3 WHERE c == '0'", settings={"use_hive_partitioning": 1}, query_id=query_id)
    )
    check_read_files(5, query_id, node_old)
    node_old.restart_clickhouse()



def test_partition_by_without_wildcard(started_cluster):
    node = started_cluster.instances["dummy"]
    table_name = f"test_partition_by_without_wildcard_{generate_random_string()}"
    bucket = started_cluster.minio_bucket

    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}"
    # An exception "Partition strategy wildcard can not be used without a '_partition_id' wildcard"
    # should not be thrown.
    node.query(
        f"""
CREATE TABLE {table_name} (a Int32, b Int32, c String) ENGINE = S3('{url}', format = 'Parquet')
PARTITION BY (b, c)
"""
    )


def test_object_tags(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]
    table_name_with_tags = f"test_object_tags_{uuid.uuid4()}"
    table_name_without_tags = f"test_object_no_tags_{uuid.uuid4()}"

    instance.query(f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name_with_tags}.tsv', auto, 'x UInt64') select 1 SETTINGS s3_truncate_on_insert=1")
    instance.query(f"insert into function s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name_without_tags}.tsv', auto, 'x UInt64') select 1 SETTINGS s3_truncate_on_insert=1")

    tags = Tags(for_object=True)
    tags["Database"] = "ClickHouse"
    tags["Team"] = "Core"
    tags["Ping"] = "Pong"

    started_cluster.minio_client.set_object_tags(bucket, f"{table_name_with_tags}.tsv", tags)
    read_tags = started_cluster.minio_client.get_object_tags(bucket, f"{table_name_with_tags}.tsv")

    assert read_tags == tags

    def read_without_s3_tags(file_or_glob, *args, **kwargs):
        return instance.query(f"select _file, _path, x from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file_or_glob}', auto, 'x UInt64')", *args, **kwargs)
    def read_s3_tags(file_or_glob, *args, **kwargs):
        return instance.query(f"select _tags, _file, _path, x from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{file_or_glob}', auto, 'x UInt64')", *args, **kwargs)
    def read_s3_tags_events(query_id):
        events = instance.query(f"""
            system flush logs;

            select ProfileEvents['DiskS3GetObjectTagging'] DiskS3GetObjectTagging, ProfileEvents['S3GetObjectTagging'] S3GetObjectTagging
            from system.query_log
            where query_id = '{query_id}'
            and type != 'QueryStart';
        """, parse=True)
        assert len(events) == 1
        return (events['DiskS3GetObjectTagging'][0], events['S3GetObjectTagging'][0])

    expected_with_tags = f"{{'Database':'ClickHouse','Ping':'Pong','Team':'Core'}}\t{table_name_with_tags}.tsv\troot/{table_name_with_tags}.tsv\t1\n"
    expected_without_tags = f"{table_name_with_tags}.tsv\troot/{table_name_with_tags}.tsv\t1\n"

    # ClickHouse has separate code path for handling globs
    for file in [f'{table_name_with_tags}.tsv', f'{table_name_with_tags}.*']:
        # ClickHouse has separate code path for handling s3_ignore_file_doesnt_exist=1
        for s3_ignore_file_doesnt_exist in [0, 1]:
            query_id = uuid.uuid4().hex
            assert read_s3_tags(file, query_id=query_id, settings={"s3_ignore_file_doesnt_exist": s3_ignore_file_doesnt_exist}) == expected_with_tags
            assert read_s3_tags_events(query_id) == (0, 1)

            query_id = uuid.uuid4().hex
            assert read_without_s3_tags(file, query_id=query_id) == expected_without_tags
            assert read_s3_tags_events(query_id) == (0, 0)

    # Make sure that we do not do GetObjectTagging if there are no tags (HeadObject containt number of tags, so we known this in advance)
    query_id = uuid.uuid4().hex
    expected_with_empty_tags = f"{{}}\t{table_name_without_tags}.tsv\troot/{table_name_without_tags}.tsv\t1\n"
    assert read_s3_tags(f'{table_name_without_tags}.tsv', query_id=query_id) == expected_with_empty_tags
    assert read_s3_tags_events(query_id) == (0, 0)

    # Just in case make sure that virtual columns not requested via 'SELECT *'
    # (it should be always like that, but, who knows what "workarounds" we can
    # have)
    query_id = uuid.uuid4().hex
    instance.query(f"select * from s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name_with_tags}.tsv', auto, 'x UInt64')", query_id=query_id)
    assert read_s3_tags_events(query_id) == (0, 0)


def test_file_pruning_with_hive_style_partitioning_2(started_cluster):
    node = started_cluster.instances["dummy"]
    table_name = f"test_pruning_with_hive_style_partitioning_{generate_random_string()}"
    bucket = started_cluster.minio_bucket
    minio = started_cluster.minio_client

    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}"
    node.query(
        f"""
    CREATE TABLE {table_name} (a Int32, b Int32, c String, d Int32) ENGINE = S3('{url}', format = 'Parquet', partition_strategy = 'hive')
    PARTITION BY (b, c)
    """
    )
    node.query(
        f"INSERT INTO {table_name} SELECT number, number % 5, toString(number % 2), number FROM numbers(20)",
        settings={"use_hive_partitioning": True},
    )

    objects = []
    for obj in list(
        minio.list_objects(
            started_cluster.minio_bucket,
            prefix=table_name,
            recursive=True,
        )
    ):
        objects.append(obj.object_name)

    objects.sort()
    assert len(objects) == 10

    prefixes = []
    for object in objects:
        assert object.endswith(".parquet")
        path = Path(object)
        prefixes.append(str(path.parent))

    assert len(prefixes) == 10
    assert prefixes == [
        f"{table_name}/b=0/c=0",
        f"{table_name}/b=0/c=1",
        f"{table_name}/b=1/c=0",
        f"{table_name}/b=1/c=1",
        f"{table_name}/b=2/c=0",
        f"{table_name}/b=2/c=1",
        f"{table_name}/b=3/c=0",
        f"{table_name}/b=3/c=1",
        f"{table_name}/b=4/c=0",
        f"{table_name}/b=4/c=1",
    ]

    def check_read_files(expected, query_id, current_node):
        current_node.query("SYSTEM FLUSH LOGS")
        assert expected == int(
            current_node.query(
                f"SELECT ProfileEvents['EngineFileLikeReadFiles'] FROM system.query_log WHERE query_id = '{query_id}' AND type='QueryFinish'"
            )
        )

    node_old = started_cluster.instances["dummy_old"]
    try:
        need_restart = CLICKHOUSE_CI_MIN_TESTED_VERSION not in node_old.query(
            "SELECT version()"
        )
    except Exception:
        need_restart = True
    if need_restart:
        node_old.restart_with_original_version(clear_data_dir=True)

    # Explicit credentials: this table is queried again after `restart_with_latest_version`, and a bare-URL S3
    # table would resolve the server's environment credentials, which are restricted for user queries by
    # default and would make it inaccessible after the restart. The old version has no way to enable the
    # override (the setting does not exist there), so use explicit keys instead.
    node_old.query(
        f"""
    CREATE TABLE {table_name}_1 (a Int32, d Int32) ENGINE = S3('{url}/**', 'minio', '{minio_secret_key}', 'Parquet')
    """
    )
    query_id = f"{table_name}_query_1"
    assert 5 == int(
        node_old.query(f"SELECT uniqExact(_path) FROM {table_name}_1 WHERE c == '0'", settings={"use_hive_partitioning": 1}, query_id=query_id)
    )
    check_read_files(5, query_id, node_old)

    node_old.restart_with_latest_version()
    query_id = f"{table_name}_query_2"
    assert 5 == int(
        node_old.query(f"SELECT uniqExact(_path) FROM {table_name}_1 WHERE c == '0'", settings={"use_hive_partitioning": 1}, query_id=query_id)
    )
    check_read_files(5, query_id, node_old)
    node_old.restart_clickhouse()


def test_schema_inference_cache_multi_path(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]
    s3_path_prefix = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/test_schema_infer_cache"
    query1 = "insert into table function s3('{}/{}', 'Parquet', '{}') settings s3_truncate_on_insert=1 values {}".format(
        s3_path_prefix,
        "test1.parquet",
        "column1 UInt32, column2 String",
        "(1, 'a'), (2, 'b')",
    )
    query2 = "insert into table function s3('{}/{}', 'Parquet', '{}') settings s3_truncate_on_insert=1 values {}".format(
        s3_path_prefix,
        "test2.parquet",
        "column1 String, column2 UInt32",
        "('a', 1), ('b', 2)",
    )

    run_query(instance, query1)
    run_query(instance, query2)

    # Sleep so files last modification time is in the past
    time.sleep(2)

    instance.query(f"DESCRIBE TABLE s3('{s3_path_prefix}/*')")

    assert "a\t1\nb\t2\n" == instance.query(
        f"SELECT * FROM s3('{s3_path_prefix}/test2.parquet')"
    )
    assert "1\ta\n2\tb\n" == instance.query(
        f"SELECT * FROM s3('{s3_path_prefix}/test1.parquet')"
    )

    instance.query(f"DESCRIBE TABLE url('{s3_path_prefix}/{{test1.parquet,test2.parquet}}')")

    assert "a\t1\nb\t2\n" == instance.query(
        f"SELECT * FROM url('{s3_path_prefix}/test2.parquet')"
    )
    assert "1\ta\n2\tb\n" == instance.query(
        f"SELECT * FROM url('{s3_path_prefix}/test1.parquet')"
    )


def test_schema_cache_key_includes_object_version(started_cluster):
    # The schema and row-count caches must not answer a read of one version of an object with an entry of another.
    instance = started_cluster.instances["dummy"]
    minio_client = started_cluster.minio_client
    bucket = "versioned"
    if not minio_client.bucket_exists(bucket):
        minio_client.make_bucket(bucket)
    minio_client.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    prefix = f"test_schema_cache_key_includes_object_version-{uuid.uuid4()}"
    host = f"{started_cluster.minio_host}:{started_cluster.minio_port}"
    auth = f"'minio', '{minio_secret_key}'"

    def s3(key, format, structure=None, version_id=None):
        url = f"http://{host}/{bucket}/{prefix}-{key}"
        if version_id is not None:
            url += f"?versionId={version_id}"
        structure = f", '{structure}'" if structure else ""
        return f"s3('{url}', {auth}, '{format}'{structure})"

    def put_version(key, format, structure, query):
        instance.query(f"INSERT INTO FUNCTION {s3(key, format, structure)} {query} SETTINGS s3_truncate_on_insert = 1")
        return minio_client.stat_object(bucket, f"{prefix}-{key}")

    # Versions of equal size, so that only the caches can tell them apart.
    old_count = put_version("count.csv", "CSV", "x UInt64", "SELECT 1 FROM numbers(200)")
    new_count = put_version("count.csv", "CSV", "x UInt64", "SELECT 100 FROM numbers(100)")
    old_schema = put_version("schema.csv", "CSVWithNames", "a UInt64", "SELECT number FROM numbers(1, 2)")
    new_schema = put_version("schema.csv", "CSVWithNames", "b UInt64", "SELECT number FROM numbers(3, 2)")
    assert old_count.size == new_count.size and old_schema.size == new_schema.size
    # An entry registered in the second the object was last modified is not used, which would hide a wrong hit.
    assert_eq_with_retry(instance, f"SELECT now() > toDateTime({int(new_schema.last_modified.timestamp())})", "1")

    for version_id, expected in [(old_count.version_id, "200\n"), (None, "100\n")]:
        assert expected == instance.query(f"SELECT count() FROM {s3('count.csv', 'CSV', 'x UInt64', version_id)}")

    for version_id, expected in [(None, "b\n3\n4\n"), (old_schema.version_id, "a\n1\n2\n")]:
        assert expected == instance.query(
            f"SELECT * FROM {s3('schema.csv', 'CSVWithNames', version_id=version_id)} FORMAT TSVWithNames"
        )


def test_gcs_decompressive_transcoding(started_cluster):
    """Mock at resolver:8084 omits Content-Length on HEAD and GET
    Without the fix, s3() would silently return 0 rows"""
    instance = started_cluster.instances["dummy"]

    result = instance.query(
        "SELECT count() FROM s3("
        "'http://resolver:8084/bucket/data.jsonl', NOSIGN, 'LineAsString', 'line String')"
    )
    assert result.strip() == "3"

    result = instance.query(
        "SELECT * FROM s3("
        "'http://resolver:8084/bucket/data.jsonl', NOSIGN, 'LineAsString', 'line String')"
    )
    assert result.strip() == '{"id":1}\n{"id":2}\n{"id":3}'


def test_query_condition_cache(started_cluster):
    instance = started_cluster.instances["dummy"]
    bucket = started_cluster.minio_bucket
    table_name = f"test_qcc_{generate_random_string()}"
    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}.parquet"

    instance.query(
        f"""
        CREATE TABLE {table_name} (id Int64, val String)
        ENGINE = S3('{url}', 'minio', '{minio_secret_key}', 'Parquet')
        SETTINGS output_format_parquet_row_group_size = 1
        """
    )

    instance.query(
        f"""
        INSERT INTO {table_name}
        SELECT number AS id, toString(number) AS val
        FROM numbers(1000)
        """
    )

    instance.query("SYSTEM DROP QUERY CONDITION CACHE")

    select_query = f"SELECT * FROM {table_name} WHERE id < 100 ORDER BY id"
    settings = {
        "use_query_condition_cache": 1,
    }

    query_id_first = f"qcc_s3_first_{generate_random_string()}"
    result_first = instance.query(select_query, query_id=query_id_first, settings=settings)

    instance.query("SYSTEM FLUSH LOGS")

    misses_first = int(
        instance.query(
            f"SELECT ProfileEvents['QueryConditionCacheMisses'] "
            f"FROM system.query_log "
            f"WHERE query_id = '{query_id_first}' AND type = 'QueryFinish'"
        )
    )
    hits_first = int(
        instance.query(
            f"SELECT ProfileEvents['QueryConditionCacheHits'] "
            f"FROM system.query_log "
            f"WHERE query_id = '{query_id_first}' AND type = 'QueryFinish'"
        )
    )
    assert misses_first > 0, f"Expected cache misses on first run, got {misses_first}"
    assert hits_first == 0, f"Expected no cache hits on first run, got {hits_first}"

    query_id_second = f"qcc_s3_second_{generate_random_string()}"
    result_second = instance.query(select_query, query_id=query_id_second, settings=settings)
    assert result_second == result_first

    instance.query("SYSTEM FLUSH LOGS")

    hits_second = int(
        instance.query(
            f"SELECT ProfileEvents['QueryConditionCacheHits'] "
            f"FROM system.query_log "
            f"WHERE query_id = '{query_id_second}' AND type = 'QueryFinish'"
        )
    )
    assert hits_second > 0, f"Expected cache hits on second run, got {hits_second}"

    instance.query("SYSTEM DROP QUERY CONDITION CACHE")

    query_id_after_drop = f"qcc_s3_after_drop_{generate_random_string()}"
    instance.query(select_query, query_id=query_id_after_drop, settings=settings)

    instance.query("SYSTEM FLUSH LOGS")

    misses_after_drop = int(
        instance.query(
            f"SELECT ProfileEvents['QueryConditionCacheMisses'] "
            f"FROM system.query_log "
            f"WHERE query_id = '{query_id_after_drop}' AND type = 'QueryFinish'"
        )
    )
    hits_after_drop = int(
        instance.query(
            f"SELECT ProfileEvents['QueryConditionCacheHits'] "
            f"FROM system.query_log "
            f"WHERE query_id = '{query_id_after_drop}' AND type = 'QueryFinish'"
        )
    )
    assert misses_after_drop > 0, f"Expected cache misses after drop, got {misses_after_drop}"
    assert hits_after_drop == 0, f"Expected no hits after drop, got {hits_after_drop}"

    instance.query(f"DROP TABLE {table_name}")


def test_query_condition_cache_overwrite_invalidation(started_cluster):
    # The Query Condition Cache keys object-storage entries by path plus the ETag content-version
    # token, so overwriting an object in place (same path, new content, new ETag) must miss the
    # cache and return the new rows instead of reusing stale row-group information.
    instance = started_cluster.instances["dummy"]
    bucket = started_cluster.minio_bucket
    table_name = f"test_qcc_overwrite_{generate_random_string()}"
    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{table_name}.parquet"

    instance.query(
        f"""
        CREATE TABLE {table_name} (id Int64, val String)
        ENGINE = S3('{url}', 'minio', '{minio_secret_key}', 'Parquet')
        SETTINGS output_format_parquet_row_group_size = 1
        """
    )

    # First version of the object: every matching row carries val = 'v1'.
    # Keep the row count small: with output_format_parquet_row_group_size = 1 each row is its own
    # row group, so numbers(200) still produces enough row groups for the WHERE id < 100 filter to
    # prune half of them (real cache misses and hits) while staying lighter than a single-write test
    # like test_query_condition_cache. This test writes twice (v1 then the v2 overwrite), so a large
    # count would make it the slowest, most memory-hungry test in the module and it would time out /
    # get OOM-killed when the flaky check runs the whole module 3x concurrently under ASan.
    instance.query(
        f"""
        INSERT INTO {table_name}
        SELECT number AS id, 'v1' AS val
        FROM numbers(200)
        """
    )

    instance.query("SYSTEM DROP QUERY CONDITION CACHE")

    select_query = f"SELECT DISTINCT val FROM {table_name} WHERE id < 100"
    settings = {
        "use_query_condition_cache": 1,
    }

    def profile_event(query_id, event):
        return int(
            instance.query(
                f"SELECT ProfileEvents['{event}'] "
                f"FROM system.query_log "
                f"WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
            )
        )

    # First read: populates the cache (miss), returns the v1 content.
    query_id_first = f"qcc_ow_first_{generate_random_string()}"
    result_first = instance.query(select_query, query_id=query_id_first, settings=settings)
    assert result_first.strip() == "v1", f"Expected v1 rows, got {result_first!r}"

    instance.query("SYSTEM FLUSH LOGS")
    misses_first = profile_event(query_id_first, "QueryConditionCacheMisses")
    assert misses_first > 0, f"Expected cache misses on first run, got {misses_first}"

    # Second read: served from the cache.
    query_id_second = f"qcc_ow_second_{generate_random_string()}"
    result_second = instance.query(select_query, query_id=query_id_second, settings=settings)
    assert result_second.strip() == "v1", f"Expected v1 rows, got {result_second!r}"

    instance.query("SYSTEM FLUSH LOGS")
    hits_second = profile_event(query_id_second, "QueryConditionCacheHits")
    assert hits_second > 0, f"Expected cache hits on second run, got {hits_second}"

    # Overwrite the same object in place with new content (same path, new ETag).
    instance.query(
        f"""
        INSERT INTO {table_name}
        SELECT number AS id, 'v2' AS val
        FROM numbers(200)
        """,
        settings={"s3_truncate_on_insert": 1},
    )

    # Third read: the ETag changed, so the cache must miss (no stale hit) and return the new rows.
    query_id_third = f"qcc_ow_third_{generate_random_string()}"
    result_third = instance.query(select_query, query_id=query_id_third, settings=settings)
    assert result_third.strip() == "v2", f"Expected new (v2) rows after overwrite, got {result_third!r}"

    instance.query("SYSTEM FLUSH LOGS")
    misses_third = profile_event(query_id_third, "QueryConditionCacheMisses")
    hits_third = profile_event(query_id_third, "QueryConditionCacheHits")
    assert misses_third > 0, f"Expected cache miss after overwrite, got {misses_third}"
    assert hits_third == 0, f"Expected no stale cache hit after overwrite, got {hits_third}"

    instance.query(f"DROP TABLE {table_name}")


def test_row_policy_over_csv(started_cluster):
    bucket = started_cluster.minio_bucket
    instance = started_cluster.instances["dummy"]
    filename = "test_row_policy_over_csv.csv"
    url = f"http://{started_cluster.minio_ip}:{MINIO_INTERNAL_PORT}/{bucket}/{filename}"

    run_query(
        instance,
        f"INSERT INTO TABLE FUNCTION s3('{url}', 'CSV', 'id UInt64, region String') "
        f"SELECT number, ['East', 'West'][number % 2 + 1] FROM numbers(6) "
        f"SETTINGS s3_truncate_on_insert=1",
    )
    run_query(
        instance,
        f"CREATE TABLE test_row_policy_csv (id UInt64, region String) ENGINE = S3('{url}', 'CSV')",
    )
    run_query(
        instance,
        "CREATE ROW POLICY test_row_policy_csv_p ON test_row_policy_csv "
        "USING region = 'East' TO ALL",
    )
    try:
        assert (
            run_query(instance, "SELECT id, region FROM test_row_policy_csv ORDER BY id")
            == "0\tEast\n2\tEast\n4\tEast\n"
        )
        assert (
            run_query(instance, "SELECT id FROM test_row_policy_csv ORDER BY id")
            == "0\n2\n4\n"
        )
        assert run_query(instance, "SELECT count() FROM test_row_policy_csv") == "3\n"
    finally:
        run_query(instance, "DROP ROW POLICY test_row_policy_csv_p ON test_row_policy_csv")
        run_query(instance, "DROP TABLE test_row_policy_csv")


def test_gcs_decompressive_transcoding_gz(started_cluster):
    """Same mock but with .log.gz extension. The server signals transcoding via
    x-goog-stored-content-encoding: gzip + no Content-Encoding + no Content-Length,
    so ClickHouse skips auto-decompression
    See https://github.com/ClickHouse/ClickHouse/issues/47980"""
    instance = started_cluster.instances["dummy"]

    result = instance.query(
        "SELECT count() FROM s3("
        "'http://resolver:8084/bucket/data.log.gz', NOSIGN, 'LineAsString', 'line String')"
    )
    assert result.strip() == "3"

    result = instance.query(
        "SELECT * FROM s3("
        "'http://resolver:8084/bucket/data.log.gz', NOSIGN, 'LineAsString', 'line String')"
    )
    assert result.strip() == '{"id":1}\n{"id":2}\n{"id":3}'

    # A cluster function does not fetch the metadata of an object before the read,
    # so the transcoding has to be found out when the object is read.
    for validate_etag in (0, 1):
        result = instance.query(
            "SELECT * FROM s3Cluster('cluster', "
            "'http://resolver:8084/bucket/data.log.gz', NOSIGN, 'LineAsString', 'line String') "
            f"ORDER BY line SETTINGS s3_validate_etag_on_read = {validate_etag}"
        )
        assert result.strip() == '{"id":1}\n{"id":2}\n{"id":3}'


def test_gcs_not_transcoded_content_encoding_present(started_cluster):
    """Negative case: x-goog-stored-content-encoding: gzip alone must not disable
    decompression. The mock keeps Content-Encoding: gzip and serves gzip bytes
    (still no Content-Length), so extension-based decompression must be applied."""
    instance = started_cluster.instances["dummy"]

    result = instance.query(
        "SELECT * FROM s3("
        "'http://resolver:8084/bucket/data_encoded.log.gz', NOSIGN, 'LineAsString', 'line String')"
    )
    assert result.strip() == '{"id":1}\n{"id":2}\n{"id":3}'


def test_gcs_decompressive_transcoding_keeps_file_compression(started_cluster):
    """Decompressive transcoding removes only the `Content-Encoding: gzip` layer:
    a bzip2 file stored with it is served as bzip2 bytes, which must still be
    decompressed, both by the file extension and by an explicit compression method."""
    instance = started_cluster.instances["dummy"]

    for compression in ("auto", "bz2"):
        result = instance.query(
            "SELECT * FROM s3("
            "'http://resolver:8084/bucket/data.log.bz2', NOSIGN, 'LineAsString', 'line String', "
            f"'{compression}')"
        )
        assert result.strip() == '{"id":1}\n{"id":2}\n{"id":3}'


def test_gcs_decompressive_transcoding_of_gzip_file(started_cluster):
    """A gzip file stored with `Content-Encoding: gzip` is served by GCS with only
    the outer layer removed, so the served gzip stream must still be decompressed.
    Also check schema inference: the transcoded object has no known size, which
    must not be taken for an empty file."""
    instance = started_cluster.instances["dummy"]

    result = instance.query(
        "SELECT * FROM s3("
        "'http://resolver:8084/bucket/data_double.log.gz', NOSIGN, 'LineAsString', 'line String')"
    )
    assert result.strip() == '{"id":1}\n{"id":2}\n{"id":3}'

    # The two bytes of the gzip magic number are in different buffers.
    result = instance.query(
        "SELECT * FROM s3("
        "'http://resolver:8084/bucket/data_double.log.gz', NOSIGN, 'LineAsString', 'line String') "
        "SETTINGS max_read_buffer_size_remote_fs = 1, max_read_buffer_size = 1"
    )
    assert result.strip() == '{"id":1}\n{"id":2}\n{"id":3}'

    result = instance.query(
        "SELECT id FROM s3("
        "'http://resolver:8084/bucket/data_infer.json.gz', NOSIGN, 'JSONEachRow') ORDER BY id"
    )
    assert result.strip() == "1\n2\n3"


def test_gcs_transcoding_marker_in_object_metadata(started_cluster):
    """An ordinary object with `Content-Length` and the user-defined metadata key used
    as the internal marker of transcoding is read with the compression of its name."""
    instance = started_cluster.instances["dummy"]

    result = instance.query(
        "SELECT * FROM s3("
        "'http://resolver:8084/bucket/data_forged.log.gz', NOSIGN, 'LineAsString', 'line String')"
    )
    assert result.strip() == '{"id":1}\n{"id":2}\n{"id":3}'


def test_hive_partition_key_named_headers_with_map_value(started_cluster):
    # The storage type, not the registered type, says who owns `_headers`: only `Web` object storage
    # serves it as a response-header `Map`, and a Hive key of that name can infer as `Map` too, so on
    # `s3` the path value must win. The key holds `{`, which is a glob in SQL, hence the direct put.
    instance = started_cluster.instances["dummy"]
    bucket = started_cluster.minio_bucket
    prefix = f"test_hive_headers_map_{generate_random_string()}"

    put_s3_file_content(
        started_cluster, bucket, f"{prefix}/_headers={{1:2}}/data.tsv", b"1\n"
    )

    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{prefix}/_headers=*/data.tsv"
    assert (
        run_query(
            instance,
            f"SELECT toTypeName(_headers), _headers FROM s3('{url}', 'TSV', 'x UInt64')",
            settings={"use_hive_partitioning": 1},
        )
        == "Map(Int64, Int64)\t{1:2}\n"
    )
