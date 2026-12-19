import io
import json
import logging
import os
import re
import shutil
import tempfile
import threading
import uuid
from datetime import datetime

import pyspark
import pytest
from pyspark.sql.functions import (
    monotonically_increasing_id,
    row_number,
)
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from pyspark.sql.window import Window

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import minio_access_key, minio_secret_key
from helpers.s3_tools import (
    prepare_s3_bucket,
    remove_directory,
    upload_directory,
)
from helpers.test_tools import TSV
from helpers.spark_tools import ResilientSparkSession, write_spark_log_config

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))


def get_spark(log_dir=None):
    builder = (
        pyspark.sql.SparkSession.builder.appName("test_storage_hudi")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config(
            "spark.sql.catalog.local", "org.apache.spark.sql.hudi.catalog.HoodieCatalog"
        )
        .config("spark.driver.memory", "20g")
        .master("local")
    )

    if log_dir:
        props_path = write_spark_log_config(log_dir)
        builder = builder.config(
            "spark.driver.extraJavaOptions",
            f"-Dlog4j2.configurationFile=file:{props_path}",
        )

    return builder.getOrCreate()


@pytest.fixture(scope="module")
def started_cluster():
    cluster = ClickHouseCluster(__file__, with_spark=True)
    try:
        cluster.add_instance(
            "node1",
            main_configs=["configs/config.d/named_collections.xml"],
            user_configs=["configs/users.d/users.xml"],
            with_minio=True,
        )

        logging.info("Starting cluster...")
        cluster.start()

        prepare_s3_bucket(cluster)
        logging.info("S3 bucket created")

        cluster.spark_session = ResilientSparkSession(
            lambda: get_spark(cluster.instances_dir)
        )

        yield cluster

    finally:
        cluster.shutdown()


def run_query(instance, query, stdin=None, settings=None):
    # type: (ClickHouseInstance, str, object, dict) -> str

    logging.info("Running query '{}'...".format(query))
    result = instance.query(query, stdin=stdin, settings=settings)
    logging.info("Query finished")

    return result


def write_hudi_from_df(spark, table_name, df, result_path, mode="overwrite"):
    if mode == "overwrite":
        hudi_write_mode = "insert_overwrite"
    else:
        hudi_write_mode = "upsert"

    df.write.mode(mode).option("compression", "none").option(
        "compression", "none"
    ).format("hudi").option("hoodie.table.name", table_name).option(
        "hoodie.datasource.write.partitionpath.field", "partitionpath"
    ).option(
        "hoodie.datasource.write.table.name", table_name
    ).option(
        "hoodie.datasource.write.operation", hudi_write_mode
    ).option(
        "hoodie.datasource.compaction.async.enable", "true"
    ).option(
        "hoodie.compact.inline", "false"
    ).option(
        "hoodie.compact.inline.max.delta.commits", "10"
    ).option(
        "hoodie.parquet.compression.codec", "snappy"
    ).option(
        "hoodie.hfile.compression.algorithm", "uncompressed"
    ).option(
        "hoodie.datasource.write.recordkey.field", "a"
    ).option(
        "hoodie.datasource.write.precombine.field", "a"
    ).save(
        result_path
    )


def write_hudi_from_file(spark, table_name, path, result_path):
    spark.conf.set("spark.sql.debug.maxToStringFields", 100000)
    df = spark.read.load(f"file://{path}")
    write_hudi_from_df(spark, table_name, df, result_path)


def generate_data(spark, start, end, append=1):
    a = spark.range(start, end, 1).toDF("a")
    b = spark.range(start + append, end + append, 1).toDF("b")
    b = b.withColumn("b", b["b"].cast(StringType()))

    a = a.withColumn(
        "row_index", row_number().over(Window.orderBy(monotonically_increasing_id()))
    )
    b = b.withColumn(
        "row_index", row_number().over(Window.orderBy(monotonically_increasing_id()))
    )

    df = a.join(b, on=["row_index"]).drop("row_index")
    return df


def create_hudi_table(node, table_name):
    node.query(
        f"""
        DROP TABLE IF EXISTS {table_name};
        CREATE TABLE {table_name}
        ENGINE=Hudi(s3, filename = '{table_name}/')"""
    )


def create_initial_data_file(
    cluster, node, query, table_name, compression_method="none"
):
    node.query(
        f"""
        INSERT INTO TABLE FUNCTION
            file('{table_name}.parquet')
        SETTINGS
            output_format_parquet_compression_method='{compression_method}',
            engine_file_truncate_on_insert=1 {query}
        FORMAT Parquet"""
    )
    user_files_path = os.path.join(
        SCRIPT_DIR, f"{cluster.instances_dir_name}/node1/database/user_files"
    )
    result_path = f"{user_files_path}/{table_name}.parquet"
    return result_path


def test_single_hudi_file(started_cluster):
    instance = started_cluster.instances["node1"]
    spark = started_cluster.spark_session
    minio_client = started_cluster.minio_client
    bucket = started_cluster.minio_bucket
    TABLE_NAME = f"test_single_hudi_file_{uuid.uuid4().hex[:8]}"

    inserted_data = "SELECT number as a, toString(number) as b FROM numbers(100)"
    parquet_data_path = create_initial_data_file(
        started_cluster, instance, inserted_data, TABLE_NAME
    )

    write_hudi_from_file(spark, TABLE_NAME, parquet_data_path, f"/{TABLE_NAME}")
    files = upload_directory(minio_client, bucket, f"/{TABLE_NAME}", "")
    assert len(files) == 1
    assert files[0].endswith(".parquet")
    create_hudi_table(instance, TABLE_NAME)
    assert instance.query(f"SELECT a, b FROM {TABLE_NAME}") == instance.query(
        inserted_data
    )

    shutil.rmtree(f"/{TABLE_NAME}")
    remove_directory(minio_client, bucket, TABLE_NAME)


def test_multiple_hudi_files(started_cluster):
    instance = started_cluster.instances["node1"]
    spark = started_cluster.spark_session
    minio_client = started_cluster.minio_client
    bucket = started_cluster.minio_bucket
    TABLE_NAME = f"test_multiple_hudi_files_{uuid.uuid4().hex[:8]}"

    write_hudi_from_df(
        spark, TABLE_NAME, generate_data(spark, 0, 100), f"/{TABLE_NAME}"
    )
    files = upload_directory(minio_client, bucket, f"/{TABLE_NAME}", "")
    assert len(files) == 1

    create_hudi_table(instance, TABLE_NAME)
    assert int(instance.query(f"SELECT count() FROM {TABLE_NAME}")) == 100

    write_hudi_from_df(
        spark,
        TABLE_NAME,
        generate_data(spark, 100, 200),
        f"/{TABLE_NAME}",
        mode="append",
    )
    files = upload_directory(minio_client, bucket, f"/{TABLE_NAME}", "")
    assert len(files) == 2

    assert int(instance.query(f"SELECT count() FROM {TABLE_NAME}")) == 200
    assert instance.query(
        f"SELECT a, b FROM {TABLE_NAME} ORDER BY 1"
    ) == instance.query("SELECT number, toString(number + 1) FROM numbers(200)")

    write_hudi_from_df(
        spark,
        TABLE_NAME,
        generate_data(spark, 100, 300),
        f"/{TABLE_NAME}",
        mode="append",
    )
    files = upload_directory(minio_client, bucket, f"/{TABLE_NAME}", "")
    assert len(files) == 3

    assert int(instance.query(f"SELECT count() FROM {TABLE_NAME}")) == 300
    assert instance.query(
        f"SELECT a, b FROM {TABLE_NAME} ORDER BY 1"
    ) == instance.query("SELECT number, toString(number + 1) FROM numbers(300)")

    assert int(instance.query(f"SELECT b FROM {TABLE_NAME} WHERE a = 100")) == 101
    write_hudi_from_df(
        spark,
        TABLE_NAME,
        generate_data(spark, 100, 101, append=0),
        f"/{TABLE_NAME}",
        mode="append",
    )
    files = upload_directory(minio_client, bucket, f"/{TABLE_NAME}", "")

    assert int(instance.query(f"SELECT count() FROM {TABLE_NAME}")) == 300
    assert int(instance.query(f"SELECT b FROM {TABLE_NAME} WHERE a = 100")) == 100

    write_hudi_from_df(
        spark,
        TABLE_NAME,
        generate_data(spark, 100, 1000000, append=0),
        f"/{TABLE_NAME}",
        mode="append",
    )
    files = upload_directory(minio_client, bucket, f"/{TABLE_NAME}", "")
    assert int(instance.query(f"SELECT count() FROM {TABLE_NAME}")) == 1000000

    shutil.rmtree(f"/{TABLE_NAME}")
    remove_directory(minio_client, bucket, TABLE_NAME)


def test_types(started_cluster):
    instance = started_cluster.instances["node1"]
    spark = started_cluster.spark_session
    minio_client = started_cluster.minio_client
    bucket = started_cluster.minio_bucket
    TABLE_NAME = f"test_types_{uuid.uuid4().hex[:8]}"

    data = [
        (
            123,
            "string",
            datetime.strptime("2000-01-01", "%Y-%m-%d"),
            ["str1", "str2"],
            True,
        )
    ]
    schema = StructType(
        [
            StructField("a", IntegerType()),
            StructField("b", StringType()),
            StructField("c", DateType()),
            StructField("d", ArrayType(StringType())),
            StructField("e", BooleanType()),
        ]
    )
    df = spark.createDataFrame(data=data, schema=schema)
    df.printSchema()
    write_hudi_from_df(spark, TABLE_NAME, df, f"/{TABLE_NAME}", mode="overwrite")

    upload_directory(minio_client, bucket, f"/{TABLE_NAME}", "")

    create_hudi_table(instance, TABLE_NAME)
    assert int(instance.query(f"SELECT count() FROM {TABLE_NAME}")) == 1
    assert (
        instance.query(f"SELECT a, b, c, d, e FROM {TABLE_NAME}").strip()
        == "123\tstring\t2000-01-01\t['str1','str2']\ttrue"
    )

    table_function = f"hudi(s3, filename='{TABLE_NAME}/')"
    assert (
        instance.query(f"SELECT a, b, c, d, e FROM {table_function}").strip()
        == "123\tstring\t2000-01-01\t['str1','str2']\ttrue"
    )

    assert instance.query(f"DESCRIBE {table_function} FORMAT TSV") == TSV(
        [
            ["_hoodie_commit_time", "Nullable(String)"],
            ["_hoodie_commit_seqno", "Nullable(String)"],
            ["_hoodie_record_key", "Nullable(String)"],
            ["_hoodie_partition_path", "Nullable(String)"],
            ["_hoodie_file_name", "Nullable(String)"],
            ["a", "Nullable(Int32)"],
            ["b", "Nullable(String)"],
            ["c", "Nullable(Date32)"],
            ["d", "Array(String)"],
            ["e", "Nullable(Bool)"],
        ]
    )

    shutil.rmtree(f"/{TABLE_NAME}")
    remove_directory(minio_client, bucket, TABLE_NAME)


def write_hudi_table(
    spark,
    path,
    rows,
    operation,
    table_version,
    partitioned,
    extra_options={},
    schema=None,
):
    schema = schema or (
        "id long, p string, v long, ts long"
        if partitioned
        else "id long, v long, ts long"
    )
    options = {
        "hoodie.table.name": os.path.basename(path),
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.recordkey.field": "id",
        "hoodie.datasource.write.precombine.field": "ts",
        "hoodie.datasource.write.operation": operation,
        "hoodie.write.table.version": str(table_version),
        "hoodie.metadata.enable": "false",
        "hoodie.datasource.write.partitionpath.field": "p" if partitioned else "",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen."
        + ("SimpleKeyGenerator" if partitioned else "NonpartitionedKeyGenerator"),
        **extra_options,
    }
    mode = "append" if os.path.exists(os.path.join(path, ".hoodie")) else "overwrite"
    spark.createDataFrame(rows, schema).write.format("hudi").options(**options).mode(
        mode
    ).save(path)


def upload_hudi_table(minio_client, bucket, path, prefix):
    # Unlike `upload_directory`, uploads the `.hoodie` timeline too.
    for root, _, files in os.walk(path):
        for name in files:
            if not name.endswith(".crc"):
                file = os.path.join(root, name)
                minio_client.fput_object(
                    bucket, prefix + os.path.relpath(file, path), file
                )


def put_object(minio_client, bucket, key, data):
    minio_client.put_object(bucket, key, io.BytesIO(data), len(data))


def put_hudi_properties(minio_client, bucket, path, prefix, line, new_line):
    with open(os.path.join(path, ".hoodie", "hoodie.properties")) as f:
        lines = f.read().splitlines()
    assert line in lines
    content = "".join((new_line if l == line else l) + "\n" for l in lines)
    put_object(
        minio_client, bucket, prefix + ".hoodie/hoodie.properties", content.encode()
    )


def completed_replace_commits(path, table_version):
    if table_version == 6:
        directory, pattern = ".hoodie", r"\d+\.replacecommit"
    else:
        directory, pattern = ".hoodie/timeline", r"\d+_\d+\.replacecommit"
    names = os.listdir(os.path.join(path, directory))
    return [name for name in names if re.fullmatch(pattern, name)]


def timeline_instants(path, table_version):
    # {requested time: action} of the completed instants of the active timeline, and
    # the requested times of the instants that did not complete.
    if table_version == 6:
        directory, pattern = ".hoodie", r"(\d+)\.(\w+)"
    else:
        directory, pattern = ".hoodie/timeline", r"(\d+)_\d+\.(\w+)"
    completed = {}
    started = set()
    for name in os.listdir(os.path.join(path, directory)):
        match = re.fullmatch(pattern, name)
        if match and match.group(2) != "inflight":
            completed[match.group(1)] = match.group(2)
        match = re.fullmatch(r"(\d+)\.(?:\w+\.requested|\w+\.inflight|inflight)", name)
        if match:
            started.add(match.group(1))
    return completed, started - completed.keys()


def create_savepoint(spark, path, table_version, instant):
    jvm = spark._jvm
    properties = jvm.java.util.Properties()
    properties.setProperty("hoodie.table.name", os.path.basename(path))
    properties.setProperty("hoodie.write.table.version", str(table_version))
    properties.setProperty("hoodie.metadata.enable", "false")
    config = (
        jvm.org.apache.hudi.config.HoodieWriteConfig.newBuilder()
        .withPath(path)
        .withProperties(properties)
        .build()
    )
    context = jvm.org.apache.hudi.client.common.HoodieSparkEngineContext(spark._jsc)
    client = jvm.org.apache.hudi.client.SparkRDDWriteClient(context, config)
    try:
        client.savepoint(instant, "test", "test")
    finally:
        client.close()


def parquet_files(path):
    return {
        os.path.relpath(os.path.join(root, name), path)
        for root, _, files in os.walk(path)
        for name in files
        if name.endswith(".parquet")
    }


def partition_file_ids(path, partition):
    return {
        name.split("_")[0]
        for name in os.listdir(os.path.join(path, partition))
        if name.endswith(".parquet")
    }


def assert_rows(instance, source, columns, expected):
    result = instance.query(f"SELECT {columns} FROM {source} ORDER BY id")
    assert result == "".join("\t".join(map(str, row)) + "\n" for row in expected)
    assert int(instance.query(f"SELECT count() FROM {source}")) == len(expected)


def assert_columns(instance, source, columns):
    """The meta fields of Hudi, then `columns` as (name, type) pairs."""
    meta_fields = [
        "commit_time",
        "commit_seqno",
        "record_key",
        "partition_path",
        "file_name",
    ]
    described = instance.query(
        f"DESCRIBE {source} SETTINGS describe_compact_output = 1"
    )
    assert described == TSV(
        [[f"_hoodie_{field}", "Nullable(String)"] for field in meta_fields]
        + [list(column) for column in columns]
    )


@pytest.mark.parametrize("table_version", [6, 9])
def test_column_added_by_a_later_write(started_cluster, table_version):
    """The second write adds the column `c1` in a second file group, so the base
    file of the first write does not have it. `hudi` returns this column."""
    instance = started_cluster.instances["node1"]
    spark = started_cluster.spark_session
    minio_client = started_cluster.minio_client
    bucket = started_cluster.minio_bucket
    name = f"test_column_added_{table_version}_{uuid.uuid4().hex[:8]}"
    tmp_dir = tempfile.mkdtemp()
    try:
        path = os.path.join(tmp_dir, name)
        prefix = f"{name}/"
        source = f"hudi(s3, filename='{prefix}')"
        two_file_groups = {"hoodie.parquet.small.file.limit": "0"}
        write_hudi_table(
            spark,
            path,
            [(1, 10, 1), (2, 20, 1)],
            "insert",
            table_version,
            False,
            two_file_groups,
        )
        write_hudi_table(
            spark,
            path,
            [(3, 30, 2, "three"), (4, 40, 2, "four")],
            "insert",
            table_version,
            False,
            two_file_groups,
            "id long, v long, ts long, c1 string",
        )
        assert len(parquet_files(path)) == 2
        upload_hudi_table(minio_client, bucket, path, prefix)
        assert_columns(
            instance,
            source,
            [
                ("id", "Nullable(Int64)"),
                ("v", "Nullable(Int64)"),
                ("ts", "Nullable(Int64)"),
                ("c1", "Nullable(String)"),
            ],
        )
        assert_rows(
            instance,
            source,
            "id, v, c1",
            [(1, 10, "\\N"), (2, 20, "\\N"), (3, 30, "three"), (4, 40, "four")],
        )
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        remove_directory(minio_client, bucket, name)


@pytest.mark.parametrize("table_version", [6, 9])
def test_replaced_file_groups(started_cluster, table_version):
    """A completed `replacecommit` (insert_overwrite, insert_overwrite_table,
    clustering) removes file groups whose files stay on storage until the cleaner
    runs. ClickHouse must not read them."""
    instance = started_cluster.instances["node1"]
    spark = started_cluster.spark_session
    minio_client = started_cluster.minio_client
    bucket = started_cluster.minio_bucket
    name = f"test_replaced_file_groups_{table_version}_{uuid.uuid4().hex[:8]}"
    root_bucket = f"hudi-root-{uuid.uuid4().hex[:8]}"
    table = f"{name}_engine"
    tmp_dir = tempfile.mkdtemp()

    try:
        # A: a non-partitioned table.
        path = os.path.join(tmp_dir, name)
        prefix = f"{name}/"
        source = f"hudi(s3, filename='{prefix}')"
        write_hudi_table(
            spark,
            path,
            [(i, i * 7, 1) for i in range(30)],
            "insert",
            table_version,
            False,
        )
        with open(os.path.join(path, ".hoodie", "hoodie.properties")) as f:
            properties = f.read().splitlines()
        assert f"hoodie.table.version={table_version}" in properties
        layout = 1 if table_version == 6 else 2
        assert f"hoodie.timeline.layout.version={layout}" in properties
        upload_hudi_table(minio_client, bucket, path, prefix)
        assert_rows(instance, source, "id, v", [(i, i * 7) for i in range(30)])

        # A custom timeline path of a layout 2 table is refused, even without any
        # replacecommit. Layout 1 tables have their timeline in `.hoodie` regardless.
        put_hudi_properties(
            minio_client,
            bucket,
            path,
            prefix,
            "hoodie.timeline.path=timeline",
            "hoodie.timeline.path=../outside_timeline",
        )
        if table_version == 9:
            error = instance.query_and_get_error(f"SELECT count() FROM {source}")
            assert "NOT_IMPLEMENTED" in error
        else:
            assert_rows(instance, source, "id, v", [(i, i * 7) for i in range(30)])
        upload_hudi_table(minio_client, bucket, path, prefix)

        files = parquet_files(path)
        write_hudi_table(
            spark,
            path,
            [(i, i * 100, 2) for i in range(5)],
            "insert_overwrite_table",
            table_version,
            False,
        )
        assert len(completed_replace_commits(path, table_version)) == 1
        assert files <= parquet_files(path)
        upload_hudi_table(minio_client, bucket, path, prefix)
        assert_rows(instance, source, "id, v", [(i, i * 100) for i in range(5)])

        if table_version == 9:
            # D: the same table at the root of a bucket.
            minio_client.make_bucket(root_bucket)
            upload_hudi_table(minio_client, root_bucket, path, "")
            assert_rows(
                instance,
                f"hudi('http://minio1:9001/{root_bucket}/', '{minio_access_key}', '{minio_secret_key}')",
                "id, v",
                [(i, i * 100) for i in range(5)],
            )

        write_hudi_table(
            spark,
            path,
            [(i, i * 7, 3) for i in range(5, 10)],
            "insert",
            table_version,
            False,
        )
        upload_hudi_table(minio_client, bucket, path, prefix)
        expected = [(i, i * 100) for i in range(5)] + [(i, i * 7) for i in range(5, 10)]
        assert_rows(instance, source, "id, v", expected)

        files = parquet_files(path)
        write_hudi_table(
            spark,
            path,
            [(i, i * 7, 4) for i in range(10, 15)],
            "insert",
            table_version,
            False,
            {
                "hoodie.clustering.inline": "true",
                "hoodie.clustering.inline.max.commits": "1",
            },
        )
        assert len(completed_replace_commits(path, table_version)) == 2
        assert files <= parquet_files(path)
        upload_hudi_table(minio_client, bucket, path, prefix)
        expected += [(i, i * 7) for i in range(10, 15)]
        assert_rows(instance, source, "id, v", expected)

        # B: a partitioned table, insert_overwrite of one partition, then of the table.
        path = os.path.join(tmp_dir, f"{name}_partitioned")
        prefix = f"{name}_partitioned/"
        source = f"hudi(s3, filename='{prefix}')"
        rows = [(i, "x/a" if i < 15 else "y/a", i * 7, 1) for i in range(30)]
        write_hudi_table(
            spark,
            path,
            rows,
            "insert",
            table_version,
            True,
            {
                "hoodie.copyonwrite.insert.auto.split": "false",
                "hoodie.copyonwrite.insert.split.size": "5",
            },
        )
        assert os.path.isdir(os.path.join(path, "x", "a"))
        assert os.path.isdir(os.path.join(path, "y", "a"))
        assert len(partition_file_ids(path, "x/a")) >= 2
        assert len(partition_file_ids(path, "y/a")) >= 2
        files = parquet_files(path)
        write_hudi_table(
            spark,
            path,
            [(i, "x/a", i * 100, 2) for i in range(5)],
            "insert_overwrite",
            table_version,
            True,
        )
        assert len(completed_replace_commits(path, table_version)) == 1
        assert files <= parquet_files(path)
        upload_hudi_table(minio_client, bucket, path, prefix)
        expected = [(i, "x/a", i * 100) for i in range(5)] + [
            (i, "y/a", i * 7) for i in range(15, 30)
        ]
        assert_rows(instance, source, "id, p, v", expected)

        # F: an instant that completes after the timeline was listed is not applied by that query.
        instance.query(f"CREATE TABLE {table} ENGINE = Hudi(s3, filename='{prefix}')")
        timeline = ".hoodie" if table_version == 6 else ".hoodie/timeline"
        instant = f"{prefix}{timeline}/99991231235959998.replacecommit"
        late = '{"partitionToReplaceFileIds": {"y/a": [%s]}}' % ", ".join(
            f'"{file_id}"' for file_id in sorted(partition_file_ids(path, "y/a"))
        )
        failpoint = "hudi_pause_after_listing_timeline"
        result = []
        errors = []

        def select():
            try:
                result.append(
                    instance.query(f"SELECT id, p, v FROM {table} ORDER BY id")
                )
            except BaseException as e:  # noqa: BLE001
                errors.append(e)

        instance.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        thread = threading.Thread(target=select)
        thread.start()
        try:
            instance.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)
            put_object(minio_client, bucket, instant, late.encode())
            instance.query(f"SYSTEM NOTIFY FAILPOINT {failpoint}")
        finally:
            instance.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
            thread.join()
        if errors:
            raise errors[0]
        assert result == ["".join("\t".join(map(str, row)) + "\n" for row in expected)]
        assert_rows(
            instance, table, "id, p, v", [(i, "x/a", i * 100) for i in range(5)]
        )
        minio_client.remove_object(bucket, instant)
        assert_rows(instance, table, "id, p, v", expected)

        # insert_overwrite_table replaces the file groups of every partition.
        files = parquet_files(path)
        write_hudi_table(
            spark,
            path,
            [(i, "x/a", i * 1000, 3) for i in range(5)],
            "insert_overwrite_table",
            table_version,
            True,
        )
        assert len(completed_replace_commits(path, table_version)) == 2
        assert files <= parquet_files(path)
        upload_hudi_table(minio_client, bucket, path, prefix)
        expected = [(i, "x/a", i * 1000) for i in range(5)]
        assert_rows(instance, source, "id, p, v", expected)

        if table_version == 9:
            # C: instants that must not change the result of a layout 2 table: an empty
            # one, and one in the directory of the layout 1 timeline.
            put_object(
                minio_client,
                bucket,
                prefix
                + ".hoodie/timeline/99991231235959999_99991231235959999.replacecommit",
                b"",
            )
            assert_rows(instance, source, "id, p, v", expected)

            data_files = sorted(
                file
                for file in os.listdir(os.path.join(path, "x", "a"))
                if file.endswith(".parquet")
            )
            file_ids = sorted({file.split("_")[0] for file in data_files})
            replaced = '{"partitionToReplaceFileIds": {"x/a": [%s]}}' % ", ".join(
                f'"{file_id}"' for file_id in file_ids
            )
            put_object(
                minio_client,
                bucket,
                prefix + ".hoodie/99991231235959999.replacecommit",
                replaced.encode(),
            )
            assert_rows(instance, source, "id, p, v", expected)

            # The archived timeline of a layout 2 table is stored as Parquet.
            with open(os.path.join(path, "x", "a", data_files[0]), "rb") as f:
                put_object(
                    minio_client,
                    bucket,
                    prefix
                    + ".hoodie/timeline/history/00000000000000001_00000000000000002_0.parquet",
                    f.read(),
                )
            assert_rows(instance, source, "id, p, v", expected)

            # Java properties keep trailing whitespace and decode escapes.
            for new_line, accepted in [
                ("hoodie.timeline.path=custom_timeline", False),
                ("hoodie.timeline.path=timeline ", False),
                ("hoodie.timeline.path = timeline", True),
                ("hoodie.timeline.path=time\\u006Cine", True),
            ]:
                put_hudi_properties(
                    minio_client,
                    bucket,
                    path,
                    prefix,
                    "hoodie.timeline.path=timeline",
                    new_line,
                )
                if accepted:
                    assert_rows(instance, source, "id, p, v", expected)
                else:
                    error = instance.query_and_get_error(
                        f"SELECT count() FROM {source}"
                    )
                    assert "NOT_IMPLEMENTED" in error

            put_hudi_properties(
                minio_client,
                bucket,
                path,
                prefix,
                "hoodie.timeline.layout.version=2",
                "hoodie.timeline.layout.version=3",
            )
            error = instance.query_and_get_error(f"SELECT count() FROM {source}")
            assert "NOT_IMPLEMENTED" in error

            minio_client.remove_object(bucket, prefix + ".hoodie/hoodie.properties")
            minio_client.fput_object(
                bucket,
                prefix + ".hoodie/hoodie.properties.backup",
                os.path.join(path, ".hoodie", "hoodie.properties"),
            )
            assert_rows(instance, source, "id, p, v", expected)
    finally:
        instance.query(f"DROP TABLE IF EXISTS {table} SYNC")
        shutil.rmtree(tmp_dir, ignore_errors=True)
        remove_directory(minio_client, bucket, name)
        remove_directory(minio_client, bucket, f"{name}_partitioned")
        if minio_client.bucket_exists(root_bucket):
            for obj in minio_client.list_objects(root_bucket, recursive=True):
                minio_client.remove_object(root_bucket, obj.object_name)
            minio_client.remove_bucket(root_bucket)


LOG_FILE_PATTERN = r"\.([^._]+)_([^.]*)\.log\.\d+(_\d+-\d+-\d+)?"


def log_files(path):
    return {
        os.path.relpath(os.path.join(root, name), path)
        for root, _, files in os.walk(path)
        if not os.path.relpath(root, path).startswith(".hoodie")
        for name in files
        if re.fullmatch(LOG_FILE_PATTERN, name)
    }


def history_snapshot(history):
    """The version and the files of the latest snapshot of a timeline history."""
    with open(os.path.join(history, "_version_")) as f:
        version = int(f.read())
    with open(os.path.join(history, f"manifest_{version}")) as f:
        return version, {entry["fileName"] for entry in json.load(f)["files"]}


@pytest.mark.parametrize("table_version", [6, 9])
def test_merge_on_read_log_files(started_cluster, table_version):
    """Log files of a Merge-on-Read table are not read, so a table whose latest
    file slices have log files must be refused instead of returning stale rows."""
    instance = started_cluster.instances["node1"]
    spark = started_cluster.spark_session
    minio_client = started_cluster.minio_client
    bucket = started_cluster.minio_bucket
    name = f"test_merge_on_read_log_files_{table_version}_{uuid.uuid4().hex[:8]}"
    tmp_dir = tempfile.mkdtemp()
    mor = {
        "hoodie.datasource.write.table.type": "MERGE_ON_READ",
        "hoodie.compact.inline": "false",
        "hoodie.clean.automatic": "false",
    }

    def assert_refused(source):
        error = instance.query_and_get_error(f"SELECT id, v FROM {source}")
        assert "NOT_IMPLEMENTED" in error and ".log." in error

    try:
        path = os.path.join(tmp_dir, name)
        prefix = f"{name}/"
        source = f"hudi(s3, filename='{prefix}')"
        expected = {i: i * 7 for i in range(30)}

        def write(ids, ts, operation="upsert", extra_options={}):
            rows = [(i, "a" if i % 2 == 0 else "b", expected[i], ts) for i in ids]
            write_hudi_table(
                spark,
                path,
                rows,
                operation,
                table_version,
                True,
                {**mor, **extra_options},
            )

        def check():
            assert_rows(instance, source, "id, v", sorted(expected.items()))

        # A: inserts go to base files.
        write(range(30), 1, "insert")
        assert not log_files(path)
        upload_hudi_table(minio_client, bucket, path, prefix)
        check()

        # B: updates go to log files.
        for i in range(5):
            expected[i] = 999000 + i
        write(range(5), 2)
        logs = log_files(path)
        assert logs
        upload_hudi_table(minio_client, bucket, path, prefix)
        assert_refused(source)

        # C: after a compaction the log files left on storage are not in the latest file slices.
        expected[5] = 999005
        write(
            [5],
            3,
            extra_options={
                "hoodie.compact.inline": "true",
                "hoodie.compact.inline.max.delta.commits": "1",
            },
        )
        timeline = ".hoodie" if table_version == 6 else ".hoodie/timeline"
        commit_pattern = (
            r"(\d+)\.commit" if table_version == 6 else r"(\d+)_\d+\.commit"
        )
        timeline_files = os.listdir(os.path.join(path, timeline))
        compactions = [
            int(m.group(1))
            for m in (re.fullmatch(commit_pattern, n) for n in timeline_files)
            if m
        ]
        assert compactions
        assert logs <= log_files(path)
        upload_hudi_table(minio_client, bucket, path, prefix)
        check()

        if table_version == 9:
            # C1: a log belongs to the file slice by the completion time of its delta commit.
            requested = {
                re.fullmatch(LOG_FILE_PATTERN, os.path.basename(log)).group(2)
                for log in logs
            }
            assert len(requested) == 1
            requested = requested.pop()
            delta_commit = next(
                n
                for n in timeline_files
                if re.fullmatch(rf"{requested}_\d+\.deltacommit", n)
            )
            delta_commit_file = os.path.join(path, timeline, delta_commit)
            delta_commit_key = f"{prefix}{timeline}/{delta_commit}"
            late_key = f"{prefix}{timeline}/{delta_commit.split('_')[0]}_{max(compactions) + 1}.deltacommit"
            minio_client.fput_object(bucket, late_key, delta_commit_file)
            minio_client.remove_object(bucket, delta_commit_key)
            assert_refused(source)
            minio_client.remove_object(bucket, late_key)
            minio_client.fput_object(bucket, delta_commit_key, delta_commit_file)
            check()

            # C3: the completion time of a delta commit that is not on the active timeline is unknown.
            minio_client.remove_object(bucket, delta_commit_key)
            assert_refused(source)
            minio_client.fput_object(bucket, delta_commit_key, delta_commit_file)
            check()

        # C4: the meaning of the instant in a log file name depends on the timeline layout.
        assert not os.path.exists(
            os.path.join(path, ".hoodie", "hoodie.properties.backup")
        )
        minio_client.remove_object(bucket, f"{prefix}.hoodie/hoodie.properties")
        assert_refused(source)
        upload_hudi_table(minio_client, bucket, path, prefix)
        check()

        # C2: a file group without a base file.
        file_ids = {
            re.fullmatch(LOG_FILE_PATTERN, os.path.basename(log)).group(1)
            for log in logs
            if log.startswith("a/")
        }
        assert file_ids
        for file in parquet_files(path):
            if file.startswith("a/") and file[2:].split("_")[0] in file_ids:
                minio_client.remove_object(bucket, prefix + file)
        assert_refused(source)
        upload_hudi_table(minio_client, bucket, path, prefix)
        check()

        if table_version == 9:
            # G: the completion time of an archived delta commit is read from the timeline history.
            archive = {
                "hoodie.compact.inline": "true",
                "hoodie.compact.inline.max.delta.commits": "1",
                "hoodie.keep.min.commits": "2",
                "hoodie.keep.max.commits": "3",
                "hoodie.cleaner.commits.retained": "1",
                "hoodie.timeline.compaction.batch.size": "2",
            }
            history = os.path.join(path, timeline, "history")

            def history_compacted():
                return os.path.exists(os.path.join(history, "_version_")) and any(
                    not n.endswith("_0.parquet") for n in history_snapshot(history)[1]
                )

            for i in range(8, 18):
                if (
                    not os.path.exists(os.path.join(path, timeline, delta_commit))
                    and history_compacted()
                ):
                    break
                expected[i] = 999000 + i
                write([i], 6 + i, extra_options=archive)
            assert not os.path.exists(os.path.join(path, timeline, delta_commit))
            assert history_compacted()
            version, snapshot = history_snapshot(history)
            superseded = {
                n
                for n in os.listdir(history)
                if re.fullmatch(r"\d+_\d+_\d+\.parquet", n) and n not in snapshot
            }
            assert superseded
            assert logs <= log_files(path)
            remove_directory(minio_client, bucket, f"{name}/{timeline}")
            upload_hudi_table(minio_client, bucket, path, prefix)
            check()

            # G1: only the files of the snapshot named by `_version_` are read.
            history_key = f"{prefix}{timeline}/history"
            uncommitted = f"{requested}_{requested}_0.parquet"
            assert uncommitted not in snapshot
            uncommitted_manifest = {"files": [{"fileName": uncommitted, "fileLen": 3}]}
            put_object(minio_client, bucket, f"{history_key}/{uncommitted}", b"bad")
            put_object(
                minio_client,
                bucket,
                f"{history_key}/manifest_{version + 1}",
                json.dumps(uncommitted_manifest).encode(),
            )
            check()
            minio_client.remove_object(bucket, f"{history_key}/{uncommitted}")
            minio_client.remove_object(bucket, f"{history_key}/manifest_{version + 1}")
            # G2: without `_version_` the newest manifest is the snapshot.
            minio_client.remove_object(bucket, f"{history_key}/_version_")
            check()
            upload_hudi_table(minio_client, bucket, path, prefix)

            # G3: `_version_` removed after the listing, as while Hudi rewrites it.
            failpoint = "hudi_pause_after_listing_timeline"
            result = []
            errors = []

            def select():
                try:
                    result.append(
                        instance.query(f"SELECT id, v FROM {source} ORDER BY id")
                    )
                except BaseException as e:  # noqa: BLE001
                    errors.append(e)

            instance.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
            thread = threading.Thread(target=select)
            thread.start()
            try:
                instance.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)
                minio_client.remove_object(bucket, f"{history_key}/_version_")
                instance.query(f"SYSTEM NOTIFY FAILPOINT {failpoint}")
            finally:
                instance.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
                thread.join()
            if errors:
                raise errors[0]
            assert result == [
                "".join(f"{i}\t{v}\n" for i, v in sorted(expected.items()))
            ]
            upload_hudi_table(minio_client, bucket, path, prefix)
            remove_directory(minio_client, bucket, f"{name}/{timeline}/history")
            assert_refused(source)

            # G4: the history is in the directory named by `hoodie.timeline.history.path`.
            for file in os.listdir(history):
                minio_client.fput_object(
                    bucket,
                    f"{prefix}{timeline}/archived/{file}",
                    os.path.join(history, file),
                )
            put_hudi_properties(
                minio_client,
                bucket,
                path,
                prefix,
                "hoodie.timeline.history.path=history",
                "hoodie.timeline.history.path=archived",
            )
            check()
            remove_directory(minio_client, bucket, f"{name}/{timeline}/archived")
            upload_hudi_table(minio_client, bucket, path, prefix)
            check()

        # D: a new update after the compaction.
        expected[6] = 999006
        write([6], 4)
        upload_hudi_table(minio_client, bucket, path, prefix)
        assert_refused(source)

        # F: the log files of file groups replaced by clustering are not read.
        expected[7] = 999007
        write(
            [7],
            5,
            extra_options={
                "hoodie.clustering.inline": "true",
                "hoodie.clustering.inline.max.commits": "1",
            },
        )
        assert completed_replace_commits(path, table_version)
        upload_hudi_table(minio_client, bucket, path, prefix)
        check()

        # E: change data capture logs of a Copy-on-Write table are not part of the snapshot.
        cdc_path = os.path.join(tmp_dir, f"{name}_cdc")
        cdc_prefix = f"{name}_cdc/"
        cdc = {"hoodie.table.cdc.enabled": "true"}
        write_hudi_table(
            spark,
            cdc_path,
            [(i, i * 7, 1) for i in range(10)],
            "insert",
            table_version,
            False,
            cdc,
        )
        write_hudi_table(
            spark,
            cdc_path,
            [(i, i * 100, 2) for i in range(3)],
            "upsert",
            table_version,
            False,
            cdc,
        )
        assert any(
            re.fullmatch(LOG_FILE_PATTERN + r"\.cdc", file_name)
            for _, _, files in os.walk(cdc_path)
            for file_name in files
        )
        upload_hudi_table(minio_client, bucket, cdc_path, cdc_prefix)
        assert_rows(
            instance,
            f"hudi(s3, filename='{cdc_prefix}')",
            "id, v",
            [(i, i * 100) for i in range(3)] + [(i, i * 7) for i in range(3, 10)],
        )
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        remove_directory(minio_client, bucket, name)
        remove_directory(minio_client, bucket, f"{name}_cdc")


@pytest.mark.parametrize("table_version", [6, 9])
def test_uncommitted_base_files(started_cluster, table_version):
    """A write that failed or is still running leaves base files of an instant that
    did not complete. Hudi does not read them, and ClickHouse must not either."""
    instance = started_cluster.instances["node1"]
    spark = started_cluster.spark_session
    minio_client = started_cluster.minio_client
    bucket = started_cluster.minio_bucket
    name = f"test_uncommitted_base_files_{table_version}_{uuid.uuid4().hex[:8]}"
    tmp_dir = tempfile.mkdtemp()

    def table(variant):
        prefix = f"{name}_{variant}/"
        path = os.path.join(tmp_dir, f"{name}_{variant}")
        return path, prefix, f"hudi(s3, filename='{prefix}')"

    try:
        # B: an upsert refused by a pre-commit validator after writing its base files.
        path, prefix, source = table("b")
        inserted = [(i, i * 7) for i in range(10)]
        write_hudi_table(
            spark,
            path,
            [(i, v, 1) for i, v in inserted],
            "insert",
            table_version,
            False,
        )
        upload_hudi_table(minio_client, bucket, path, prefix)
        assert_rows(instance, source, "id, v", inserted)
        completed, _ = timeline_instants(path, table_version)
        with pytest.raises(Exception, match="HoodieValidationException"):
            write_hudi_table(
                spark,
                path,
                [(i, i * 100, 2) for i in [*range(5), *range(10, 13)]],
                "upsert",
                table_version,
                False,
                {
                    "hoodie.precommit.validators": "org.apache.hudi.client.validator."
                    + "SqlQuerySingleResultPreCommitValidator",
                    "hoodie.precommit.validators.single.value.sql.queries": "select count(*) from <TABLE_NAME>#-1",
                },
            )
        after, pending = timeline_instants(path, table_version)
        assert after == completed
        assert len(pending) == 1
        (instant,) = pending
        assert int(instant) > max(map(int, completed))
        assert any(file.endswith(f"_{instant}.parquet") for file in parquet_files(path))
        upload_hudi_table(minio_client, bucket, path, prefix)
        assert_rows(instance, source, "id, v", inserted)
        rows = spark.read.format("hudi").load(path).select("id", "v").collect()
        assert sorted(tuple(row) for row in rows) == inserted

        # C: the base file of an archived commit is still read.
        path, prefix, source = table("c")
        archival = {
            "hoodie.keep.min.commits": "2",
            "hoodie.keep.max.commits": "3",
            "hoodie.clean.commits.retained": "1",
        }
        write_hudi_table(
            spark, path, [(0, "a", 0, 1)], "insert", table_version, True, archival
        )
        (first,) = timeline_instants(path, table_version)[0]
        expected = [(0, "a", 0)]
        for i in range(1, 9):
            write_hudi_table(
                spark,
                path,
                [(i, "b", i * 7, 1)],
                "insert",
                table_version,
                True,
                archival,
            )
            expected.append((i, "b", i * 7))
            if first not in timeline_instants(path, table_version)[0]:
                break
        completed, _ = timeline_instants(path, table_version)
        assert first not in completed
        assert int(first) < min(map(int, completed))
        assert [
            file.split("_")[-1] for file in parquet_files(path) if file.startswith("a/")
        ] == [f"{first}.parquet"]
        upload_hudi_table(minio_client, bucket, path, prefix)
        assert_rows(instance, source, "id, p, v", expected)

        # D: the base files of a delta commit of a Merge-on-Read table.
        path, prefix, source = table("d")
        write_hudi_table(
            spark,
            path,
            [(i, i * 7, 1) for i in range(10)],
            "insert",
            table_version,
            False,
            {"hoodie.datasource.write.table.type": "MERGE_ON_READ"},
        )
        assert list(timeline_instants(path, table_version)[0].values()) == [
            "deltacommit"
        ]
        data_files = [
            file
            for file in os.listdir(path)
            if not file.endswith(".crc")
            and file not in (".hoodie", ".hoodie_partition_metadata")
        ]
        assert data_files and all(file.endswith(".parquet") for file in data_files)
        upload_hudi_table(minio_client, bucket, path, prefix)
        assert_rows(instance, source, "id, v", [(i, i * 7) for i in range(10)])

        # E: a write that has not completed but is older than the completed one (another writer committed first).
        path, prefix, source = table("e")
        write_hudi_table(spark, path, [(0, "a", 7, 1)], "insert", table_version, True)
        write_hudi_table(spark, path, [(1, "b", 14, 1)], "insert", table_version, True)
        completed, pending = timeline_instants(path, table_version)
        assert not pending and sorted(completed.values()) == ["commit", "commit"]
        first = min(completed, key=int)
        if table_version == 6:
            completion_file = os.path.join(path, ".hoodie", f"{first}.commit")
        else:
            timeline_dir = os.path.join(path, ".hoodie", "timeline")
            (completion_name,) = [
                file
                for file in os.listdir(timeline_dir)
                if re.fullmatch(rf"{first}_\d+\.commit", file)
            ]
            completion_file = os.path.join(timeline_dir, completion_name)
        shutil.move(completion_file, tmp_dir)
        completed, pending = timeline_instants(path, table_version)
        assert pending == {first}
        assert first not in completed
        assert int(first) < min(map(int, completed))
        files_a = [file for file in parquet_files(path) if file.startswith("a/")]
        assert files_a and all(file.endswith(f"_{first}.parquet") for file in files_a)
        upload_hudi_table(minio_client, bucket, path, prefix)
        assert_rows(instance, source, "id, p, v", [(1, "b", 14)])

        # F: archival beyond a savepoint archives the commits after the savepointed one, which stays active.
        path, prefix, source = table("f")
        beyond_savepoint = {**archival, "hoodie.archive.beyond.savepoint": "true"}
        write_hudi_table(
            spark, path, [(0, "a", 7, 1)], "insert", table_version, True, beyond_savepoint
        )
        (first,) = timeline_instants(path, table_version)[0]
        create_savepoint(spark, path, table_version, first)
        # The latest base files of the file groups of `a` and `b`: no later commit touches them.
        write_hudi_table(
            spark,
            path,
            [(0, "a", 14, 2), (1, "b", 21, 1)],
            "upsert",
            table_version,
            True,
            beyond_savepoint,
        )
        (second,) = timeline_instants(path, table_version)[0].keys() - {first}
        expected = [(0, "a", 14), (1, "b", 21)]
        for i in range(2, 9):
            write_hudi_table(
                spark,
                path,
                [(i, "c", i * 7, 1)],
                "insert",
                table_version,
                True,
                beyond_savepoint,
            )
            expected.append((i, "c", i * 7))
            if second not in timeline_instants(path, table_version)[0]:
                break
        completed, pending = timeline_instants(path, table_version)
        assert first in completed and second not in completed and not pending
        assert int(second) < min(int(instant) for instant in completed if instant != first)
        timeline_dir = os.path.join(
            path, ".hoodie" if table_version == 6 else ".hoodie/timeline"
        )
        assert any(
            re.fullmatch(rf"{first}(_\d+)?\.savepoint", file)
            for file in os.listdir(timeline_dir)
        )
        assert sorted(
            file.split("_")[-1]
            for file in parquet_files(path)
            if file.startswith(("a/", "b/"))
        ) == sorted([f"{first}.parquet", f"{second}.parquet", f"{second}.parquet"])
        upload_hudi_table(minio_client, bucket, path, prefix)
        assert_rows(instance, source, "id, p, v", expected)

        # Every active commit savepointed.
        for instant in completed.keys() - {first}:
            create_savepoint(spark, path, table_version, instant)
        assert all(
            any(
                re.fullmatch(rf"{instant}(_\d+)?\.savepoint", file)
                for file in os.listdir(timeline_dir)
            )
            for instant in completed
        )
        upload_hudi_table(minio_client, bucket, path, prefix)
        assert_rows(instance, source, "id, p, v", expected)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        for variant in "bcdef":
            remove_directory(minio_client, bucket, f"{name}_{variant}")
