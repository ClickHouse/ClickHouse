#!/usr/bin/env python3

import io
import json
import os
import tempfile
import uuid
from datetime import date, datetime
from decimal import Decimal

import avro.datafile
import avro.io
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import ManifestContent, read_manifest_list
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import NestedField, Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    DateType,
    DecimalType,
    ListType,
    LongType,
    StringType,
    StructType,
    TimestampType,
    UUIDType,
)

from helpers.config_cluster import minio_access_key, minio_secret_key
from helpers.iceberg_utils import (
    check_validity_and_get_prunned_files_general,
    create_iceberg_table,
    get_creation_expression,
    get_uuid_str,
)

BASE_URL = "http://rest:8181/v1"

CATALOG_NAME = "demo"

SCHEMA = Schema(
    NestedField(field_id=1, name="id", field_type=LongType(), required=False),
    NestedField(field_id=2, name="region", field_type=StringType(), required=False),
    NestedField(field_id=3, name="val", field_type=StringType(), required=False),
)

ARROW_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=True),
        pa.field("region", pa.string(), nullable=True),
        pa.field("val", pa.string(), nullable=True),
    ]
)


def load_catalog_impl(started_cluster):
    return load_catalog(
        CATALOG_NAME,
        **{
            "uri": f"http://localhost:{started_cluster.iceberg_rest_catalog_port}",
            "type": "rest",
            "s3.endpoint": f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
            "s3.access-key-id": minio_access_key,
            "s3.secret-access-key": minio_secret_key,
        },
    )


def create_clickhouse_iceberg_database(node, name):
    node.query(
        f"""
DROP DATABASE IF EXISTS {name};
SET allow_database_iceberg=true;
SET write_full_path_in_iceberg_metadata=1;
CREATE DATABASE {name} ENGINE = DataLakeCatalog('{BASE_URL}', 'minio', '{minio_secret_key}')
SETTINGS catalog_type='rest', warehouse='demo', storage_endpoint='http://minio1:9001/warehouse-rest'
    """
    )


def data_file_paths(table):
    return sorted(task.file.file_path for task in table.scan().plan_files())


def get_s3_object(started_cluster, s3_uri):
    """Read the object at `s3_uri`, returning its bucket, key and bytes."""
    assert s3_uri.startswith("s3://"), s3_uri
    bucket, key = s3_uri[len("s3://") :].split("/", 1)

    response = started_cluster.minio_client.get_object(bucket, key)
    try:
        return bucket, key, response.read()
    finally:
        response.close()
        response.release_conn()


def put_s3_object(started_cluster, bucket, key, payload):
    started_cluster.minio_client.put_object(
        bucket, key, io.BytesIO(payload), len(payload)
    )


def append_field_to_snapshot_schema(started_cluster, table, field):
    """Append `field` to the schema the current snapshot points at, in every copy of that schema.

    A schema-id is immutable per the Iceberg spec, and the reader adds the schema from metadata.json
    as well as from each manifest file, so a copy left unpatched is malformed metadata rather than a
    partial edit: `addIcebergTableSchema` rejects it with `ICEBERG_SPECIFICATION_VIOLATION`.
    """
    bucket, key, content = get_s3_object(started_cluster, table.metadata_location)
    metadata = json.loads(content)
    snapshot = next(
        s
        for s in metadata["snapshots"]
        if s["snapshot-id"] == metadata["current-snapshot-id"]
    )
    schema_id = snapshot["schema-id"]
    schema = next(s for s in metadata["schemas"] if s["schema-id"] == schema_id)
    assert all(f["name"] != field["name"] for f in schema["fields"]), field
    assert all(f["id"] != field["id"] for f in schema["fields"]), field
    schema["fields"].append(field)
    metadata["last-column-id"] = max(metadata["last-column-id"], field["id"])
    put_s3_object(started_cluster, bucket, key, json.dumps(metadata).encode())

    _, _, manifest_list = get_s3_object(started_cluster, snapshot["manifest-list"])
    reader = avro.datafile.DataFileReader(
        io.BytesIO(manifest_list), avro.io.DatumReader()
    )
    manifest_paths = [record["manifest_path"] for record in reader]
    reader.close()
    assert manifest_paths, snapshot["manifest-list"]

    for path in manifest_paths:
        manifest_bucket, manifest_key, manifest = get_s3_object(started_cluster, path)
        reader = avro.datafile.DataFileReader(
            io.BytesIO(manifest), avro.io.DatumReader()
        )
        writer_schema = reader.datum_reader.writers_schema
        meta = dict(reader.meta)
        records = list(reader)
        reader.close()

        embedded = json.loads(meta["schema"])
        assert embedded["schema-id"] == schema_id, path
        embedded["fields"].append(field)
        meta["schema"] = json.dumps(embedded).encode()

        buffer = io.BytesIO()
        writer = avro.datafile.DataFileWriter(
            buffer, avro.io.DatumWriter(), writer_schema
        )
        for name, value in meta.items():
            if not name.startswith("avro."):
                writer.set_meta(name, value)
        for record in records:
            writer.append(record)
        writer.flush()
        put_s3_object(started_cluster, manifest_bucket, manifest_key, buffer.getvalue())
        writer.close()


def drop_column_from_data_file(started_cluster, s3_uri, column):
    """Rewrite the data file at `s3_uri` in place, without `column`, and record its new size in the
    manifests: readers take `file_size_in_bytes` as the length of the file."""
    assert s3_uri.startswith("s3://"), s3_uri
    bucket, key = s3_uri[len("s3://") :].split("/", 1)

    response = started_cluster.minio_client.get_object(bucket, key)
    try:
        content = response.read()
    finally:
        response.close()
        response.release_conn()

    parquet_table = pq.read_table(pa.BufferReader(content))
    assert column in parquet_table.column_names, s3_uri
    parquet_table = parquet_table.select(
        [name for name in parquet_table.column_names if name != column]
    )

    buffer = io.BytesIO()
    pq.write_table(parquet_table, buffer)
    payload = buffer.getvalue()
    started_cluster.minio_client.put_object(
        bucket, key, io.BytesIO(payload), len(payload)
    )
    set_file_size_in_manifests(started_cluster, bucket, key, len(payload))


def set_file_size_in_manifests(started_cluster, bucket, key, size):
    """Set `file_size_in_bytes` of the data file `key` in the manifests of its table, which are in
    the `metadata` directory next to the `data` directory of the file."""
    table_location = key.rsplit("/data/", 1)[0]
    patched = 0
    for object in started_cluster.minio_client.list_objects(
        bucket, f"{table_location}/metadata/", recursive=True
    ):
        if not object.object_name.endswith(".avro"):
            continue

        content = read_minio_object(started_cluster, bucket, object.object_name)
        reader = avro.datafile.DataFileReader(io.BytesIO(content), avro.io.DatumReader())
        schema = reader.datum_reader.writers_schema
        metadata = dict(reader.meta)
        records = list(reader)
        reader.close()

        # Manifest lists have no `data_file`.
        data_files = [
            record["data_file"]
            for record in records
            if isinstance(record.get("data_file"), dict)
            and record["data_file"]["file_path"].endswith(key)
        ]
        if not data_files:
            continue
        for data_file in data_files:
            data_file["file_size_in_bytes"] = size

        buffer = io.BytesIO()
        writer = avro.datafile.DataFileWriter(buffer, avro.io.DatumWriter(), schema)
        for name, value in metadata.items():
            if not name.startswith("avro."):
                writer.set_meta(name, value)
        for record in records:
            writer.append(record)
        writer.flush()
        payload = buffer.getvalue()
        writer.close()

        started_cluster.minio_client.put_object(
            bucket, object.object_name, io.BytesIO(payload), len(payload)
        )
        patched += len(data_files)

    assert patched > 0, f"no manifest records {key}"


def table_object_names(started_cluster, table_name, suffix):
    """Names of the objects of the table `table_name` in Minio whose name ends with `suffix`."""
    prefix = f"var/lib/clickhouse/user_files/iceberg_data/default/{table_name}/"
    names = [
        object.object_name
        for object in started_cluster.minio_client.list_objects(
            started_cluster.minio_bucket, prefix, recursive=True
        )
        if object.object_name.endswith(suffix)
    ]
    assert names, f"no {suffix} object under {prefix}"
    return names


def read_avro_long(data, pos):
    shift = 0
    result = 0
    while True:
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            break
        shift += 7
    return (result >> 1) ^ -(result & 1), pos


def write_avro_long(value):
    value = (value << 1) ^ (value >> 63)
    result = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if not value:
            result.append(byte)
            return bytes(result)
        result.append(byte | 0x80)


def read_avro_map_of_bytes(data, pos):
    result = {}
    while True:
        count, pos = read_avro_long(data, pos)
        if count == 0:
            return result, pos
        if count < 0:
            count = -count
            _, pos = read_avro_long(data, pos)  # size of the block in bytes
        for _ in range(count):
            length, pos = read_avro_long(data, pos)
            key = data[pos : pos + length].decode()
            pos += length
            length, pos = read_avro_long(data, pos)
            result[key] = data[pos : pos + length]
            pos += length


def write_avro_map_of_bytes(values):
    result = bytearray(write_avro_long(len(values)))
    for key, value in values.items():
        key = key.encode()
        result += write_avro_long(len(key)) + key
        result += write_avro_long(len(value)) + value
    return bytes(result + write_avro_long(0))


def strip_partition_logical_types(started_cluster, s3_uri):
    """Drop the `logicalType` annotations of the partition fields from the Avro schema in the header
    of the manifest file at `s3_uri`, and return the number of annotations dropped. An annotated
    value has the same binary encoding as a raw one, so only the header is rewritten and the data
    blocks are kept byte for byte: the file keeps the same values, now in their raw encoding.
    """
    assert s3_uri.startswith("s3://"), s3_uri
    bucket, key = s3_uri[len("s3://") :].split("/", 1)

    response = started_cluster.minio_client.get_object(bucket, key)
    try:
        content = response.read()
    finally:
        response.close()
        response.release_conn()

    assert content[:4] == b"Obj\x01", s3_uri
    metadata, pos = read_avro_map_of_bytes(content, 4)
    blocks = content[pos:]  # the sync marker and the data blocks

    schema = json.loads(metadata["avro.schema"])
    stripped = 0

    def strip(node):
        nonlocal stripped
        if isinstance(node, list):
            for child in node:
                strip(child)
        elif isinstance(node, dict):
            if isinstance(node.get("logicalType"), str):
                del node["logicalType"]
                node.pop("precision", None)
                node.pop("scale", None)
                stripped += 1
            for child in node.get("fields", []):
                strip(child.get("type"))

    for field in schema.get("fields", []):
        if field["name"] != "data_file":
            continue
        for data_file_field in field["type"]["fields"]:
            if data_file_field["name"] == "partition":
                strip(data_file_field["type"])

    if stripped == 0:
        return 0

    metadata["avro.schema"] = json.dumps(schema).encode()
    payload = b"Obj\x01" + write_avro_map_of_bytes(metadata) + blocks
    started_cluster.minio_client.put_object(
        bucket, key, io.BytesIO(payload), len(payload)
    )
    return stripped


def read_minio_object(started_cluster, bucket, key):
    response = started_cluster.minio_client.get_object(bucket, key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def current_snapshot_manifests(started_cluster, table_name):
    """The manifest list entries of the current snapshot of the table `table_name` written by
    ClickHouse into Minio: the data manifests and the delete manifests it consists of."""
    bucket = started_cluster.minio_bucket
    metadata_files = table_object_names(started_cluster, table_name, ".metadata.json")
    latest = max(
        metadata_files,
        key=lambda name: int(os.path.basename(name).split(".")[0].lstrip("v")),
    )
    metadata = json.loads(read_minio_object(started_cluster, bucket, latest))
    current_snapshot_id = metadata["current-snapshot-id"]
    [snapshot] = [
        snapshot
        for snapshot in metadata["snapshots"]
        if snapshot["snapshot-id"] == current_snapshot_id
    ]
    manifest_list = snapshot["manifest-list"]
    if manifest_list.startswith("s3://"):
        manifest_list = manifest_list[len("s3://") :].split("/", 1)[1]
    manifest_list = manifest_list.lstrip("/")

    content = read_minio_object(started_cluster, bucket, manifest_list)
    with tempfile.NamedTemporaryFile(suffix=".avro") as manifest_list_file:
        manifest_list_file.write(content)
        manifest_list_file.flush()
        return list(read_manifest_list(PyArrowFileIO().new_input(manifest_list_file.name)))


def drop_struct_field_from_data_file(started_cluster, s3_uri, column, field):
    """Rewrite the data file at `s3_uri` in place, keeping `column` but without its `field`, and
    record its new size in the manifests."""
    assert s3_uri.startswith("s3://"), s3_uri
    bucket, key = s3_uri[len("s3://") :].split("/", 1)

    response = started_cluster.minio_client.get_object(bucket, key)
    try:
        content = response.read()
    finally:
        response.close()
        response.release_conn()

    parquet_table = pq.read_table(pa.BufferReader(content))
    position = parquet_table.column_names.index(column)
    struct_field = parquet_table.field(position)
    struct = parquet_table.column(column).combine_chunks()
    assert field in struct_field.type.names, s3_uri

    # Carry the kept children as their own `pa.Field` objects, so each keeps the
    # `PARQUET:field_id` metadata the Iceberg reader resolves them by.
    kept = [f for f in struct_field.type if f.name != field]
    rebuilt = pa.StructArray.from_arrays(
        [struct.field(f.name) for f in kept],
        fields=kept,
        mask=struct.is_null() if struct.null_count else None,
    )
    parquet_table = parquet_table.set_column(
        position,
        pa.field(column, pa.struct(kept), nullable=struct_field.nullable, metadata=struct_field.metadata),
        rebuilt,
    )
    assert parquet_table.field(position).type.names == [f.name for f in kept], s3_uri

    buffer = io.BytesIO()
    pq.write_table(parquet_table, buffer)
    payload = buffer.getvalue()
    started_cluster.minio_client.put_object(
        bucket, key, io.BytesIO(payload), len(payload)
    )
    set_file_size_in_manifests(started_cluster, bucket, key, len(payload))


def test_identity_partition_column_not_stored_in_data_files(
    started_cluster_iceberg_no_spark,
):
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    table = catalog.create_table(
        identifier=f"{namespace}.t_part",
        schema=SCHEMA,
        location="s3://warehouse-rest/data",
        partition_spec=PartitionSpec(
            PartitionField(
                source_id=2,
                field_id=1000,
                transform=IdentityTransform(),
                name="region",
            )
        ),
    )
    table.append(
        pa.Table.from_pylist(
            [
                {"id": 1, "region": "East", "val": "a"},
                {"id": 2, "region": "West", "val": "b"},
                {"id": 3, "region": "East", "val": "c"},
                {"id": 4, "region": "North", "val": "d"},
            ],
            schema=ARROW_SCHEMA,
        )
    )

    files = data_file_paths(table)
    assert len(files) == 3
    for path in files:
        drop_column_from_data_file(started_cluster_iceberg_no_spark, path, "region")

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{namespace}.t_part`"

    assert instance.query(f"SELECT count() FROM {table_expression}").strip() == "4"

    assert (
        instance.query(
            f"SELECT id, region, val FROM {table_expression} ORDER BY id"
        ).strip()
        == "1\tEast\ta\n2\tWest\tb\n3\tEast\tc\n4\tNorth\td"
    )

    for settings in ["optimize_move_to_prewhere = 1", "optimize_move_to_prewhere = 0"]:
        assert (
            instance.query(
                f"SELECT count() FROM {table_expression} WHERE region = 'East' SETTINGS {settings}"
            ).strip()
            == "2"
        )

    assert (
        instance.query(
            f"SELECT id FROM {table_expression} PREWHERE region = 'East' ORDER BY id"
        ).strip()
        == "1\n3"
    )

    assert (
        instance.query(
            f"SELECT region, count() FROM {table_expression} GROUP BY region ORDER BY region"
        ).strip()
        == "East\t2\nNorth\t1\nWest\t1"
    )

    assert (
        instance.query(
            f"SELECT id, region FROM {table_expression} WHERE val = 'd'"
        ).strip()
        == "4\tNorth"
    )


def test_identity_partition_column_added_by_partition_evolution(
    started_cluster_iceberg_no_spark,
):
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    table = catalog.create_table(
        identifier=f"{namespace}.t_evolved",
        schema=SCHEMA,
        location="s3://warehouse-rest/data",
        partition_spec=PartitionSpec(),
    )
    table.append(
        pa.Table.from_pylist(
            [
                {"id": 1, "region": "East", "val": "a"},
                {"id": 2, "region": "West", "val": "b"},
            ],
            schema=ARROW_SCHEMA,
        )
    )
    unpartitioned_files = set(data_file_paths(table))

    with table.update_spec() as update:
        update.add_identity("region")

    table.append(
        pa.Table.from_pylist(
            [
                {"id": 3, "region": "East", "val": "c"},
                {"id": 4, "region": "North", "val": "d"},
            ],
            schema=ARROW_SCHEMA,
        )
    )

    partitioned_files = set(data_file_paths(table)) - unpartitioned_files
    assert len(partitioned_files) == 2
    for path in partitioned_files:
        drop_column_from_data_file(started_cluster_iceberg_no_spark, path, "region")

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{namespace}.t_evolved`"

    assert (
        instance.query(
            f"SELECT id, region, val FROM {table_expression} ORDER BY id"
        ).strip()
        == "1\tEast\ta\n2\tWest\tb\n3\tEast\tc\n4\tNorth\td"
    )

    assert (
        instance.query(
            f"SELECT count() FROM {table_expression} WHERE region = 'East'"
        ).strip()
        == "2"
    )


def test_identity_partition_column_not_stored_in_data_files_on_cluster(
    started_cluster_iceberg_no_spark,
):
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    bucket = started_cluster_iceberg_no_spark.minio_bucket
    table_name = "test_identity_partition_projection_" + get_uuid_str()

    create_iceberg_table(
        "s3",
        instance,
        table_name,
        started_cluster_iceberg_no_spark,
        "(id Int64, region String, val String)",
        format_version=2,
        partition_by="region",
    )
    instance.query(
        f"INSERT INTO {table_name} VALUES (1,'East','a'),(2,'West','b'),(3,'East','c'),(4,'North','d')",
        settings={"allow_insert_into_iceberg": 1},
    )

    prefix = f"var/lib/clickhouse/user_files/iceberg_data/default/{table_name}/"
    data_files = [
        object.object_name
        for object in started_cluster_iceberg_no_spark.minio_client.list_objects(
            bucket, prefix, recursive=True
        )
        if object.object_name.endswith(".parquet")
    ]
    assert len(data_files) == 3
    for key in data_files:
        drop_column_from_data_file(
            started_cluster_iceberg_no_spark, f"s3://{bucket}/{key}", "region"
        )

    for table_function in [
        get_creation_expression(
            "s3", table_name, started_cluster_iceberg_no_spark, table_function=True
        ),
        get_creation_expression(
            "s3",
            table_name,
            started_cluster_iceberg_no_spark,
            table_function=True,
            run_on_cluster=True,
        ),
    ]:
        assert (
            instance.query(
                f"SELECT id, region, val FROM {table_function} ORDER BY id"
            ).strip()
            == "1\tEast\ta\n2\tWest\tb\n3\tEast\tc\n4\tNorth\td"
        )
        assert (
            instance.query(
                f"SELECT count() FROM {table_function} WHERE region = 'East'"
            ).strip()
            == "2"
        )


TYPED_SCHEMA = Schema(
    NestedField(field_id=1, name="id", field_type=LongType(), required=False),
    NestedField(field_id=2, name="ts", field_type=TimestampType(), required=False),
    NestedField(field_id=3, name="d", field_type=DateType(), required=False),
    NestedField(field_id=4, name="n", field_type=LongType(), required=False),
)

TYPED_ARROW_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=True),
        pa.field("ts", pa.timestamp("us"), nullable=True),
        pa.field("d", pa.date32(), nullable=True),
        pa.field("n", pa.int64(), nullable=True),
    ]
)


def test_identity_partition_column_types(started_cluster_iceberg_no_spark):
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    table = catalog.create_table(
        identifier=f"{namespace}.t_types",
        schema=TYPED_SCHEMA,
        location="s3://warehouse-rest/data",
        partition_spec=PartitionSpec(
            PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="ts"),
            PartitionField(source_id=3, field_id=1001, transform=IdentityTransform(), name="d"),
            PartitionField(source_id=4, field_id=1002, transform=IdentityTransform(), name="n"),
        ),
    )
    table.append(
        pa.Table.from_pylist(
            [
                {"id": 1, "ts": datetime(2024, 5, 17, 10, 20, 30), "d": date(2024, 5, 17), "n": 42},
                {"id": 2, "ts": datetime(2020, 1, 2, 3, 4, 5), "d": date(2020, 1, 2), "n": -7},
            ],
            schema=TYPED_ARROW_SCHEMA,
        )
    )

    files = data_file_paths(table)
    assert len(files) == 2
    for path in files:
        for column in ["ts", "d", "n"]:
            drop_column_from_data_file(started_cluster_iceberg_no_spark, path, column)

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{namespace}.t_types`"

    assert (
        instance.query(
            f"SELECT id, toString(ts, 'UTC'), toString(d), n FROM {table_expression} ORDER BY id"
        ).strip()
        == "1\t2024-05-17 10:20:30.000000\t2024-05-17\t42\n2\t2020-01-02 03:04:05.000000\t2020-01-02\t-7"
    )


def test_identity_partition_column_types_written_by_clickhouse(
    started_cluster_iceberg_no_spark,
):
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    bucket = started_cluster_iceberg_no_spark.minio_bucket
    table_name = "test_identity_partition_types_ch_" + get_uuid_str()

    create_iceberg_table(
        "s3",
        instance,
        table_name,
        started_cluster_iceberg_no_spark,
        "(id Int64, ts DateTime64(6), d Date32, n Int64)",
        format_version=2,
        partition_by="(ts, d, n)",
    )
    instance.query(
        f"INSERT INTO {table_name} VALUES "
        f"(1, '2024-05-17 10:20:30.000000', '2024-05-17', 42), "
        f"(2, '2020-01-02 03:04:05.000000', '2020-01-02', -7)",
        settings={"allow_insert_into_iceberg": 1},
    )

    prefix = f"var/lib/clickhouse/user_files/iceberg_data/default/{table_name}/"
    data_files = [
        object.object_name
        for object in started_cluster_iceberg_no_spark.minio_client.list_objects(
            bucket, prefix, recursive=True
        )
        if object.object_name.endswith(".parquet")
    ]
    assert len(data_files) == 2
    for key in data_files:
        for column in ["ts", "d", "n"]:
            drop_column_from_data_file(
                started_cluster_iceberg_no_spark, f"s3://{bucket}/{key}", column
            )

    table_function = get_creation_expression(
        "s3", table_name, started_cluster_iceberg_no_spark, table_function=True
    )
    assert (
        instance.query(
            f"SELECT id, toString(ts, 'UTC'), toString(d), n FROM {table_function} ORDER BY id"
        ).strip()
        == "1\t2024-05-17 10:20:30.000000\t2024-05-17\t42\n2\t2020-01-02 03:04:05.000000\t2020-01-02\t-7"
    )


DOTTED_SCHEMA = Schema(
    NestedField(field_id=1, name="id", field_type=LongType(), required=False),
    NestedField(field_id=2, name="a.b", field_type=StringType(), required=False),
    NestedField(field_id=3, name="s", field_type=StructType(
        NestedField(field_id=4, name="c", field_type=StringType(), required=False),
    ), required=False),
)

DOTTED_ARROW_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=True),
        pa.field("a.b", pa.string(), nullable=True),
        pa.field("s", pa.struct([pa.field("c", pa.string(), nullable=True)]), nullable=True),
    ]
)


def test_identity_partition_column_name_with_period(started_cluster_iceberg_no_spark):
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    table = catalog.create_table(
        identifier=f"{namespace}.t_dotted",
        schema=DOTTED_SCHEMA,
        location="s3://warehouse-rest/data",
        partition_spec=PartitionSpec(
            PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="a.b"),
            PartitionField(source_id=4, field_id=1001, transform=IdentityTransform(), name="s.c"),
        ),
    )
    table.append(
        pa.Table.from_pylist(
            [
                {"id": 1, "a.b": "East", "s": {"c": "x"}},
                {"id": 2, "a.b": "West", "s": {"c": "y"}},
            ],
            schema=DOTTED_ARROW_SCHEMA,
        )
    )

    files = data_file_paths(table)
    assert len(files) == 2
    for path in files:
        drop_column_from_data_file(started_cluster_iceberg_no_spark, path, "a_x2Eb")

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{namespace}.t_dotted`"

    assert (
        instance.query(f"SELECT id, `a.b`, s.c FROM {table_expression} ORDER BY id").strip()
        == "1\tEast\tx\n2\tWest\ty"
    )


NESTED_SCHEMA = Schema(
    NestedField(field_id=1, name="id", field_type=LongType(), required=False),
    NestedField(field_id=2, name="s", field_type=StructType(
        NestedField(field_id=3, name="c", field_type=StringType(), required=False),
        NestedField(field_id=4, name="d", field_type=LongType(), required=False),
    ), required=False),
)

NESTED_ARROW_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=True),
        pa.field(
            "s",
            pa.struct(
                [
                    pa.field("c", pa.string(), nullable=True),
                    pa.field("d", pa.int64(), nullable=True),
                ]
            ),
            nullable=True,
        ),
    ]
)


def test_identity_partition_column_nested_field(started_cluster_iceberg_no_spark):
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    table = catalog.create_table(
        identifier=f"{namespace}.t_nested",
        schema=NESTED_SCHEMA,
        location="s3://warehouse-rest/data",
        partition_spec=PartitionSpec(
            PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="s.c"),
        ),
    )
    table.append(
        pa.Table.from_pylist(
            [
                {"id": 1, "s": {"c": "x", "d": 10}},
                {"id": 2, "s": {"c": "y", "d": 20}},
            ],
            schema=NESTED_ARROW_SCHEMA,
        )
    )

    files = data_file_paths(table)
    assert len(files) == 2
    for path in files:
        drop_column_from_data_file(started_cluster_iceberg_no_spark, path, "s")

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{namespace}.t_nested`"

    projection = instance.query(
        f"SELECT id, s.c, s.d FROM {table_expression} ORDER BY id"
    ).strip()
    filtered = instance.query(
        f"SELECT id FROM {table_expression} WHERE s.c = 'x' ORDER BY id",
        settings={"optimize_move_to_prewhere": 1},
    ).strip()
    whole_struct = instance.query(
        f"SELECT id, s FROM {table_expression} ORDER BY id"
    ).strip()
    assert (projection, filtered, whole_struct) == (
        "1\tx\t\\N\n2\ty\t\\N",
        "1",
        "1\t('x',NULL)\n2\t('y',NULL)",
    )

    assert instance.query(f"SELECT s FROM {table_expression} WHERE id = 99").strip() == ""
    assert instance.query(f"SELECT count() FROM {table_expression}").strip() == "2"
    assert (
        instance.query(
            f"SELECT s, count() FROM {table_expression} GROUP BY s ORDER BY s"
        ).strip()
        == "('x',NULL)\t1\n('y',NULL)\t1"
    )


def create_nested_table(catalog, started_cluster, identifier, location, schema, spec, rows, arrow_schema, drop):
    """A nested-identity table whose data files do not store `drop`, so its value is only in the manifest."""
    table = catalog.create_table(
        identifier=identifier, schema=schema, location=location, partition_spec=spec
    )
    table.append(pa.Table.from_pylist(rows, schema=arrow_schema))
    files = data_file_paths(table)
    assert len(files) == len(rows)
    for path in files:
        drop_column_from_data_file(started_cluster, path, drop)
    return table


def test_identity_partition_column_nested_field_non_parquet_format(
    started_cluster_iceberg_no_spark,
):
    """A table-level format other than Parquet collapses `s.c` to `s` in the reader header.

    The data files hold Parquet bytes behind a declared `format = ORC`, because no writer available
    here produces a nested-identity-partitioned table with ORC data files. That does not weaken the
    arm: the declared format alone decides whether the header carries `s.c` or `s`, while the reader
    for each file is chosen from the manifest, so a genuinely ORC-backed table takes this branch too.
    """
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)
    prefix = f"data/{namespace}"

    create_nested_table(
        catalog,
        started_cluster_iceberg_no_spark,
        f"{namespace}.t_nested_orc",
        f"s3://warehouse-rest/{prefix}",
        NESTED_SCHEMA,
        PartitionSpec(
            PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="s.c"),
        ),
        [{"id": 1, "s": {"c": "x", "d": 10}}, {"id": 2, "s": {"c": "y", "d": 20}}],
        NESTED_ARROW_SCHEMA,
        "s",
    )

    for declared_format in ["ORC", "Avro", "Native"]:
        table_expression = (
            f"icebergS3(s3, filename = '{prefix}/', format={declared_format},"
            f" url = 'http://minio1:9001/warehouse-rest/')"
        )
        assert (
            instance.query(f"SELECT id, s.c, s.d FROM {table_expression} ORDER BY id").strip()
            == "1\tx\t\\N\n2\ty\t\\N"
        ), declared_format
        assert (
            instance.query(f"SELECT id, s FROM {table_expression} ORDER BY id").strip()
            == "1\t('x',NULL)\n2\t('y',NULL)"
        ), declared_format
        assert (
            instance.query(f"SELECT id FROM {table_expression} WHERE s.c = 'x' ORDER BY id").strip()
            == "1"
        ), declared_format


def test_identity_partition_column_nested_field_on_cluster(
    started_cluster_iceberg_no_spark,
):
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)
    prefix = f"data/{namespace}"

    create_nested_table(
        catalog,
        started_cluster_iceberg_no_spark,
        f"{namespace}.t_nested_cluster",
        f"s3://warehouse-rest/{prefix}",
        NESTED_SCHEMA,
        PartitionSpec(
            PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="s.c"),
        ),
        [{"id": 1, "s": {"c": "x", "d": 10}}, {"id": 2, "s": {"c": "y", "d": 20}}],
        NESTED_ARROW_SCHEMA,
        "s",
    )

    table_expression = (
        f"icebergS3Cluster('cluster_simple', s3, filename = '{prefix}/', format=Parquet,"
        f" url = 'http://minio1:9001/warehouse-rest/')"
    )
    assert (
        instance.query(f"SELECT id, s.c, s.d FROM {table_expression} ORDER BY id").strip()
        == "1\tx\t\\N\n2\ty\t\\N"
    )
    assert (
        instance.query(f"SELECT id, s FROM {table_expression} ORDER BY id").strip()
        == "1\t('x',NULL)\n2\t('y',NULL)"
    )


def test_identity_partition_column_two_nested_fields_under_one_parent(
    started_cluster_iceberg_no_spark,
):
    """Two identity sources inside one struct: both values must reach the same rebuilt tuple."""
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    create_nested_table(
        catalog,
        started_cluster_iceberg_no_spark,
        f"{namespace}.t_two_leaves",
        "s3://warehouse-rest/data",
        NESTED_SCHEMA,
        PartitionSpec(
            PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="p_c"),
            PartitionField(source_id=4, field_id=1001, transform=IdentityTransform(), name="p_d"),
        ),
        [{"id": 1, "s": {"c": "x", "d": 10}}, {"id": 2, "s": {"c": "y", "d": 20}}],
        NESTED_ARROW_SCHEMA,
        "s",
    )

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{namespace}.t_two_leaves`"

    assert (
        instance.query(f"SELECT id, s FROM {table_expression} ORDER BY id").strip()
        == "1\t('x',10)\n2\t('y',20)"
    )
    assert (
        instance.query(f"SELECT id, s.c, s.d FROM {table_expression} ORDER BY id").strip()
        == "1\tx\t10\n2\ty\t20"
    )


def test_identity_partition_column_nested_field_sibling_kept_in_data_files(
    started_cluster_iceberg_no_spark,
):
    """Only the partition leaf is missing from the data files, so the sibling must come from them.

    Every other nested arm drops the whole parent column, where a sibling's file value and the type
    default are both NULL. Here `s.d` holds 10 and 20, so a rebuilt tuple that took its non-partition
    elements from defaults instead of from the file would differ.
    """
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)
    prefix = f"data/{namespace}"

    table = catalog.create_table(
        identifier=f"{namespace}.t_nested_sibling",
        schema=NESTED_SCHEMA,
        location=f"s3://warehouse-rest/{prefix}",
        partition_spec=PartitionSpec(
            PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="s.c"),
        ),
    )
    table.append(
        pa.Table.from_pylist(
            [
                {"id": 1, "s": {"c": "x", "d": 10}},
                {"id": 2, "s": {"c": "y", "d": 20}},
            ],
            schema=NESTED_ARROW_SCHEMA,
        )
    )

    files = data_file_paths(table)
    assert len(files) == 2
    for path in files:
        drop_struct_field_from_data_file(started_cluster_iceberg_no_spark, path, "s", "c")

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{namespace}.t_nested_sibling`"

    assert (
        instance.query(f"SELECT id, s FROM {table_expression} ORDER BY id").strip()
        == "1\t('x',10)\n2\t('y',20)"
    )
    assert (
        instance.query(f"SELECT id, s.c, s.d FROM {table_expression} ORDER BY id").strip()
        == "1\tx\t10\n2\ty\t20"
    )

    # The files store `s` without `c`, so a TopN threshold applied inside the reader would drop the top row.
    top_k_settings = {
        "use_top_k_dynamic_filtering": 1,
        "use_top_k_dynamic_filtering_for_variable_length_types": 1,
        "max_threads": 1,
    }
    for direction, expected in [("ASC", "('x',10)"), ("DESC", "('y',20)")]:
        assert (
            instance.query(
                f"SELECT s FROM {table_expression} ORDER BY s {direction} LIMIT 1",
                settings=top_k_settings,
            ).strip()
            == expected
        ), direction

    # A table-level format other than Parquet leaves the parent tuple as the only header column,
    # which is where taking the other elements from defaults would be least visible.
    orc_expression = (
        f"icebergS3(s3, filename = '{prefix}/', format=ORC,"
        f" url = 'http://minio1:9001/warehouse-rest/')"
    )
    assert (
        instance.query(f"SELECT id, s FROM {orc_expression} ORDER BY id").strip()
        == "1\t('x',10)\n2\t('y',20)"
    )


DEEP_SCHEMA = Schema(
    NestedField(field_id=1, name="id", field_type=LongType(), required=False),
    NestedField(field_id=2, name="s", field_type=StructType(
        NestedField(field_id=3, name="t", field_type=StructType(
            NestedField(field_id=4, name="c", field_type=StringType(), required=False),
            NestedField(field_id=5, name="e", field_type=LongType(), required=False),
        ), required=False),
    ), required=False),
)

DEEP_ARROW_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=True),
        pa.field(
            "s",
            pa.struct(
                [
                    pa.field(
                        "t",
                        pa.struct(
                            [
                                pa.field("c", pa.string(), nullable=True),
                                pa.field("e", pa.int64(), nullable=True),
                            ]
                        ),
                        nullable=True,
                    )
                ]
            ),
            nullable=True,
        ),
    ]
)


def create_deep_table(started_cluster, catalog, namespace, name):
    return create_nested_table(
        catalog,
        started_cluster,
        f"{namespace}.{name}",
        "s3://warehouse-rest/data",
        DEEP_SCHEMA,
        PartitionSpec(
            PartitionField(source_id=4, field_id=1000, transform=IdentityTransform(), name="s.t.c"),
        ),
        [
            {"id": 1, "s": {"t": {"c": "x", "e": 10}}},
            {"id": 2, "s": {"t": {"c": "y", "e": 20}}},
        ],
        DEEP_ARROW_SCHEMA,
        "s",
    )


def test_identity_partition_column_nested_field_intermediate_ancestor(
    started_cluster_iceberg_no_spark,
):
    """Requesting an ancestor alongside the leaf leaves only the intermediate tuple in the header."""
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    create_deep_table(started_cluster_iceberg_no_spark, catalog, namespace, "t_deep")

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{namespace}.t_deep`"

    assert (
        instance.query(f"SELECT id, s.t, s.t.c FROM {table_expression} ORDER BY id").strip()
        == "1\t('x',NULL)\tx\n2\t('y',NULL)\ty"
    )
    assert (
        instance.query(f"SELECT id, s.t.c FROM {table_expression} ORDER BY id").strip()
        == "1\tx\n2\ty"
    )


def test_identity_partition_column_nested_field_in_reader_prewhere(
    started_cluster_iceberg_no_spark,
):
    """A PREWHERE over the parent tuple is evaluated inside the reader, before the projection."""
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    create_deep_table(started_cluster_iceberg_no_spark, catalog, namespace, "t_deep_prewhere")

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{namespace}.t_deep_prewhere`"

    # The filter is an explicit `PREWHERE`: the read step gets it whatever the settings that move
    # conditions from `WHERE` are. With `optimize_functions_to_subcolumns` on, it would read the
    # subcolumn `s.t.c` instead of the parent tuple `s`.
    settings = {"optimize_functions_to_subcolumns": 0}
    prewhere = "PREWHERE tupleElement(tupleElement(s, 't'), 'c') = 'x'"
    # The queries below return the same with the filter applied after the reader, so check that the
    # read step has it.
    plan = instance.query(
        f"EXPLAIN actions = 1 SELECT id FROM {table_expression} {prewhere}", settings=settings
    )
    assert "Prewhere filter column" in plan, plan
    assert (
        instance.query(
            f"SELECT id FROM {table_expression} {prewhere} ORDER BY id",
            settings=settings,
        ).strip()
        == "1"
    )
    # The filtered tuple is also returned, while the data files do not store it.
    assert (
        instance.query(f"SELECT s FROM {table_expression} {prewhere}", settings=settings).strip()
        == "(('x',NULL))"
    )


ARRAY_ELEMENT_STRUCT = StructType(
    NestedField(field_id=7, name="b", field_type=LongType(), required=False),
)

ARROW_ARRAY_OF_STRUCT = pa.list_(
    pa.field("element", pa.struct([pa.field("b", pa.int64(), nullable=True)]), nullable=True)
)

# A top-level identity source named `a.b`, whose flattened name the descendant of the array of
# structs beside it also spells, so `a.b` denotes two columns rather than one.
TOP_DOTTED_SCHEMA = Schema(
    NestedField(field_id=1, name="id", field_type=LongType(), required=False),
    NestedField(field_id=2, name="a", field_type=ListType(
        element_id=6, element=ARRAY_ELEMENT_STRUCT, element_required=False), required=False),
    NestedField(field_id=3, name="a.b", field_type=LongType(), required=False),
)

TOP_DOTTED_ARROW_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=True),
        pa.field("a", ARROW_ARRAY_OF_STRUCT, nullable=True),
        pa.field("a.b", pa.int64(), nullable=True),
    ]
)

def test_identity_partition_column_top_level_dotted_name_shared_with_array_descendant(
    started_cluster_iceberg_no_spark,
):
    """The partition source is the top-level column named `a.b`, whose flattened name the descendant
    of the array of structs beside it also spells: the readers of the data files name a field of
    the structs of a list by a path without the list element. A top-level name always denotes its
    top-level column, because an identifier lookup resolves a column before a subcolumn, so the
    reader does not take the field of the structs for the column, which the data files do not
    store, and the partition value is injected. Do not "fix" this arm by inverting the expectation.
    The other formats and the other ways such a column gets its values are in the stateless test
    `06074_iceberg_column_named_like_field_of_structs_in_list`.
    """
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    create_nested_table(
        catalog,
        started_cluster_iceberg_no_spark,
        f"{namespace}.t_top_dotted",
        "s3://warehouse-rest/data",
        TOP_DOTTED_SCHEMA,
        PartitionSpec(
            PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="p_top"),
        ),
        [
            {"id": 1, "a": [{"b": 11}], "a.b": 100},
            {"id": 2, "a": [{"b": 22}], "a.b": 200},
        ],
        TOP_DOTTED_ARROW_SCHEMA,
        "a_x2Eb",
    )

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{namespace}.t_top_dotted`"

    assert (
        instance.query(f"SELECT id, `a.b`, a FROM {table_expression} ORDER BY id").strip()
        == "1\t100\t[(11)]\n2\t200\t[(22)]"
    )


def test_identity_partition_column_nested_field_flat_name_shared_with_top_level_column(
    started_cluster_iceberg_no_spark,
):
    """The partition leaf `s.c` and an unrelated top-level column named `s.c` share a flattened name.

    Such a name denotes neither of them, so the leaf may only be injected through its parent tuple.
    Injecting it under the shared name instead would replace the top-level column's own data with the
    partition value.

    pyiceberg refuses to write this schema, so the colliding field is appended to the snapshot's
    schema after the write. The table is read through `icebergS3` rather than the catalog, which
    derives a table's schema from the metadata inlined in its response instead of from the copy in
    storage that carries the appended field.
    """
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)
    prefix = f"data/{namespace}"

    table = catalog.create_table(
        identifier=f"{namespace}.t_nested_shared",
        schema=NESTED_SCHEMA,
        location=f"s3://warehouse-rest/{prefix}",
        partition_spec=PartitionSpec(
            PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="s.c"),
        ),
    )
    table.append(
        pa.Table.from_pylist(
            [
                {"id": 1, "s": {"c": "x", "d": 10}},
                {"id": 2, "s": {"c": "y", "d": 20}},
            ],
            schema=NESTED_ARROW_SCHEMA,
        )
    )

    files = data_file_paths(table)
    assert len(files) == 2
    for path in files:
        drop_struct_field_from_data_file(started_cluster_iceberg_no_spark, path, "s", "c")

    append_field_to_snapshot_schema(
        started_cluster_iceberg_no_spark,
        table,
        {"id": 5, "name": "s.c", "required": False, "type": "string"},
    )

    table_expression = (
        f"icebergS3(s3, filename = '{prefix}/', format=Parquet,"
        f" url = 'http://minio1:9001/warehouse-rest/')"
    )

    assert (
        instance.query(f"SELECT id, s FROM {table_expression} ORDER BY id").strip()
        == "1\t('x',10)\n2\t('y',20)"
    )
    assert (
        instance.query(f"SELECT id, `s.c` FROM {table_expression} ORDER BY id").strip()
        == "1\t\\N\n2\t\\N"
    )


def test_identity_partition_column_with_row_policy(started_cluster_iceberg_no_spark):
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    bucket = started_cluster_iceberg_no_spark.minio_bucket
    table_name = "test_identity_partition_row_policy_" + get_uuid_str()
    policy_name = "policy_" + get_uuid_str()

    create_iceberg_table(
        "s3",
        instance,
        table_name,
        started_cluster_iceberg_no_spark,
        "(id Int64, region String)",
        format_version=2,
        partition_by="region",
    )
    instance.query(
        f"INSERT INTO {table_name} VALUES (1, 'East'), (2, 'West'), (3, 'East'), (4, 'North')",
        settings={"allow_insert_into_iceberg": 1},
    )

    prefix = f"var/lib/clickhouse/user_files/iceberg_data/default/{table_name}/"
    for object in started_cluster_iceberg_no_spark.minio_client.list_objects(
        bucket, prefix, recursive=True
    ):
        if object.object_name.endswith(".parquet"):
            drop_column_from_data_file(
                started_cluster_iceberg_no_spark,
                f"s3://{bucket}/{object.object_name}",
                "region",
            )

    instance.query(
        f"CREATE ROW POLICY {policy_name} ON {table_name} USING region = 'East' TO ALL"
    )
    try:
        plan = instance.query(f"EXPLAIN actions=1 SELECT id FROM {table_name}")
        assert "Row-level security filter" not in plan, plan
        assert instance.query(f"SELECT id FROM {table_name} ORDER BY id").strip() == "1\n3"
        assert (
            instance.query(f"SELECT id, region FROM {table_name} ORDER BY id").strip()
            == "1\tEast\n3\tEast"
        )
    finally:
        instance.query(f"DROP ROW POLICY {policy_name} ON {table_name}")


def test_identity_partition_column_renamed_after_write(started_cluster_iceberg_no_spark):
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    table = catalog.create_table(
        identifier=f"{namespace}.t_renamed",
        schema=SCHEMA,
        location="s3://warehouse-rest/data",
        partition_spec=PartitionSpec(
            PartitionField(
                source_id=2,
                field_id=1000,
                transform=IdentityTransform(),
                name="region",
            )
        ),
    )
    table.append(
        pa.Table.from_pylist(
            [
                {"id": 1, "region": "East", "val": "a"},
                {"id": 2, "region": "West", "val": "b"},
                {"id": 3, "region": "East", "val": "c"},
            ],
            schema=ARROW_SCHEMA,
        )
    )

    for path in data_file_paths(table):
        drop_column_from_data_file(started_cluster_iceberg_no_spark, path, "region")

    with table.update_schema() as update:
        update.rename_column("region", "area")

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{namespace}.t_renamed`"

    assert (
        instance.query(
            f"SELECT id, area, val FROM {table_expression} ORDER BY id"
        ).strip()
        == "1\tEast\ta\n2\tWest\tb\n3\tEast\tc"
    )
    for move_to_prewhere in [0, 1]:
        assert (
            instance.query(
                f"SELECT id FROM {table_expression} WHERE area = 'East' ORDER BY id",
                settings={"optimize_move_to_prewhere": move_to_prewhere},
            ).strip()
            == "1\n3"
        ), move_to_prewhere
    assert (
        instance.query(
            f"SELECT id FROM {table_expression} PREWHERE area = 'East' ORDER BY id"
        ).strip()
        == "1\n3"
    )


def test_identity_partition_decimal_column_written_by_clickhouse(
    started_cluster_iceberg_no_spark,
):
    """A decimal identity partition value lives in the manifest as an Avro `fixed` holding the
    two's-complement unscaled value. Reading it back must reconstruct the decimal, so that the
    value projected for a data file that does not store the partition column is exact."""
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    bucket = started_cluster_iceberg_no_spark.minio_bucket
    table_name = "test_identity_partition_decimal_ch_" + get_uuid_str()

    create_iceberg_table(
        "s3",
        instance,
        table_name,
        started_cluster_iceberg_no_spark,
        "(id Int64, small Decimal(7, 2), wide Decimal(38, 10))",
        format_version=2,
        partition_by="(small, wide)",
    )
    instance.query(
        f"INSERT INTO {table_name} VALUES "
        f"(1, 1.50, 9999999999999999999999999999.9999999999), "
        f"(2, -3.25, -1.0000000001)",
        settings={"allow_insert_into_iceberg": 1},
    )

    prefix = f"var/lib/clickhouse/user_files/iceberg_data/default/{table_name}/"
    data_files = [
        object.object_name
        for object in started_cluster_iceberg_no_spark.minio_client.list_objects(
            bucket, prefix, recursive=True
        )
        if object.object_name.endswith(".parquet")
    ]
    assert len(data_files) == 2
    for key in data_files:
        for column in ["small", "wide"]:
            drop_column_from_data_file(
                started_cluster_iceberg_no_spark, f"s3://{bucket}/{key}", column
            )

    table_function = get_creation_expression(
        "s3", table_name, started_cluster_iceberg_no_spark, table_function=True
    )
    assert (
        instance.query(
            f"SELECT id, small, wide FROM {table_function} ORDER BY id",
            settings={"output_format_decimal_trailing_zeros": 1},
        ).strip()
        == "1\t1.50\t9999999999999999999999999999.9999999999\n"
        "2\t-3.25\t-1.0000000001"
    )
    for move_to_prewhere in [0, 1]:
        assert (
            instance.query(
                f"SELECT id FROM {table_function} WHERE small < 0 ORDER BY id",
                settings={"optimize_move_to_prewhere": move_to_prewhere},
            ).strip()
            == "2"
        ), move_to_prewhere


def test_identity_partition_datetime64_column_written_by_clickhouse(
    started_cluster_iceberg_no_spark,
):
    """ClickHouse writes a `DateTime64` identity partition value into the manifest as a plain Avro
    `long` of microseconds, without the `timestamp-micros` annotation. Reading it back must
    reconstruct the timestamp for a data file that does not store the partition column, instead of
    treating the microseconds as a whole number of seconds."""
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    bucket = started_cluster_iceberg_no_spark.minio_bucket
    table_name = "test_identity_partition_datetime64_ch_" + get_uuid_str()

    create_iceberg_table(
        "s3",
        instance,
        table_name,
        started_cluster_iceberg_no_spark,
        "(id Int64, ts DateTime64(6))",
        format_version=2,
        partition_by="ts",
    )
    instance.query(
        f"INSERT INTO {table_name} VALUES "
        f"(1, '2020-01-01 00:00:00.123456'), "
        f"(2, '2021-02-03 04:05:06.000001')",
        settings={"allow_insert_into_iceberg": 1},
    )

    for key in table_object_names(
        started_cluster_iceberg_no_spark, table_name, ".parquet"
    ):
        drop_column_from_data_file(
            started_cluster_iceberg_no_spark, f"s3://{bucket}/{key}", "ts"
        )

    table_function = get_creation_expression(
        "s3", table_name, started_cluster_iceberg_no_spark, table_function=True
    )
    assert (
        instance.query(f"SELECT id, ts FROM {table_function} ORDER BY id").strip()
        == "1\t2020-01-01 00:00:00.123456\n2\t2021-02-03 04:05:06.000001"
    )
    for move_to_prewhere in [0, 1]:
        assert (
            instance.query(
                f"SELECT id FROM {table_function} WHERE ts > '2021-01-01' ORDER BY id",
                settings={"optimize_move_to_prewhere": move_to_prewhere},
            ).strip()
            == "2"
        ), move_to_prewhere


def test_identity_partition_decimal_stored_as_raw_fixed(
    started_cluster_iceberg_no_spark,
):
    """The Iceberg spec keeps a decimal partition value as an Avro `fixed` of the two's-complement
    unscaled value. A writer is free not to annotate that `fixed` with the `decimal` logical type,
    and then the value arrives as raw bytes. Strip the annotations from the manifests written by
    ClickHouse to get exactly such a table, and check that it is still read correctly.
    """
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    bucket = started_cluster_iceberg_no_spark.minio_bucket
    table_name = "test_identity_partition_raw_fixed_" + get_uuid_str()

    create_iceberg_table(
        "s3",
        instance,
        table_name,
        started_cluster_iceberg_no_spark,
        "(id Int64, small Decimal(7, 2), wide Decimal(38, 10))",
        format_version=2,
        partition_by="(small, wide)",
    )
    instance.query(
        f"INSERT INTO {table_name} VALUES "
        f"(1, 1.50, 9999999999999999999999999999.9999999999), "
        f"(2, -3.25, -1.0000000001)",
        settings={"allow_insert_into_iceberg": 1},
    )

    for key in table_object_names(
        started_cluster_iceberg_no_spark, table_name, ".parquet"
    ):
        for column in ["small", "wide"]:
            drop_column_from_data_file(
                started_cluster_iceberg_no_spark, f"s3://{bucket}/{key}", column
            )

    stripped_manifests = 0
    for key in table_object_names(
        started_cluster_iceberg_no_spark, table_name, ".avro"
    ):
        stripped_manifests += strip_partition_logical_types(
            started_cluster_iceberg_no_spark, f"s3://{bucket}/{key}"
        )
    assert stripped_manifests > 0

    table_function = get_creation_expression(
        "s3", table_name, started_cluster_iceberg_no_spark, table_function=True
    )
    assert (
        instance.query(
            f"SELECT id, small, wide FROM {table_function} ORDER BY id",
            settings={"output_format_decimal_trailing_zeros": 1},
        ).strip()
        == "1\t1.50\t9999999999999999999999999999.9999999999\n"
        "2\t-3.25\t-1.0000000001"
    )
    for move_to_prewhere in [0, 1]:
        assert (
            instance.query(
                f"SELECT id FROM {table_function} WHERE small < 0 ORDER BY id",
                settings={"optimize_move_to_prewhere": move_to_prewhere},
            ).strip()
            == "2"
        ), move_to_prewhere


def test_identity_partition_decimal_widened_across_schemas(
    started_cluster_iceberg_no_spark,
):
    """Iceberg allows widening `decimal(P, S)` to `decimal(P', S)`, and the two precisions land in
    different ClickHouse carriers (`Decimal32` and `Decimal128` here). A partition value decoded into
    the carrier of the schema that wrote its manifest would make the same logical partition compare
    unequal across the widening, because `Field` ordering dispatches on the variant tag before it
    looks at the number. The partition value must therefore be normalized into one carrier."""
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    identifier = f"{namespace}.t_decimal_widened"
    table = catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(
                field_id=2,
                name="price",
                field_type=DecimalType(9, 2),
                required=False,
            ),
            NestedField(field_id=3, name="val", field_type=StringType(), required=False),
        ),
        location="s3://warehouse-rest/data",
        partition_spec=PartitionSpec(
            PartitionField(
                source_id=2,
                field_id=1000,
                transform=IdentityTransform(),
                name="price",
            )
        ),
    )
    narrow_arrow_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=True),
            pa.field("price", pa.decimal128(9, 2), nullable=True),
            pa.field("val", pa.string(), nullable=True),
        ]
    )
    table.append(
        pa.Table.from_pylist(
            [
                {"id": 1, "price": Decimal("1.50"), "val": "a"},
                {"id": 2, "price": Decimal("-3.25"), "val": "b"},
            ],
            schema=narrow_arrow_schema,
        )
    )

    with table.update_schema() as update:
        update.update_column("price", field_type=DecimalType(20, 2))

    table = catalog.load_table(identifier)
    wide_arrow_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=True),
            pa.field("price", pa.decimal128(20, 2), nullable=True),
            pa.field("val", pa.string(), nullable=True),
        ]
    )
    table.append(
        pa.Table.from_pylist(
            [
                {"id": 3, "price": Decimal("1.50"), "val": "c"},
                {"id": 4, "price": Decimal("7.75"), "val": "d"},
            ],
            schema=wide_arrow_schema,
        )
    )

    for path in data_file_paths(table):
        drop_column_from_data_file(started_cluster_iceberg_no_spark, path, "price")

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{identifier}`"

    assert (
        instance.query(
            f"SELECT id, price, val FROM {table_expression} ORDER BY id",
            settings={"output_format_decimal_trailing_zeros": 1},
        ).strip()
        == "1\t1.50\ta\n2\t-3.25\tb\n3\t1.50\tc\n4\t7.75\td"
    )

    # The rows of the same logical partition are on both sides of the widening.
    for move_to_prewhere in [0, 1]:
        assert (
            instance.query(
                f"SELECT id FROM {table_expression} WHERE price = 1.50 ORDER BY id",
                settings={"optimize_move_to_prewhere": move_to_prewhere},
            ).strip()
            == "1\n3"
        ), move_to_prewhere

    assert (
        instance.query(
            f"SELECT id FROM {table_expression} WHERE price > 0 ORDER BY id"
        ).strip()
        == "1\n3\n4"
    )


def test_identity_partition_decimal_widened_position_delete_from_other_schema(
    started_cluster_iceberg_no_spark,
):
    """The contract of `test_identity_partition_decimal_widened_across_schemas` for the deletes: a
    position delete file is matched to the data files it may cover by the partition tuple, so a
    delete written after the widening (its manifest declares the partition as `decimal(20, 2)`) has
    to apply to a data file written before it (`decimal(9, 2)`). Were the two decoded into the
    carriers of their own manifests, `defineDeletesSpan` would find no span for the old file and the
    deleted row would silently come back."""
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    identifier = f"{namespace}.t_decimal_widened_delete"
    table = catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(
                field_id=2,
                name="price",
                field_type=DecimalType(9, 2),
                required=False,
            ),
            NestedField(field_id=3, name="val", field_type=StringType(), required=False),
        ),
        location="s3://warehouse-rest/data",
        partition_spec=PartitionSpec(
            PartitionField(
                source_id=2,
                field_id=1000,
                transform=IdentityTransform(),
                name="price",
            )
        ),
    )
    table.append(
        pa.Table.from_pylist(
            [
                {"id": 1, "price": Decimal("1.50"), "val": "a"},
                {"id": 2, "price": Decimal("1.50"), "val": "b"},
            ],
            schema=pa.schema(
                [
                    pa.field("id", pa.int64(), nullable=True),
                    pa.field("price", pa.decimal128(9, 2), nullable=True),
                    pa.field("val", pa.string(), nullable=True),
                ]
            ),
        )
    )

    with table.update_schema() as update:
        update.update_column("price", field_type=DecimalType(20, 2))

    table = catalog.load_table(identifier)
    table.append(
        pa.Table.from_pylist(
            [
                {"id": 3, "price": Decimal("1.50"), "val": "c"},
                {"id": 4, "price": Decimal("1.50"), "val": "d"},
            ],
            schema=pa.schema(
                [
                    pa.field("id", pa.int64(), nullable=True),
                    pa.field("price", pa.decimal128(20, 2), nullable=True),
                    pa.field("val", pa.string(), nullable=True),
                ]
            ),
        )
    )

    data_files = data_file_paths(table)
    assert len(data_files) == 2
    for path in data_files:
        drop_column_from_data_file(started_cluster_iceberg_no_spark, path, "price")

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{identifier}`"

    assert (
        instance.query(f"SELECT id FROM {table_expression} ORDER BY id").strip()
        == "1\n2\n3\n4"
    )

    # One row on each side of the widening. The delete file is written under the current, widened,
    # schema and has to apply to both data files.
    instance.query(
        f"DELETE FROM {table_expression} WHERE id IN (1, 3)",
        settings={
            "allow_insert_into_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )

    # A position delete, not a rewrite of the data files: the two original files are still the
    # data files of the table.
    assert data_file_paths(catalog.load_table(identifier)) == data_files

    assert (
        instance.query(f"SELECT id FROM {table_expression} ORDER BY id").strip()
        == "2\n4"
    )
    for move_to_prewhere in [0, 1]:
        assert (
            instance.query(
                f"SELECT id, val FROM {table_expression} WHERE price = 1.50 ORDER BY id",
                settings={"optimize_move_to_prewhere": move_to_prewhere},
            ).strip()
            == "2\tb\n4\td"
        ), move_to_prewhere


def test_identity_partition_decimal_mixed_manifest_encodings_deletes_and_compaction(
    started_cluster_iceberg_no_spark,
):
    """Two manifests of one table keep the same decimal partition value in two encodings: one as an
    annotated `decimal` (the way ClickHouse writes it), the other as the raw `fixed` of
    `test_identity_partition_decimal_stored_as_raw_fixed`. Everything that matches partition tuples
    between manifests has to see one value:

    - a position delete written by ClickHouse (annotated) has to cover the data file of the raw
      manifest as well (`defineDeletesSpan`);
    - `OPTIMIZE TABLE ... MANIFEST` has to rewrite the two data files as one partition group, and
      the rewritten manifest has to keep the partition value readable.
    """
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    bucket = started_cluster_iceberg_no_spark.minio_bucket
    table_name = "test_identity_partition_mixed_encodings_" + get_uuid_str()

    create_iceberg_table(
        "s3",
        instance,
        table_name,
        started_cluster_iceberg_no_spark,
        "(id Int64, price Decimal(7, 2))",
        format_version=2,
        partition_by="price",
    )
    instance.query(
        f"INSERT INTO {table_name} VALUES (1, 1.50), (2, 1.50)",
        settings={"allow_insert_into_iceberg": 1},
    )
    instance.query(
        f"INSERT INTO {table_name} VALUES (3, 1.50), (4, 1.50)",
        settings={"allow_insert_into_iceberg": 1},
    )

    data_files = table_object_names(started_cluster_iceberg_no_spark, table_name, ".parquet")
    assert len(data_files) == 2
    for key in data_files:
        drop_column_from_data_file(
            started_cluster_iceberg_no_spark, f"s3://{bucket}/{key}", "price"
        )

    # Exactly one of the two data manifests gets the raw encoding.
    manifests_before = current_snapshot_manifests(started_cluster_iceberg_no_spark, table_name)
    assert [manifest.content for manifest in manifests_before] == [ManifestContent.DATA] * 2
    stripped_manifest = manifests_before[0].manifest_path
    if stripped_manifest.startswith("s3://"):
        stripped_manifest = stripped_manifest[len("s3://") :].split("/", 1)[1]
    assert (
        strip_partition_logical_types(
            started_cluster_iceberg_no_spark, f"s3://{bucket}/{stripped_manifest.lstrip('/')}"
        )
        > 0
    )

    table_function = get_creation_expression(
        "s3", table_name, started_cluster_iceberg_no_spark, table_function=True
    )
    assert (
        instance.query(
            f"SELECT id, price FROM {table_function} ORDER BY id",
            settings={"output_format_decimal_trailing_zeros": 1},
        ).strip()
        == "1\t1.50\n2\t1.50\n3\t1.50\n4\t1.50"
    )

    # One row of each manifest: the delete file has to cover both data files.
    instance.query(
        f"DELETE FROM {table_name} WHERE id IN (1, 3)",
        settings={"allow_insert_into_iceberg": 1},
    )
    assert (
        instance.query(f"SELECT id FROM {table_function} ORDER BY id").strip() == "2\n4"
    )

    instance.query(
        f"OPTIMIZE TABLE {table_name} MANIFEST",
        settings={
            "allow_experimental_iceberg_compaction": 1,
            "iceberg_manifest_min_count_to_compact": 2,
            "allow_insert_into_iceberg": 1,
        },
    )

    # The two data files are of one partition and one schema, so they land in one rewritten data
    # manifest; the delete manifest is carried forward.
    manifests_after = current_snapshot_manifests(started_cluster_iceberg_no_spark, table_name)
    assert sorted(manifest.content for manifest in manifests_after) == [
        ManifestContent.DATA,
        ManifestContent.DELETES,
    ], [(manifest.manifest_path, manifest.content) for manifest in manifests_after]

    assert (
        instance.query(
            f"SELECT id, price FROM {table_function} ORDER BY id",
            settings={"output_format_decimal_trailing_zeros": 1},
        ).strip()
        == "2\t1.50\n4\t1.50"
    )
    for move_to_prewhere in [0, 1]:
        assert (
            instance.query(
                f"SELECT id FROM {table_function} WHERE price = 1.50 ORDER BY id",
                settings={"optimize_move_to_prewhere": move_to_prewhere},
            ).strip()
            == "2\n4"
        ), move_to_prewhere
    assert (
        instance.query(f"SELECT id FROM {table_function} WHERE price < 0 ORDER BY id").strip()
        == ""
    )


def decimal_fixed_size(precision):
    """The number of bytes of the Avro `fixed` of an Iceberg `decimal(precision, S)`."""
    size = 1
    while 2 ** (8 * size - 1) <= 10**precision:
        size += 1
    return size


def manifest_partition_encoding(content, partition_name, column_name):
    """The `fixed` size of the partition field `partition_name` in the Avro schema of a manifest
    file and the type of the column `column_name` in the Iceberg schema of its `schema` header."""
    assert content[:4] == b"Obj\x01"
    metadata, _ = read_avro_map_of_bytes(content, 4)

    [column_type] = [
        field["type"]
        for field in json.loads(metadata["schema"])["fields"]
        if field["name"] == column_name
    ]

    def find_fixed_size(node):
        if isinstance(node, list):
            for child in node:
                size = find_fixed_size(child)
                if size is not None:
                    return size
        elif isinstance(node, dict) and node.get("type") == "fixed":
            return node["size"]
        return None

    avro_schema = json.loads(metadata["avro.schema"])
    [data_file] = [field for field in avro_schema["fields"] if field["name"] == "data_file"]
    [partition] = [field for field in data_file["type"]["fields"] if field["name"] == "partition"]
    [partition_field] = [
        field for field in partition["type"]["fields"] if field["name"] == partition_name
    ]
    return find_fixed_size(partition_field["type"]), column_type


def test_identity_partition_decimal_widened_manifest_compaction(
    started_cluster_iceberg_no_spark,
):
    """`OPTIMIZE TABLE ... MANIFEST` keeps the data files of different schemas in different
    manifests, each one carrying the schema of its files in its `schema` header. After widening a
    decimal partition column, the partition value of the manifest of the old schema has to be
    encoded under the old schema (`decimal(9, 2)`, a 4-byte `fixed`), not under the current one
    (`decimal(20, 2)`, a 9-byte `fixed`), even though both are read into one carrier."""
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    identifier = f"{namespace}.t_decimal_widened_compaction"
    table = catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(
                field_id=2,
                name="price",
                field_type=DecimalType(9, 2),
                required=False,
            ),
            NestedField(field_id=3, name="val", field_type=StringType(), required=False),
        ),
        location=f"s3://warehouse-rest/{namespace}",
        partition_spec=PartitionSpec(
            PartitionField(
                source_id=2,
                field_id=1000,
                transform=IdentityTransform(),
                name="price",
            )
        ),
    )
    narrow_arrow_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=True),
            pa.field("price", pa.decimal128(9, 2), nullable=True),
            pa.field("val", pa.string(), nullable=True),
        ]
    )
    # Two appends of one partition per schema, so that compaction has more manifests than it writes.
    for rows in [
        [{"id": 1, "price": Decimal("1.50"), "val": "a"}],
        [{"id": 2, "price": Decimal("1.50"), "val": "b"}],
    ]:
        table.append(pa.Table.from_pylist(rows, schema=narrow_arrow_schema))

    with table.update_schema() as update:
        update.update_column("price", field_type=DecimalType(20, 2))

    table = catalog.load_table(identifier)
    wide_arrow_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=True),
            pa.field("price", pa.decimal128(20, 2), nullable=True),
            pa.field("val", pa.string(), nullable=True),
        ]
    )
    for rows in [
        [{"id": 3, "price": Decimal("1.50"), "val": "c"}],
        [{"id": 4, "price": Decimal("1.50"), "val": "d"}],
    ]:
        table.append(pa.Table.from_pylist(rows, schema=wide_arrow_schema))

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table_expression = f"{CATALOG_NAME}.`{identifier}`"

    expected_rows = "1\t1.50\ta\n2\t1.50\tb\n3\t1.50\tc\n4\t1.50\td"
    assert (
        instance.query(
            f"SELECT id, price, val FROM {table_expression} ORDER BY id",
            settings={"output_format_decimal_trailing_zeros": 1},
        ).strip()
        == expected_rows
    )

    snapshot_before = catalog.load_table(identifier).current_snapshot().snapshot_id
    instance.query(
        f"OPTIMIZE TABLE {table_expression} MANIFEST",
        settings={
            "allow_experimental_iceberg_compaction": 1,
            "iceberg_manifest_min_count_to_compact": 2,
            "allow_insert_into_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )
    table = catalog.load_table(identifier)
    assert table.current_snapshot().snapshot_id != snapshot_before

    # Every rewritten manifest encodes its partition value under the schema of its `schema` header.
    encodings = []
    manifests = table.current_snapshot().manifests(table.io)
    assert len(manifests) == 2, [manifest.manifest_path for manifest in manifests]
    for manifest in manifests:
        assert manifest.content == ManifestContent.DATA
        assert manifest.manifest_path.startswith("s3://"), manifest.manifest_path
        bucket, key = manifest.manifest_path[len("s3://") :].split("/", 1)
        content = read_minio_object(started_cluster_iceberg_no_spark, bucket, key)
        fixed_size, column_type = manifest_partition_encoding(content, "price", "price")
        precision = int(column_type[len("decimal(") :].split(",")[0])
        assert fixed_size == decimal_fixed_size(precision), (manifest.manifest_path, column_type)
        encodings.append((column_type, fixed_size))
    assert sorted(set(encodings)) == [("decimal(20, 2)", 9), ("decimal(9, 2)", 4)], encodings

    assert (
        instance.query(
            f"SELECT id, price, val FROM {table_expression} ORDER BY id",
            settings={"output_format_decimal_trailing_zeros": 1},
        ).strip()
        == expected_rows
    )
    for move_to_prewhere in [0, 1]:
        assert (
            instance.query(
                f"SELECT id FROM {table_expression} WHERE price = 1.50 ORDER BY id",
                settings={"optimize_move_to_prewhere": move_to_prewhere},
            ).strip()
            == "1\n2\n3\n4"
        ), move_to_prewhere

    # A reader that decodes each manifest by its own Avro schema sees the same values.
    assert sorted(
        (row["id"], row["price"]) for row in table.scan().to_arrow().to_pylist()
    ) == [(1, Decimal("1.50")), (2, Decimal("1.50")), (3, Decimal("1.50")), (4, Decimal("1.50"))]


def test_identity_partition_uuid_column(started_cluster_iceberg_no_spark):
    """Iceberg stores a `uuid` partition value as 16 big-endian bytes, and a manifest list summary
    orders its pair of such values by unsigned bytes, which is not the order of ClickHouse `UUID`.
    Byte-wise A < C < B, while ClickHouse sorts them A < B < C, so the summary (A, B) of the third
    manifest below must not exclude C. Every partitioned result is checked against an unpartitioned
    copy of the same rows. The `u` column carries no data file bounds, so only the partition values
    and the summaries take part in pruning."""
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    schema = Schema(
        NestedField(field_id=1, name="u", field_type=UUIDType(), required=False),
        NestedField(field_id=2, name="v", field_type=LongType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(
            source_id=1, field_id=1000, transform=IdentityTransform(), name="u"
        )
    )
    no_bounds = {"write.metadata.metrics.column.u": "none"}

    a = "00000000-0000-0000-0000-000000000001"
    c = "00000000-0000-0000-ffff-ffffffffffff"
    b = "00000001-0000-0000-0000-000000000002"
    x = "00000002-0000-0000-0000-000000000003"
    y = "00000003-0000-0000-0000-000000000004"
    u1 = "11111111-2222-3333-4444-555555555555"
    u2 = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"

    def append(table, rows):
        # pyarrow cannot group its `uuid` extension type in a partitioned append.
        table.append(
            pa.table(
                {
                    "u": pa.array(
                        [uuid.UUID(u).bytes if u else None for u, _ in rows],
                        type=pa.binary(16),
                    ),
                    "v": pa.array([v for _, v in rows], type=pa.int64()),
                }
            )
        )

    def create(name, partition_spec, properties, appends):
        table = catalog.create_table(
            identifier=f"{namespace}.{name}",
            schema=schema,
            location=f"s3://warehouse-rest/{namespace}/{name}",
            partition_spec=partition_spec,
            properties=properties,
        )
        for rows in appends:
            append(table, rows)

    # One manifest per append: point X, point Y, the pair (A, B), and a NULL partition.
    appends = [[(x, 1), (x, 2)], [(y, 3)], [(a, 4), (c, 5), (b, 6)], [(None, 7)]]
    create("t_uuid", spec, no_bounds, appends)
    create("t_uuid_control", PartitionSpec(), no_bounds, appends)
    create("t_uuid_issue", spec, {}, [[(u1, 1), (u1, 2), (u2, 3)]])

    create_clickhouse_iceberg_database(instance, CATALOG_NAME)
    table = f"{CATALOG_NAME}.`{namespace}.t_uuid`"
    control = f"{CATALOG_NAME}.`{namespace}.t_uuid_control`"
    issue_table = f"{CATALOG_NAME}.`{namespace}.t_uuid_issue`"
    settings = {
        "input_format_parquet_filter_push_down": 0,
        "input_format_parquet_bloom_filter_push_down": 0,
        "input_format_parquet_page_filter_push_down": 0,
        "use_iceberg_metadata_files_cache": 0,
    }

    def query(sql):
        return instance.query(sql, settings=settings).strip()

    expected_rows = f"1\t{x}\n2\t{x}\n3\t{y}\n4\t{a}\n5\t{c}\n6\t{b}\n7\t\\N"
    assert query(f"SELECT v, u FROM {control} ORDER BY v") == expected_rows
    assert query(f"SELECT v, u FROM {table} ORDER BY v") == expected_rows

    for condition, expected in [
        (f"u = toUUID('{x}')", 2),
        (f"u = toUUID('{c}')", 1),
        (f"u != toUUID('{x}')", 4),
        (f"u IN (toUUID('{a}'), toUUID('{y}'))", 2),
        (f"u > toUUID('{a}')", 5),
        (f"u < toUUID('{y}')", 4),
        ("u IS NULL", 1),
        ("u IS NOT NULL", 6),
    ]:
        for name in [control, table]:
            assert query(f"SELECT count() FROM {name} WHERE {condition}") == str(
                expected
            ), (
                name,
                condition,
            )

    def pruned_manifests(condition):
        return check_validity_and_get_prunned_files_general(
            instance,
            "t_uuid",
            {"use_iceberg_partition_pruning": 0, **settings},
            {"use_iceberg_partition_pruning": 1, **settings},
            "IcebergPartitionPrunedManifestFiles",
            f"SELECT count() FROM {table} WHERE {condition}",
        )

    # Only the point Y is skipped: the pair (A, B) does not describe a single value.
    assert pruned_manifests(f"u = toUUID('{x}')") == 1
    assert pruned_manifests("u IS NULL") == 2

    assert (
        query(f"SELECT v, u FROM {issue_table} ORDER BY v")
        == f"1\t{u1}\n2\t{u1}\n3\t{u2}"
    )
    assert query(f"SELECT count() FROM {issue_table} WHERE u = toUUID('{u1}')") == "2"
    assert query(f"SELECT count() FROM {issue_table} WHERE u != toUUID('{u1}')") == "1"


NESTED_RETYPE_SCHEMA = Schema(
    NestedField(field_id=1, name="id", field_type=LongType(), required=False),
    NestedField(field_id=2, name="s", field_type=StructType(
        NestedField(field_id=3, name="c", field_type=LongType(), required=False),
        NestedField(field_id=4, name="d", field_type=StringType(), required=False),
    ), required=False),
)

NESTED_RETYPE_ARROW_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=True),
        pa.field(
            "s",
            pa.struct(
                [
                    pa.field("c", pa.int64(), nullable=True),
                    pa.field("d", pa.string(), nullable=True),
                ]
            ),
            nullable=True,
        ),
    ]
)


def test_identity_partition_column_nested_field_retyped(
    started_cluster_iceberg_no_spark,
):
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    location = "nested_retype_" + get_uuid_str()
    catalog = load_catalog_impl(started_cluster_iceberg_no_spark)

    table = catalog.create_table(
        identifier=f"{namespace}.t_nested_retype",
        schema=NESTED_RETYPE_SCHEMA,
        location=f"s3://warehouse-rest/{location}",
        partition_spec=PartitionSpec(
            PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="s.c"),
        ),
    )
    table.append(
        pa.Table.from_pylist(
            [
                {"id": 1, "s": {"c": 2, "d": "two"}},
                {"id": 2, "s": {"c": 10, "d": "ten"}},
            ],
            schema=NESTED_RETYPE_ARROW_SCHEMA,
        )
    )

    files = data_file_paths(table)
    assert len(files) == 2
    for path in files:
        drop_column_from_data_file(started_cluster_iceberg_no_spark, path, "s")

    def table_function(structure):
        declaration = f", structure = '{structure}'" if structure else ""
        return (
            f"icebergS3(s3, filename = '{location}/', format = Parquet,"
            f" url = 'http://minio1:9001/warehouse-rest/'{declaration})"
        )

    retyped = table_function("id Int64, s Tuple(c String, d String)")
    assert (
        instance.query(f"SELECT id, s.c FROM {retyped} ORDER BY id").strip()
        == "1\t2\n2\t10"
    )
    # The bound is a string, so both '2' and '10' sort below '4' while only 2 is below 4: the row set
    # holds only if the comparison runs at the declared type.
    assert (
        instance.query(f"SELECT id FROM {retyped} WHERE s.c < '4' ORDER BY id").strip()
        == "1\n2"
    )
    # Reading with no declaration, and with one that agrees, are the pair: both must be unchanged.
    for structure in ["", "id Int64, s Tuple(c Int64, d String)"]:
        assert (
            instance.query(
                f"SELECT id, s.c FROM {table_function(structure)} ORDER BY id"
            ).strip()
            == "1\t2\n2\t10"
        ), structure


def test_identity_partition_column_retyped_and_absent_from_data_file(
    started_cluster_iceberg_no_spark,
):
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    bucket = started_cluster_iceberg_no_spark.minio_bucket
    table_name = "test_identity_partition_retyped_absent_" + get_uuid_str()

    create_iceberg_table(
        "s3",
        instance,
        table_name,
        started_cluster_iceberg_no_spark,
        "(id Int64, d Date32, n Int64)",
        format_version=2,
        partition_by="(d, n)",
    )
    instance.query(
        f"INSERT INTO {table_name} VALUES (1, '2024-05-17', 42), (2, '2020-01-02', -7)",
        settings={"allow_insert_into_iceberg": 1},
    )

    prefix = f"var/lib/clickhouse/user_files/iceberg_data/default/{table_name}/"
    data_files = [
        object.object_name
        for object in started_cluster_iceberg_no_spark.minio_client.list_objects(
            bucket, prefix, recursive=True
        )
        if object.object_name.endswith(".parquet")
    ]
    assert len(data_files) == 2
    for key in data_files:
        for column in ["d", "n"]:
            drop_column_from_data_file(
                started_cluster_iceberg_no_spark, f"s3://{bucket}/{key}", column
            )

    base = get_creation_expression(
        "s3", table_name, started_cluster_iceberg_no_spark, table_function=True
    )
    # Neither partition column is in the data file, so a read that declined to substitute the
    # manifest value would return the declared type's default rather than the value below.
    retyped = base[:-1] + ", structure = 'id Int64, d Date32, n String')"
    expected = "1\t2024-05-17\t42\n2\t2020-01-02\t-7"
    assert (
        instance.query(f"SELECT id, toString(d), n FROM {retyped} ORDER BY id").strip()
        == expected
    )
    assert (
        instance.query(f"SELECT DISTINCT toTypeName(n) FROM {retyped}").strip()
        == "String"
    )
    assert (
        instance.query(f"SELECT id, toString(d), n FROM {base} ORDER BY id").strip()
        == expected
    )
