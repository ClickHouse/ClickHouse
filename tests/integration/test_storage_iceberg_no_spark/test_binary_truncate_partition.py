#!/usr/bin/env python3

import uuid

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.io.pyarrow import _dataframe_to_data_files
from pyiceberg.manifest import DataFile, ManifestContent
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import NestedField, Schema
from pyiceberg.transforms import TruncateTransform
from pyiceberg.typedef import Record
from pyiceberg.types import BinaryType, IntegerType, LongType

from helpers.config_cluster import minio_access_key, minio_secret_key
from helpers.iceberg_utils import get_uuid_str

BASE_URL = "http://rest:8181/v1"

WRITE_SETTINGS = {
    "allow_insert_into_iceberg": 1,
    "write_full_path_in_iceberg_metadata": 1,
}

ARROW_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=True),
        pa.field("p", pa.binary(), nullable=True),
    ]
)

# `é` is the two bytes C3 A9: the first two bytes of these values are `é`, their first two code points are `éA`.
ROWS = [(1, b"abc"), (2, b"\xc3\xa9AB"), (3, b"\xc3\xa9AC")]


def load_catalog_impl(started_cluster):
    return load_catalog(
        "demo",
        **{
            "uri": f"http://localhost:{started_cluster.iceberg_rest_catalog_port}",
            "type": "rest",
            "s3.endpoint": f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
            "s3.access-key-id": minio_access_key,
            "s3.secret-access-key": minio_secret_key,
        },
    )


def partition_values(table, content):
    """The partition value, as bytes, of every live file of `content` in the current snapshot."""
    values = []
    for manifest in table.current_snapshot().manifests(table.io):
        if manifest.content != content:
            continue
        for entry in manifest.fetch_manifest_entry(table.io):
            value = entry.data_file.partition[0]
            values.append(value.encode() if isinstance(value, str) else value)
    return sorted(values)


def create_binary_truncate_table(catalog, identifier, namespace):
    return catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="p", field_type=BinaryType(), required=False),
        ),
        location=f"s3://warehouse-rest/{namespace}",
        partition_spec=PartitionSpec(
            PartitionField(
                source_id=2,
                field_id=1000,
                transform=TruncateTransform(2),
                name="p_trunc",
            )
        ),
    )


def create_database(instance):
    database = f"demo_{get_uuid_str()}"
    instance.query(f"""
SET allow_database_iceberg=true;
SET write_full_path_in_iceberg_metadata=1;
CREATE DATABASE {database} ENGINE = DataLakeCatalog('{BASE_URL}', 'minio', '{minio_secret_key}')
SETTINGS catalog_type='rest', warehouse='demo', storage_endpoint='http://minio1:9001/warehouse-rest'
    """)
    return database


def binary_rows(rows):
    return pa.Table.from_pylist(
        [{"id": row[0], "p": row[1]} for row in rows], schema=ARROW_SCHEMA
    )


def append_with_partition(table, arrow_table, *partition_values):
    """Appends `arrow_table` in a data file whose recorded partition is `partition_values`, without column statistics."""
    with table.transaction() as transaction:
        with transaction.update_snapshot().fast_append() as append:
            for data_file in _dataframe_to_data_files(
                table_metadata=table.metadata, df=arrow_table, io=table.io
            ):
                append.append_data_file(
                    DataFile.from_args(
                        _table_format_version=2,
                        content=data_file.content,
                        file_path=data_file.file_path,
                        file_format=data_file.file_format,
                        partition=Record(*partition_values),
                        record_count=data_file.record_count,
                        file_size_in_bytes=data_file.file_size_in_bytes,
                        spec_id=table.spec().spec_id,
                    )
                )


def test_binary_truncate_partition(started_cluster_iceberg_no_spark):
    """`truncate[W]` keeps W bytes of an Iceberg `binary` value and W code points of a `string` value.
    ClickHouse reads both types as `String`, and must truncate a `binary` value by bytes
    when it prunes files by partition and when it writes a partition value."""
    cluster = started_cluster_iceberg_no_spark
    instance = cluster.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(cluster)

    identifier = f"{namespace}.t_binary_truncate"
    table = create_binary_truncate_table(catalog, identifier, namespace)
    # One manifest per append, so that the manifest list has the bounds of one partition for each manifest.
    for row in ROWS:
        table.append(
            pa.Table.from_pylist([{"id": row[0], "p": row[1]}], schema=ARROW_SCHEMA)
        )

    table_expression = f"{create_database(instance)}.`{identifier}`"

    def ids_where(condition, pruning):
        return instance.query(
            f"SELECT arraySort(groupArray(id)) FROM {table_expression} WHERE {condition}",
            settings={"use_iceberg_partition_pruning": pruning},
        ).strip()

    for condition, expected in (
        ("p = unhex('616263')", "[1]"),
        ("p = unhex('C3A94142')", "[2]"),
        ("p IN (unhex('C3A94142'), unhex('C3A94143'))", "[2,3]"),
        ("p >= unhex('C3A94142')", "[2,3]"),
        ("p < unhex('C3A94143')", "[1,2]"),
        ("startsWith(p, unhex('C3A941'))", "[2,3]"),
    ):
        for pruning in (0, 1):
            assert ids_where(condition, pruning) == expected, (condition, pruning)

    assert partition_values(catalog.load_table(identifier), ManifestContent.DATA) == [
        b"ab",
        b"\xc3\xa9",
        b"\xc3\xa9",
    ]

    instance.query(
        f"INSERT INTO {table_expression} SELECT 4, unhex('C3A94144')",
        settings=WRITE_SETTINGS,
    )

    assert partition_values(catalog.load_table(identifier), ManifestContent.DATA) == [
        b"ab",
        b"\xc3\xa9",
        b"\xc3\xa9",
        b"\xc3\xa9",
    ]
    assert ids_where("p = unhex('C3A94144')", 1) == "[4]"

    # A position delete file applies to the data files of its own partition.
    instance.query(
        f"DELETE FROM {table_expression} WHERE id = 2", settings=WRITE_SETTINGS
    )

    assert partition_values(
        catalog.load_table(identifier), ManifestContent.DELETES
    ) == [b"\xc3\xa9"]
    assert ids_where("1", 1) == "[1,3,4]"
    assert sorted(
        row["id"]
        for row in catalog.load_table(identifier).scan().to_arrow().to_pylist()
    ) == [1, 3, 4]


def test_binary_truncate_partition_recorded_by_older_versions(
    started_cluster_iceberg_no_spark,
):
    """Older ClickHouse versions truncated a `binary` value by code points: for `truncate[2]` they recorded `éA` for `éAB`.
    The first two bytes of such a value are the partition value of the spec, so its data file must not be skipped.
    """
    cluster = started_cluster_iceberg_no_spark
    instance = cluster.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(cluster)

    identifier = f"{namespace}.t_binary_truncate_recorded_by_older_versions"
    table = create_binary_truncate_table(catalog, identifier, namespace)
    for row in [(1, b"abc"), (4, b"\xc3\xa9AD")]:
        table.append(
            pa.Table.from_pylist([{"id": row[0], "p": row[1]}], schema=ARROW_SCHEMA)
        )
    append_with_partition(
        catalog.load_table(identifier),
        binary_rows([(2, b"\xc3\xa9AB"), (3, b"\xc3\xa9AC")]),
        b"\xc3\xa9A",
    )

    table_expression = f"{create_database(instance)}.`{identifier}`"

    def ids_where(condition, pruning):
        return instance.query(
            f"SELECT arraySort(groupArray(id)) FROM {table_expression} WHERE {condition}",
            settings={"use_iceberg_partition_pruning": pruning},
        ).strip()

    def scan_ids():
        return sorted(
            row["id"]
            for row in catalog.load_table(identifier).scan().to_arrow().to_pylist()
        )

    for condition, expected in (
        ("p = unhex('C3A94142')", "[2]"),
        ("p = unhex('C3A94144')", "[4]"),
        ("p IN (unhex('C3A94143'), unhex('C3A94144'))", "[3,4]"),
        ("p = unhex('616263')", "[1]"),
    ):
        for pruning in (0, 1):
            assert ids_where(condition, pruning) == expected, (condition, pruning)

    # Both data files of the partition `é` are skipped by the partition of `ab`.
    query_id = f"binary_truncate_pruning_{uuid.uuid4().hex}"
    instance.query(
        f"SELECT count() FROM {table_expression} WHERE p = unhex('616263')",
        query_id=query_id,
    )
    instance.query("SYSTEM FLUSH LOGS")
    assert (
        instance.query(
            f"SELECT ProfileEvents['IcebergPartitionPrunedFiles'] FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        ).strip()
        == "2"
    )

    # A position delete file takes the partition value that its data file records.
    instance.query(
        f"DELETE FROM {table_expression} WHERE p = unhex('C3A94142')",
        settings=WRITE_SETTINGS,
    )
    assert partition_values(
        catalog.load_table(identifier), ManifestContent.DELETES
    ) == [b"\xc3\xa9A"]
    assert ids_where("1", 1) == "[1,3,4]"
    assert scan_ids() == [1, 3, 4]

    instance.query(
        f"ALTER TABLE {table_expression} UPDATE id = 30 WHERE p = unhex('C3A94143')",
        settings=WRITE_SETTINGS,
    )
    table = catalog.load_table(identifier)
    assert partition_values(table, ManifestContent.DATA) == [
        b"ab",
        b"\xc3\xa9",
        b"\xc3\xa9",
        b"\xc3\xa9A",
    ]
    assert partition_values(table, ManifestContent.DELETES) == [
        b"\xc3\xa9A",
        b"\xc3\xa9A",
    ]
    assert ids_where("1", 1) == "[1,4,30]"
    assert scan_ids() == [1, 4, 30]

    instance.query(
        f"DELETE FROM {table_expression} WHERE id = 4", settings=WRITE_SETTINGS
    )
    assert partition_values(
        catalog.load_table(identifier), ManifestContent.DELETES
    ) == [b"\xc3\xa9", b"\xc3\xa9A", b"\xc3\xa9A"]
    assert ids_where("1", 1) == "[1,30]"
    assert scan_ids() == [1, 30]

    # A literal key is not cut: `abc` names no partition of `truncate[2]`.
    instance.query(
        f"ALTER TABLE {table_expression} DROP PARTITION 'abc'", settings=WRITE_SETTINGS
    )
    assert ids_where("1", 1) == "[1,30]"

    # With the width 3 `icebergTruncate` gives `éA`, which names no partition of `truncate[2]`.
    instance.query(
        f"ALTER TABLE {table_expression} DROP PARTITION tuple(icebergTruncate(3, unhex('C3A941')))",
        settings=WRITE_SETTINGS,
    )
    assert ids_where("1", 1) == "[1,30]"
    assert partition_values(catalog.load_table(identifier), ManifestContent.DATA) == [
        b"ab",
        b"\xc3\xa9",
        b"\xc3\xa9",
        b"\xc3\xa9A",
    ]

    # `icebergTruncate` gives the key `éA`. The partition `é` holds the data files of both writers.
    instance.query(
        f"ALTER TABLE {table_expression} DROP PARTITION tuple(icebergTruncate(2, unhex('C3A94130')))",
        settings=WRITE_SETTINGS,
    )
    assert ids_where("1", 1) == "[1]"
    assert scan_ids() == [1]


def test_binary_truncate_partition_with_an_int_field_recorded_by_older_versions(
    started_cluster_iceberg_no_spark,
):
    """A data file of an older version records `éA` for `truncate[2]` of the `binary` value `éA0`.
    It records the 32-bit key 2147483646 for `truncate[10]` of the `int` value -2147483648.
    """
    cluster = started_cluster_iceberg_no_spark
    instance = cluster.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(cluster)

    identifier = f"{namespace}.t_binary_truncate_with_an_int_field"
    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=True),
            pa.field("p", pa.binary(), nullable=True),
            pa.field("i", pa.int32(), nullable=True),
        ]
    )
    table = catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="p", field_type=BinaryType(), required=False),
            NestedField(field_id=3, name="i", field_type=IntegerType(), required=False),
        ),
        location=f"s3://warehouse-rest/{namespace}",
        partition_spec=PartitionSpec(
            PartitionField(
                source_id=2,
                field_id=1000,
                transform=TruncateTransform(2),
                name="p_trunc",
            ),
            PartitionField(
                source_id=3,
                field_id=1001,
                transform=TruncateTransform(10),
                name="i_trunc",
            ),
        ),
    )
    table.append(
        pa.Table.from_pylist([{"id": 1, "p": b"abc", "i": 5}], schema=arrow_schema)
    )
    append_with_partition(
        catalog.load_table(identifier),
        pa.Table.from_pylist(
            [{"id": 2, "p": b"\xc3\xa9A0", "i": -2147483648}], schema=arrow_schema
        ),
        b"\xc3\xa9A",
        2147483646,
    )

    table_expression = f"{create_database(instance)}.`{identifier}`"
    assert (
        instance.query(
            f"SELECT arraySort(groupArray(id)) FROM {table_expression}"
        ).strip()
        == "[1,2]"
    )

    instance.query(
        f"ALTER TABLE {table_expression} DROP PARTITION tuple(icebergTruncate(2, unhex('C3A94130')), 2147483646)",
        settings=WRITE_SETTINGS,
    )
    assert (
        instance.query(
            f"SELECT arraySort(groupArray(id)) FROM {table_expression}"
        ).strip()
        == "[1]"
    )
    assert [
        row["id"]
        for row in catalog.load_table(identifier).scan().to_arrow().to_pylist()
    ] == [1]


def test_binary_truncate_partition_delete_in_a_file_recorded_by_older_versions(
    started_cluster_iceberg_no_spark,
):
    """Older ClickHouse versions recorded `€A` for `truncate[2]` of the `binary` value `€A1`.
    The first two bytes of `€` are not valid UTF-8, and a position delete file records `€A` as its data file does.
    """
    cluster = started_cluster_iceberg_no_spark
    instance = cluster.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    catalog = load_catalog_impl(cluster)

    identifier = f"{namespace}.t_binary_truncate_delete"
    table = create_binary_truncate_table(catalog, identifier, namespace)
    table.append(binary_rows([(1, b"abc")]))
    append_with_partition(
        catalog.load_table(identifier),
        binary_rows([(2, b"\xe2\x82\xacA1"), (3, b"\xe2\x82\xacA2")]),
        b"\xe2\x82\xacA",
    )

    table_expression = f"{create_database(instance)}.`{identifier}`"
    instance.query(
        f"DELETE FROM {table_expression} WHERE id = 2", settings=WRITE_SETTINGS
    )

    table = catalog.load_table(identifier)
    assert partition_values(table, ManifestContent.DELETES) == [b"\xe2\x82\xacA"]
    assert (
        instance.query(
            f"SELECT arraySort(groupArray(id)) FROM {table_expression}"
        ).strip()
        == "[1,3]"
    )
    assert sorted(row["id"] for row in table.scan().to_arrow().to_pylist()) == [1, 3]

    # The new row of `€A2` takes the partition `E2 82`. The delete file of the old row still records `€A`.
    instance.query(
        f"ALTER TABLE {table_expression} UPDATE id = 30 WHERE id = 3",
        settings=WRITE_SETTINGS,
    )
    table = catalog.load_table(identifier)
    assert partition_values(table, ManifestContent.DATA) == [
        b"ab",
        b"\xe2\x82",
        b"\xe2\x82\xacA",
    ]
    assert partition_values(table, ManifestContent.DELETES) == [
        b"\xe2\x82\xacA",
        b"\xe2\x82\xacA",
    ]
    assert (
        instance.query(
            f"SELECT arraySort(groupArray(id)) FROM {table_expression}"
        ).strip()
        == "[1,30]"
    )
    assert sorted(row["id"] for row in table.scan().to_arrow().to_pylist()) == [1, 30]
