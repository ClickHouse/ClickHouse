import pytest

from helpers.iceberg_utils import (
    create_iceberg_table,
    default_download_directory,
    get_uuid_str,
)


@pytest.mark.parametrize("storage_type", ["s3", "local"])
def test_writes_low_cardinality(started_cluster_iceberg_with_spark, storage_type):
    instance = started_cluster_iceberg_with_spark.instances["node1"]
    spark = started_cluster_iceberg_with_spark.spark_session
    table_name = "test_writes_low_cardinality_" + storage_type + "_" + get_uuid_str()

    create_iceberg_table(
        storage_type,
        instance,
        table_name,
        started_cluster_iceberg_with_spark,
        "(i Int32, s LowCardinality(String), n LowCardinality(Nullable(String)), a Array(LowCardinality(String)))",
        2,
    )

    instance.query(
        f"INSERT INTO {table_name} VALUES (1, 'a', 'x', ['p', 'q']), (2, 'b', NULL, []), (3, 'a', 'x', ['p'])",
        settings={"allow_insert_into_iceberg": 1},
    )

    assert (
        instance.query(f"SELECT * FROM {table_name} ORDER BY i")
        == "1\ta\tx\t['p','q']\n2\tb\t\\N\t[]\n3\ta\tx\t['p']\n"
    )

    # The types are read back from the Iceberg metadata, not from the definition of the table.
    instance.query(f"DETACH TABLE {table_name}")
    instance.query(f"ATTACH TABLE {table_name}")
    assert (
        instance.query(f"SELECT toTypeName(s), toTypeName(n), toTypeName(a) FROM {table_name} LIMIT 1")
        == "LowCardinality(String)\tLowCardinality(Nullable(String))\tArray(LowCardinality(String))\n"
    )
    assert instance.query(f"SELECT count() FROM {table_name} WHERE s = 'a'") == "2\n"

    # Another engine sees the columns with the plain types and does not mind the table property of ClickHouse.
    path = f"/var/lib/clickhouse/user_files/iceberg_data/default/{table_name}"
    default_download_directory(started_cluster_iceberg_with_spark, storage_type, f"{path}/", f"{path}/")

    table = spark.read.format("iceberg").load(path)
    assert dict(table.dtypes) == {
        "i": "int",
        "s": "string",
        "n": "string",
        "a": "array<string>",
    }
    rows = [tuple(row) for row in table.orderBy("i").collect()]
    assert rows == [
        (1, "a", "x", ["p", "q"]),
        (2, "b", None, []),
        (3, "a", "x", ["p"]),
    ]
    assert [row["i"] for row in table.filter("s = 'a'").orderBy("i").collect()] == [1, 3]
