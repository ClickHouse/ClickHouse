from helpers.iceberg_utils import (
    create_iceberg_table,
    get_uuid_str,
)


def test_metadata_compression_codec_change(started_cluster_iceberg_no_spark):
    """Every metadata file must be read with the codec that belongs to that file.

    The codec of a metadata file is described by its name, and a table may change it between
    metadata files: `write.metadata.compression-codec` can change, and an external writer may
    pick a different codec altogether. Reopening a `metadata.json` with the codec captured when
    the table object was created made a table that started uncompressed and later got a
    `<V>.gz.metadata.json` unreadable.
    """
    instance = started_cluster_iceberg_no_spark.instances["node1"]

    table_name = "test_metadata_compression_codec_change_" + get_uuid_str()

    create_iceberg_table("local", instance, table_name, started_cluster_iceberg_no_spark, "(x String, y Int64)")
    instance.query(f"INSERT INTO {table_name} VALUES ('a', 1);")

    # Open the table, so the codec of the current, uncompressed metadata file is captured.
    assert instance.query(f"SELECT x, y FROM {table_name} ORDER BY y").strip() == "a\t1"

    instance.query(f"INSERT INTO {table_name} VALUES ('b', 2);")

    # Act as an external writer which writes gzip-compressed metadata: replace the newest
    # metadata file with its compressed equivalent.
    metadata_dir = f"/var/lib/clickhouse/user_files/iceberg_data/default/{table_name}/metadata"
    instance.exec_in_container(
        [
            "bash",
            "-c",
            'cd "$1" && latest=$(ls v*.metadata.json | sort -V | tail -n 1) '
            '&& gzip -c "$latest" > "${latest%.metadata.json}.gz.metadata.json" && rm "$latest"',
            "bash",
            metadata_dir,
        ]
    )

    assert instance.query(f"SELECT x, y FROM {table_name} ORDER BY y").strip() == "a\t1\nb\t2"
