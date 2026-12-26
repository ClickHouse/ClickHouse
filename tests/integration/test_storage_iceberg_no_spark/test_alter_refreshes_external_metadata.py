from helpers.iceberg_utils import create_iceberg_table, get_uuid_str

TABLE_ROOT = "/var/lib/clickhouse/user_files/iceberg_data/default"


def attach_second_table(instance, name, path_table):
    """A second ClickHouse table over the same Iceberg table: its metadata goes stale as soon as the
    first one commits, exactly as when another writer changes the table."""
    instance.query(
        f"CREATE TABLE {name} ENGINE = IcebergLocal(local, path = '{TABLE_ROOT}/{path_table}', format = Parquet)"
    )


def test_alter_refreshes_external_metadata(started_cluster_iceberg_no_spark):
    """`ALTER` statements on a data lake table must be validated against the table that is in
    storage now, not against the metadata the table object saw on its last `SELECT`."""
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    writer = "test_alter_refresh_" + get_uuid_str()
    stale = writer + "_stale"

    create_iceberg_table("local", instance, writer, started_cluster_iceberg_no_spark, "(x Int64)")
    instance.query(f"INSERT INTO {writer} VALUES (1), (2)")
    attach_second_table(instance, stale, writer)
    assert instance.query(f"SELECT x FROM {stale} ORDER BY x") == "1\n2\n"

    # The mutation is the first statement on `stale` after the column was added elsewhere.
    instance.query(f"ALTER TABLE {writer} ADD COLUMN z Nullable(Int64)")
    instance.query(f"INSERT INTO {writer} VALUES (3, 7)")
    instance.query(
        f"ALTER TABLE {stale} DELETE WHERE z = 7",
        settings={"mutations_sync": 2},
    )
    assert instance.query(f"SELECT x, z FROM {writer} ORDER BY x") == "1\t\\N\n2\t\\N\n"

    # The schema change is the first statement on `stale` after the column was added elsewhere.
    instance.query(f"ALTER TABLE {writer} ADD COLUMN w Nullable(String)")
    instance.query(f"ALTER TABLE {stale} DROP COLUMN w")
    assert instance.query(f"SELECT * FROM {writer} ORDER BY x FORMAT TSVWithNames") == "x\tz\n1\t\\N\n2\t\\N\n"

    instance.query(f"DROP TABLE {stale}")
