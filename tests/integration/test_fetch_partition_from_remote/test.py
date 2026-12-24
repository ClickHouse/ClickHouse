import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

# Two servers that belong to no common cluster. They differ in what a table does not tell in its definition:
# the time zone of the server and the settings that the server has for all its `MergeTree` tables.
source = cluster.add_instance("source", main_configs=["configs/source.xml"])
destination = cluster.add_instance(
    "destination", main_configs=["configs/destination.xml"]
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_partition_key_in_the_time_zone_of_the_server(start_cluster):
    """
    `toYYYYMM(time)` over a `DateTime` without a time zone is calculated in the time zone of the server,
    so the same definition of the partition key gives other partitions on the other server:
    the data parts that are fetched get the partitions of the destination table.
    """
    source.query(
        "CREATE TABLE events (time DateTime, x UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(time) ORDER BY x"
    )
    source.query("SYSTEM STOP MERGES events")

    # The middle of November on both servers.
    source.query(
        "INSERT INTO events SELECT toDateTime('2026-11-15 12:00:00') + number, number FROM numbers(1000)"
    )
    # The last hours of November in New York, which are the first hours of December in UTC.
    source.query(
        "INSERT INTO events SELECT toDateTime('2026-11-30 21:00:00') + number, 1000 + number FROM numbers(1000)"
    )
    assert source.query(
        "SELECT _partition_id, count() FROM events GROUP BY ALL ORDER BY ALL"
    ) == "202611\t2000\n"

    checksum = "SELECT count(), sum(x), sum(toUnixTimestamp(time)) FROM {}"
    fetch = "ALTER TABLE {} FETCH PARTITION 202611 FROM remote('source', default.events)"

    # The same definition of the partition key: every data part gets a partition of the destination table.
    destination.query(
        "CREATE TABLE events_same_key (time DateTime, x UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(time) ORDER BY x"
    )
    destination.query(fetch.format("events_same_key"))

    assert destination.query(
        "SELECT _partition_id, toYYYYMM(time) AS month, count() FROM events_same_key GROUP BY ALL ORDER BY ALL"
    ) == "202611\t202611\t1000\n202612\t202612\t1000\n"
    assert destination.query(checksum.format("events_same_key")) == source.query(
        checksum.format("events")
    )

    # The time zone is named in the partition key of the destination table: the partitions are the ones of the source table.
    destination.query(
        "CREATE TABLE events_new_york (time DateTime, x UInt64) ENGINE = MergeTree "
        "PARTITION BY toYYYYMM(time, 'America/New_York') ORDER BY x"
    )
    destination.query(fetch.format("events_new_york"))

    assert destination.query(
        "SELECT _partition_id, count() FROM events_new_york GROUP BY ALL ORDER BY ALL"
    ) == "202611\t2000\n"
    assert destination.query(checksum.format("events_new_york")) == source.query(
        checksum.format("events")
    )

    # A data part with rows of November and of December in UTC has no partition in the table with the same key,
    # and nothing of the partition is attached to it.
    source.query(
        "INSERT INTO events SELECT toDateTime('2026-11-30 18:00:00') + number * 3600, 2000 + number FROM numbers(3)"
    )
    error = destination.query_and_get_error(fetch.format("events_same_key"))
    assert "cannot get a partition" in error
    assert "name the time zone in the partition key" in error
    assert destination.query("SELECT count() FROM events_same_key") == "2000\n"

    destination.query(fetch.format("events_new_york"))
    assert destination.query(
        "SELECT _partition_id, count() FROM events_new_york GROUP BY ALL ORDER BY ALL"
    ) == "202611\t4003\n"

    # A string becomes a moment in the time zone of the server as well: the partition is the one of the destination table,
    # and a condition on the partition key finds the row.
    for node in (source, destination):
        node.query(
            "CREATE TABLE strings (s String, x UInt64) ENGINE = MergeTree PARTITION BY toUnixTimestamp(s) ORDER BY x"
        )
    source.query("INSERT INTO strings VALUES ('2026-11-15 12:00:00', 1)")
    destination.query(
        "ALTER TABLE strings FETCH PARTITION ALL FROM remote('source', default.strings)"
    )
    assert destination.query(
        "SELECT _partition_id = toString(toUnixTimestamp(s)) FROM strings"
    ) == "1\n"
    assert destination.query(
        "SELECT count() FROM strings WHERE toUnixTimestamp(s) = toUnixTimestamp('2026-11-15 12:00:00')"
    ) == "1\n"


def test_sorting_key_in_the_time_zone_of_the_server(start_cluster):
    """
    The data parts of a table with `ORDER BY toDate(time)` are sorted by the dates of the time zone of its server,
    which a server with another time zone cannot read: such data parts are refused.
    They are accepted if the sorting key names the time zone.
    """
    for table, date in (
        ("sorted_by_date", "toDate(time)"),
        ("sorted_by_date_of_new_york", "toDate(time, 'America/New_York')"),
    ):
        for node in (source, destination):
            node.query(
                f"CREATE TABLE {table} (time DateTime, x UInt64) ENGINE = MergeTree ORDER BY ({date}, x)"
            )
        source.query(
            f"INSERT INTO {table} SELECT toDateTime('2026-11-30 12:00:00') + number * 3600, number FROM numbers(24)"
        )

    fetch = "ALTER TABLE {table} FETCH PARTITION ALL FROM remote('source', default.{table})"

    error = destination.query_and_get_error(fetch.format(table="sorted_by_date"))
    assert "The sorting key of the source table can depend on the time zone of the server" in error
    assert destination.query("SELECT count() FROM sorted_by_date") == "0\n"

    destination.query(fetch.format(table="sorted_by_date_of_new_york"))
    query = "SELECT count(), sum(x) FROM sorted_by_date_of_new_york WHERE toDate(time, 'America/New_York') = '2026-11-30'"
    assert destination.query(query) == "12\t66\n"
    assert destination.query(query) == source.query(query)


def test_projection_in_the_time_zone_of_the_server(start_cluster):
    """
    A projection keeps the rows that its `WHERE` has chosen and the values of its expressions,
    which are other ones in another time zone: a projection with functions is refused,
    and a projection of columns and aggregate functions is not.
    """
    for table, projection in (
        (
            "projection_with_filter",
            "SELECT x, time WHERE toDate(time) = '2026-12-01' ORDER BY x",
        ),
        ("projection_of_columns", "SELECT x, max(time) GROUP BY x"),
    ):
        for node in (source, destination):
            node.query(
                f"CREATE TABLE {table} (time DateTime, x UInt64, PROJECTION p ({projection})) "
                "ENGINE = MergeTree ORDER BY tuple()"
            )
        source.query(
            f"INSERT INTO {table} VALUES ('2026-11-30 21:00:00', 1), ('2026-12-01 12:00:00', 2)"
        )

    fetch = "ALTER TABLE {table} FETCH PARTITION ALL FROM remote('source', default.{table})"

    error = destination.query_and_get_error(fetch.format(table="projection_with_filter"))
    assert "The projection `p` of the source table can depend on the time zone of the server" in error
    assert destination.query("SELECT count() FROM projection_with_filter") == "0\n"

    destination.query(fetch.format(table="projection_of_columns"))
    query = "SELECT x, max(time) FROM projection_of_columns GROUP BY x ORDER BY x"
    assert destination.query(
        query + " SETTINGS force_optimize_projection = 1"
    ) == destination.query(query + " SETTINGS optimize_use_projections = 0")


def test_share_nested_offsets_of_the_other_server(start_cluster):
    """
    The source server has `share_nested_offsets` disabled for all its tables, so the definitions of its tables
    do not show the setting. Its data parts have the sizes of the arrays of `n.a` and of `n.b` in two streams,
    and a table that shares them reads one stream of another name: such data parts are refused.
    """
    columns = "(id UInt64, `n.a` Array(UInt64), `n.b` Array(UInt64))"
    fetch = "ALTER TABLE {table} FETCH PARTITION ALL FROM remote('source', default.{table})"

    for table, min_bytes_for_wide_part in (
        ("nested_wide", 0),
        ("nested_compact", 10**10),
    ):
        engine = f"ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = {min_bytes_for_wide_part}"
        source.query(f"CREATE TABLE {table} {columns} {engine}")
        source.query(f"INSERT INTO {table} VALUES (1, [10], [20, 30])")

        destination.query(f"CREATE TABLE {table} {columns} {engine}")
        error = destination.query_and_get_error(fetch.format(table=table))
        assert "the tables have different share_nested_offsets" in error
        assert destination.query(f"SELECT count() FROM {table}") == "0\n"

        # A table with the same value of the setting gets the data.
        destination.query(f"DROP TABLE {table}")
        destination.query(
            f"CREATE TABLE {table} {columns} {engine}, share_nested_offsets = 0"
        )
        destination.query(fetch.format(table=table))
        assert destination.query(f"SELECT * FROM {table}") == "1\t[10]\t[20,30]\n"
