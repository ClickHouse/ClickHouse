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
    attach = "ALTER TABLE {} ATTACH PARTITION 202611 FROM remote('source', default.events)"

    # The same definition of the partition key: every data part gets a partition of the destination table.
    destination.query(
        "CREATE TABLE events_same_key (time DateTime, x UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(time) ORDER BY x"
    )
    destination.query(attach.format("events_same_key"))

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
    destination.query(attach.format("events_new_york"))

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
    error = destination.query_and_get_error(attach.format("events_same_key"))
    assert "cannot get a partition" in error
    assert "name the time zone in the partition key" in error
    assert destination.query("SELECT count() FROM events_same_key") == "2000\n"

    destination.query(attach.format("events_new_york"))
    assert destination.query(
        "SELECT _partition_id, count() FROM events_new_york GROUP BY ALL ORDER BY ALL"
    ) == "202611\t4003\n"


def test_partition_key_with_hidden_time_zone(start_cluster):
    """
    A function can take the time zone of the server for an argument that is not a `DateTime`, in a constant
    expression that is calculated when the table is defined, and inside a lambda. The data part gets the partition
    of the destination table in all these cases, so a condition on the partition key finds its row,
    or it is refused if its partition in the destination table cannot be found.
    """
    for table, column, key, value, has_partition in (
        ("of_string", "v String", "toUnixTimestamp(v)", "'2026-11-15 12:00:00'", True),
        ("of_number", "v UInt64", "fromUnixTimestamp(v, '%Y%m%d')", "1796086800", True),
        # A string that names a time zone, which is not an argument for a time zone.
        ("of_text", "v DateTime", "concat(v, 'UTC')", "1796086800", True),
        # A date and a time of day make a moment of that day in the time zone of the server.
        ("of_date_and_time", "v Date, t Time", "v + t", "'2026-11-15', '12:00:00'", True),
        (
            "of_constant",
            "v UInt64",
            "intDiv(v, toUnixTimestamp('2026-11-15 12:00:00'))",
            "8973720000",
            True,
        ),
        (
            "of_lambda",
            "v Array(String)",
            "arraySum(arrayMap(s -> toUnixTimestamp(s), v))",
            "['2026-11-15 12:00:00']",
            False,
        ),
    ):
        for node in (source, destination):
            node.query(
                f"CREATE TABLE {table} ({column}) ENGINE = MergeTree PARTITION BY {key} ORDER BY tuple()"
            )
        source.query(f"INSERT INTO {table} VALUES ({value})")
        attach = f"ALTER TABLE {table} ATTACH PARTITION ALL FROM remote('source', default.{table})"

        if not has_partition:
            assert "cannot get a partition" in destination.query_and_get_error(attach), table
            assert destination.query(f"SELECT count() FROM {table}") == "0\n", table
            continue

        destination.query(attach)

        # The data part has another partition in the destination table than in the source table.
        partition_id = f"SELECT _partition_id FROM {table}"
        assert destination.query(partition_id) != source.query(partition_id), table
        assert destination.query(
            f"SELECT count() FROM {table} WHERE ({key}) = (SELECT any({key}) FROM {table})"
        ) == "1\n", table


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

    attach = "ALTER TABLE {table} ATTACH PARTITION ALL FROM remote('source', default.{table})"

    error = destination.query_and_get_error(attach.format(table="sorted_by_date"))
    assert "The sorting key has the function `toDate`, which can depend on the time zone of the server" in error
    assert destination.query("SELECT count() FROM sorted_by_date") == "0\n"

    destination.query(attach.format(table="sorted_by_date_of_new_york"))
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
        # The function is in the expression of an `ALIAS` column.
        ("projection_of_alias", "SELECT day, sum(x) GROUP BY day"),
        # The function of `APPLY` is not a node of the query.
        (
            "projection_with_apply",
            "SELECT COLUMNS('^time$') APPLY toDate APPLY groupArray, sum(x)",
        ),
        ("projection_of_columns", "SELECT x, max(time) GROUP BY x"),
    ):
        for node in (source, destination):
            node.query(
                f"CREATE TABLE {table} (time DateTime, day Date ALIAS toDate(time), x UInt64, PROJECTION p ({projection})) "
                "ENGINE = MergeTree ORDER BY tuple()"
            )
        source.query(
            f"INSERT INTO {table} VALUES ('2026-11-30 21:00:00', 1), ('2026-12-01 12:00:00', 2)"
        )

    attach = "ALTER TABLE {table} ATTACH PARTITION ALL FROM remote('source', default.{table})"

    for table in ("projection_with_filter", "projection_of_alias", "projection_with_apply"):
        error = destination.query_and_get_error(attach.format(table=table))
        assert "The projection `p` has the function" in error, table
        assert "which can depend on the time zone of the server" in error, table
        assert destination.query(f"SELECT count() FROM {table}") == "0\n", table

    # The values of an `ALIAS` column are the values of its expression converted to the type of the column,
    # and the conversion of a string to a `DateTime` takes the time zone of the server.
    for node in (source, destination):
        node.query(
            "CREATE TABLE projection_of_typed_alias (s String, ts DateTime ALIAS s, x UInt64, "
            "PROJECTION p (SELECT ts, sum(x) GROUP BY ts)) ENGINE = MergeTree ORDER BY x"
        )
    source.query(
        "INSERT INTO projection_of_typed_alias VALUES ('2026-11-15 12:00:00', 1), ('2026-11-16 12:00:00', 2)"
    )
    error = destination.query_and_get_error(attach.format(table="projection_of_typed_alias"))
    assert (
        "The projection `p` has the conversion of the expression of the column `ts` to its type DateTime, "
        "which can depend on the time zone of the server" in error
    )
    assert destination.query("SELECT count() FROM projection_of_typed_alias") == "0\n"

    # The same with a `DateTime` inside another type, which becomes a text.
    for node in (source, destination):
        node.query(
            "CREATE TABLE projection_of_variant_alias (v Variant(DateTime, UInt32), ts String ALIAS v, x UInt64, "
            "PROJECTION p (SELECT ts, sum(x) GROUP BY ts)) ENGINE = MergeTree ORDER BY x"
        )
    source.query(
        "INSERT INTO projection_of_variant_alias "
        "SELECT CAST(toDateTime('2026-11-15 12:00:00') AS Variant(DateTime, UInt32)), 1"
    )
    error = destination.query_and_get_error(attach.format(table="projection_of_variant_alias"))
    assert (
        "The projection `p` has the conversion of the expression of the column `ts` to its type String, "
        "which can depend on the time zone of the server" in error
    )
    assert destination.query("SELECT count() FROM projection_of_variant_alias") == "0\n"

    destination.query(attach.format(table="projection_of_columns"))
    query = "SELECT x, max(time) FROM projection_of_columns GROUP BY x ORDER BY x"
    assert destination.query(
        query + " SETTINGS force_optimize_projection = 1"
    ) == destination.query(query + " SETTINGS optimize_use_projections = 0")


def test_implicit_index_in_the_time_zone_of_the_server(start_cluster):
    """
    The definition of a table does not show the min-max indexes that `add_minmax_index_for_temporal_columns` adds.
    The data part has the files of such an index of `day Date ALIAS toDate(time)`, calculated with the dates
    of the other time zone, and it is refused. The index of the column `time` itself is accepted.
    """
    for table, columns in (
        ("implicit_index_of_alias", "time DateTime, day Date ALIAS toDate(time), x UInt64"),
        ("implicit_index_of_column", "time DateTime, x UInt64"),
    ):
        for node in (source, destination):
            node.query(
                f"CREATE TABLE {table} ({columns}) ENGINE = MergeTree ORDER BY x "
                "SETTINGS add_minmax_index_for_temporal_columns = 1"
            )
        source.query(f"INSERT INTO {table} (time, x) VALUES ('2026-11-30 21:00:00', 1)")

    attach = "ALTER TABLE {table} ATTACH PARTITION ALL FROM remote('source', default.{table})"

    error = destination.query_and_get_error(attach.format(table="implicit_index_of_alias"))
    assert "has the index `auto_minmax_index_day`, which has the function `toDate`" in error
    assert destination.query("SELECT count() FROM implicit_index_of_alias") == "0\n"

    destination.query(attach.format(table="implicit_index_of_column"))
    query = (
        "SELECT x FROM implicit_index_of_column "
        "WHERE time = (SELECT any(time) FROM implicit_index_of_column) SETTINGS use_skip_indexes = 1"
    )
    assert destination.query(query) == "1\n"


def test_missing_column_in_the_time_zone_of_the_server(start_cluster):
    """
    A data part that was written before a column was added does not have the column: its values are calculated
    by the default expression when the part is read, in the time zone of the server, while a projection
    that was built later keeps the values of the other server. Such a data part is refused,
    and it is accepted when the values of the column are in the part.
    The time zone is taken by a function of the expression, or by the conversion of its value to the type of the column.
    """
    # A mutation of a wide part writes only the files that it changes, so the part stays without the column.
    engine = "ENGINE = MergeTree ORDER BY x SETTINGS min_bytes_for_wide_part = 0"
    projection = "PROJECTION p (SELECT ts, sum(x) GROUP BY ts)"

    for table, column, dependence in (
        (
            "added_with_function",
            "ts UInt64 DEFAULT toUnixTimestamp('2026-11-15 12:00:00')",
            "the function `toUnixTimestamp`",
        ),
        (
            "added_with_conversion",
            "ts DateTime DEFAULT '2026-11-15 12:00:00'",
            "the conversion of the expression of the column `ts` to its type DateTime",
        ),
    ):
        source.query(f"CREATE TABLE {table} (x UInt64) {engine}")
        source.query(f"INSERT INTO {table} VALUES (1), (2)")
        source.query(f"ALTER TABLE {table} ADD COLUMN {column}")
        source.query(f"ALTER TABLE {table} ADD {projection}")
        source.query(
            f"ALTER TABLE {table} MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2"
        )
        destination.query(
            f"CREATE TABLE {table} (x UInt64, {column}, {projection}) {engine}"
        )

        attach = f"ALTER TABLE {table} ATTACH PARTITION ALL FROM remote('source', default.{table})"

        error = destination.query_and_get_error(attach)
        assert "does not have the column `ts`" in error, table
        assert f"{dependence}, which can depend on the time zone of the server" in error, table
        assert destination.query(f"SELECT count() FROM {table}") == "0\n", table

        source.query(
            f"ALTER TABLE {table} MATERIALIZE COLUMN ts SETTINGS mutations_sync = 2"
        )
        destination.query(attach)

        query = f"SELECT toUInt64(ts), sum(x) FROM {table} GROUP BY ts"
        expected = source.query(query)
        assert destination.query(query + " SETTINGS optimize_use_projections = 0") == expected, table
        assert destination.query(query + " SETTINGS force_optimize_projection = 1") == expected, table


def test_share_nested_offsets_of_the_other_server(start_cluster):
    """
    The source server has `share_nested_offsets` disabled for all its tables, so the definitions of its tables
    do not show the setting. Its data parts have the sizes of the arrays of `n.a` and of `n.b` in two streams,
    and a table that shares them reads one stream of another name: such data parts are refused.
    """
    columns = "(id UInt64, `n.a` Array(UInt64), `n.b` Array(UInt64))"
    attach = "ALTER TABLE {table} ATTACH PARTITION ALL FROM remote('source', default.{table})"

    for table, min_bytes_for_wide_part in (
        ("nested_wide", 0),
        ("nested_compact", 10**10),
    ):
        engine = f"ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = {min_bytes_for_wide_part}"
        source.query(f"CREATE TABLE {table} {columns} {engine}")
        source.query(f"INSERT INTO {table} VALUES (1, [10], [20, 30])")

        destination.query(f"CREATE TABLE {table} {columns} {engine}")
        error = destination.query_and_get_error(attach.format(table=table))
        assert "the tables have different share_nested_offsets" in error
        assert destination.query(f"SELECT count() FROM {table}") == "0\n"

        # A table with the same value of the setting gets the data.
        destination.query(f"DROP TABLE {table}")
        destination.query(
            f"CREATE TABLE {table} {columns} {engine}, share_nested_offsets = 0"
        )
        destination.query(attach.format(table=table))
        assert destination.query(f"SELECT * FROM {table}") == "1\t[10]\t[20,30]\n"
