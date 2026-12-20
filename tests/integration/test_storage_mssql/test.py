import pytest

from helpers.cluster import ClickHouseCluster, is_arm
from helpers.config_cluster import mssql_pass, mssql_user

# The `MSSQL` table engine and the `mssql` table function with a real Microsoft SQL Server.
# The protocol is tested in detail with a fake server in the stateless tests (`*_mssql_*`);
# this is what only a real server tells: its login and encryption, its data types and code pages,
# its comparisons (the conditions that are sent to it must not change the result), and its bulk load.

# Microsoft publishes SQL Server for Linux for x86-64 only.
if is_arm():
    pytestmark = pytest.mark.skip(reason="There is no SQL Server for ARM")

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", user_configs=["configs/users.xml"], with_mssql=True)

DATABASE = "clickhouse_test"
UTC = {"session_timezone": "UTC"}


def mssql(table, settings="trust_server_certificate = 1", user=mssql_user, password=mssql_pass):
    """The `mssql` table function for a table (`'name'`) or for a query (`query('...')`)."""
    arguments = f"'{cluster.mssql_host}:{cluster.mssql_internal_port}', '{DATABASE}', {table}, '{user}', '{password}'"
    if settings:
        arguments += f", SETTINGS {settings}"
    return f"mssql({arguments})"


def execute(statement, database=DATABASE):
    """Runs a statement in SQL Server and returns the rows of its result, if it has one."""
    connection = cluster.get_mssql_connection(database=database)
    try:
        cursor = connection.cursor()
        cursor.execute(statement)
        return cursor.fetchall() if cursor.description else []
    finally:
        connection.close()


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        execute(f"IF DB_ID('{DATABASE}') IS NULL CREATE DATABASE {DATABASE}", database="master")
        yield cluster
    finally:
        cluster.shutdown()


def test_data_types(started_cluster):
    execute("IF OBJECT_ID('dbo.types') IS NOT NULL DROP TABLE dbo.types")
    execute(
        """
        CREATE TABLE dbo.types (
            id int NOT NULL PRIMARY KEY,
            c_tinyint tinyint NULL, c_smallint smallint NULL, c_bigint bigint NULL, c_bit bit NULL,
            c_real real NULL, c_float float NULL, c_smallmoney smallmoney NULL, c_money money NULL,
            c_decimal decimal(38, 10) NULL,
            c_date date NULL, c_time time(7) NULL, c_datetime2 datetime2(7) NULL, c_datetimeoffset datetimeoffset(7) NULL,
            c_datetime datetime NULL, c_smalldatetime smalldatetime NULL, c_guid uniqueidentifier NULL,
            c_char char(4) NULL, c_varchar varchar(100) NULL, c_nvarchar nvarchar(100) NULL,
            c_cyrillic varchar(100) COLLATE Cyrillic_General_CI_AS NULL,
            c_japanese varchar(100) COLLATE Japanese_CI_AS NULL,
            c_utf8 varchar(100) COLLATE Latin1_General_100_CI_AS_SC_UTF8 NULL,
            c_varchar_max varchar(max) NULL, c_nvarchar_max nvarchar(max) NULL,
            c_binary binary(4) NULL, c_varbinary_max varbinary(max) NULL,
            c_text text NULL, c_ntext ntext NULL, c_image image NULL, c_xml xml NULL,
            c_geography geography NULL, c_rowversion rowversion
        )
        """
    )
    execute(
        """
        INSERT INTO dbo.types (id, c_tinyint, c_smallint, c_bigint, c_bit, c_real, c_float, c_smallmoney, c_money, c_decimal,
            c_date, c_time, c_datetime2, c_datetimeoffset, c_datetime, c_smalldatetime, c_guid,
            c_char, c_varchar, c_nvarchar, c_cyrillic, c_japanese, c_utf8, c_varchar_max, c_nvarchar_max,
            c_binary, c_varbinary_max, c_text, c_ntext, c_image, c_xml, c_geography)
        VALUES
        (1, 255, -32768, -9223372036854775808, 1, 1.5, -2.25, -214748.3648, 922337203685477.5807, -1234567890123456789012345678.0123456789,
            '0001-01-01', '23:59:59.9999999', '9999-12-31 23:59:59.9999999', '2024-02-29 23:30:00.1234567 +05:30',
            '1753-01-01T00:00:00.003', '2079-06-06T23:59:00', '01234567-89ab-cdef-0123-456789abcdef',
            'ab', N'€ café', N'Ünïcödé 😀', N'Привет', N'日本語', N'Grüße, 世界',
            REPLICATE(CAST('é' AS varchar(max)), 20000), REPLICATE(CAST(N'😀' AS nvarchar(max)), 20000),
            0xDEAD, CAST(REPLICATE(CAST('x' AS varchar(max)), 100000) AS varbinary(max)),
            'legacy ü', N'legacy 世界', 0xFF00FF, N'<a>ü</a>', geography::Point(47.65, -122.34, 4326)),
        (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
        """
    )

    types = mssql("'types'")
    assert node.query(f"DESCRIBE TABLE {types}").replace("\t\t\t\t\t\n", "\n") == (
        "id\tInt32\n"
        "c_tinyint\tNullable(UInt8)\n"
        "c_smallint\tNullable(Int16)\n"
        "c_bigint\tNullable(Int64)\n"
        "c_bit\tNullable(Bool)\n"
        "c_real\tNullable(Float32)\n"
        "c_float\tNullable(Float64)\n"
        "c_smallmoney\tNullable(Decimal(10, 4))\n"
        "c_money\tNullable(Decimal(19, 4))\n"
        "c_decimal\tNullable(Decimal(38, 10))\n"
        "c_date\tNullable(Date32)\n"
        "c_time\tNullable(Time64(7))\n"
        "c_datetime2\tNullable(DateTime64(7, \\'UTC\\'))\n"
        "c_datetimeoffset\tNullable(DateTime64(7, \\'UTC\\'))\n"
        "c_datetime\tNullable(DateTime64(3, \\'UTC\\'))\n"
        "c_smalldatetime\tNullable(DateTime64(0, \\'UTC\\'))\n"
        "c_guid\tNullable(UUID)\n"
        "c_char\tNullable(String)\n"
        "c_varchar\tNullable(String)\n"
        "c_nvarchar\tNullable(String)\n"
        "c_cyrillic\tNullable(String)\n"
        "c_japanese\tNullable(String)\n"
        "c_utf8\tNullable(String)\n"
        "c_varchar_max\tNullable(String)\n"
        "c_nvarchar_max\tNullable(String)\n"
        "c_binary\tNullable(String)\n"
        "c_varbinary_max\tNullable(String)\n"
        "c_text\tNullable(String)\n"
        "c_ntext\tNullable(String)\n"
        "c_image\tNullable(String)\n"
        "c_xml\tNullable(String)\n"
        "c_geography\tNullable(String)\n"
        "c_rowversion\tString\n"
    )

    assert node.query(
        f"""
        SELECT id, c_tinyint, c_smallint, c_bigint, c_bit, c_real, c_float, c_smallmoney, c_money, c_decimal,
            c_date, c_time, c_datetime2, c_datetimeoffset, c_datetime, c_smalldatetime, c_guid,
            c_char, c_varchar, c_nvarchar, c_cyrillic, c_japanese, c_utf8,
            length(c_varchar_max), c_varchar_max = repeat('é', 20000), length(c_nvarchar_max), c_nvarchar_max = repeat('😀', 20000),
            hex(c_binary), length(c_varbinary_max), c_text, c_ntext, hex(c_image), c_xml, hex(c_geography), length(c_rowversion)
        FROM {types} ORDER BY id FORMAT TSV
        """,
        settings=UTC,
    ) == (
        "1\t255\t-32768\t-9223372036854775808\ttrue\t1.5\t-2.25\t-214748.3648\t922337203685477.5807\t-1234567890123456789012345678.0123456789\t"
        "0001-01-01\t23:59:59.9999999\t9999-12-31 23:59:59.9999999\t2024-02-29 18:00:00.1234567\t1753-01-01 00:00:00.003\t2079-06-06 23:59:00\t"
        "01234567-89ab-cdef-0123-456789abcdef\tab  \t€ café\tÜnïcödé 😀\tПривет\t日本語\tGrüße, 世界\t"
        "40000\t1\t80000\t1\tDEAD0000\t100000\tlegacy ü\tlegacy 世界\tFF00FF\t<a>ü</a>\tE6100000010C3333333333D34740F6285C8FC2955EC0\t8\n"
        "2\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t"
        "\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t8\n"
    )

    # A date and time without a time zone is the same text and the same point in time in a session with any time zone.
    for time_zone in ("Asia/Tokyo", "America/New_York"):
        assert node.query(
            f"SELECT c_datetime2, c_datetime, c_smalldatetime, c_datetimeoffset, toUnixTimestamp64Milli(c_datetimeoffset) FROM {types} WHERE id = 1",
            settings={"session_timezone": time_zone},
        ) == "9999-12-31 23:59:59.9999999\t1753-01-01 00:00:00.003\t2079-06-06 23:59:00\t2024-02-29 18:00:00.1234567\t1709229600123\n"

    # The structure of a query, and a type that is not supported.
    aggregated = mssql("query('SELECT COUNT(*) AS n, MAX(c_bigint) AS m FROM dbo.types')")
    assert node.query(f"SELECT * FROM {aggregated}") == "2\t-9223372036854775808\n"
    variant = mssql("query('SELECT CAST(1 AS sql_variant) AS v')")
    assert "NOT_IMPLEMENTED" in node.query_and_get_error(f"SELECT * FROM {variant}")

    # A query is sent to SQL Server as it is, not inside a subquery: it may be what Transact-SQL does not accept there,
    # or a call of a procedure. SQL Server describes the result of a query like it describes the table,
    # and the columns are found in the result by their names.
    whole = mssql("query('SELECT * FROM dbo.types')")
    assert node.query(f"DESCRIBE TABLE {whole}") == node.query(f"DESCRIBE TABLE {types}")
    assert node.query(f"SELECT c_nvarchar, id FROM {whole} ORDER BY id") == "Ünïcödé 😀\t1\n\\N\t2\n"
    ordered = mssql("query('WITH t AS (SELECT id, c_bit FROM dbo.types) SELECT c_bit, id FROM t ORDER BY id DESC OPTION (MAXDOP 1);')")
    assert node.query(f"SELECT * FROM {ordered}") == "\\N\t2\ntrue\t1\n"
    execute("IF OBJECT_ID('dbo.get_types') IS NOT NULL DROP PROCEDURE dbo.get_types")
    execute("CREATE PROCEDURE dbo.get_types @id int AS SELECT id, c_guid FROM dbo.types WHERE id = @id")
    procedure = mssql("query('EXEC dbo.get_types @id = 1')")
    assert node.query(f"SELECT * FROM {procedure}") == "1\t01234567-89ab-cdef-0123-456789abcdef\n"
    # SQL Server refuses a long expression, and a query of many lines is not one for it.
    many_lines = mssql("query('SELECT COUNT(*) AS n FROM dbo.types" + "\n-- a line" * 5000 + "')")
    assert node.query(f"SELECT * FROM {many_lines}") == "2\n"

    # SQL Server cannot describe a batch that reads a temporary table, and it is read by a table with declared columns.
    # A column that is not declared is skipped, whatever its type is.
    temporary = "SELECT c_xml, CAST(c_tinyint AS sql_variant) AS v, id, c_nvarchar_max INTO #t FROM dbo.types; SELECT * FROM #t"
    described = mssql(f"query('{temporary}')")
    assert "error 11525" in node.query_and_get_error(f"SELECT * FROM {described}")
    node.query("DROP TABLE IF EXISTS types_declared")
    node.query(
        f"""
        CREATE TABLE types_declared (id Int64)
        ENGINE = MSSQL('{cluster.mssql_host}:{cluster.mssql_internal_port}', '{DATABASE}', query('{temporary}'), '{mssql_user}', '{mssql_pass}')
        SETTINGS trust_server_certificate = 1
        """
    )
    assert node.query("SELECT id FROM types_declared ORDER BY id") == "1\n2\n"
    node.query("DROP TABLE types_declared")


def test_conditions(started_cluster):
    """A condition over the table, which may be sent to SQL Server, selects the same rows as the same condition
    over a query, which is never sent."""
    execute("IF OBJECT_ID('dbo.conditions') IS NOT NULL DROP TABLE dbo.conditions")
    execute(
        """
        CREATE TABLE dbo.conditions (id int NOT NULL PRIMARY KEY, name nvarchar(100) NULL, code varchar(20) NULL,
            created datetime NULL, updated datetime2(3) NULL, d date NULL, amount decimal(18, 2) NULL, flag bit NULL, g uniqueidentifier NULL)
        """
    )
    execute(
        """
        INSERT INTO dbo.conditions VALUES
        (1, N'one', 'one', '2024-01-01T00:00:00', '2024-01-01 00:00:00', '2024-01-01', 1.10, 1, '00000000-0000-0000-0000-000000000001'),
        (2, N'TWO', 'TWO', '2024-01-02T00:00:00.003', '2024-01-02 00:00:00.003', '2024-01-02', 2.20, 0, 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
        (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
        (4, N'four  ', 'four  ', '2024-01-04T12:00:00.997', '2024-01-04 12:00:00.997', '2024-01-04', 4.40, 1, '10000000-0000-0000-0000-000000000000'),
        (5, N'fünf', 'f?nf', '2024-01-05T23:59:59', '2024-01-05 23:59:59', '2024-01-05', 5.50, 0, '00000000-0000-0000-0000-0000000000ff'),
        (6, N'before', 'before', '2024-03-10T01:30:00', '2024-03-10 01:30:00', '2024-03-10', 0, 0, NULL),
        (7, N'skipped', 'skipped', '2024-03-10T02:30:00', '2024-03-10 02:30:00', '2024-03-10', 0, 0, NULL),
        (8, N'after', 'after', '2024-03-10T03:30:00', '2024-03-10 03:30:00', '2024-03-10', 0, 0, NULL),
        (9, N'repeated', 'repeated', '2024-11-03T01:30:00', '2024-11-03 01:30:00', '2024-11-03', 0, 0, NULL)
        """
    )

    conditions = [
        "id > 2", "id IN (1, 3, 5)", "NOT (id = 3)", "id != 3 OR name IS NULL", "id > 2.5",
        # The collation of SQL Server ignores the case and the trailing spaces.
        "name = 'two'", "name = 'TWO'", "name = 'four'", "name = 'four  '", "name = 'fünf'", "name IN ('one', 'two', 'fünf')",
        "name != 'one'", "NOT (name = 'one')", "name > 'a'", "name LIKE 'f%'", "name IS NOT NULL",
        "code = 'f?nf'", "code = 'fünf'", "code = 'two'",
        # `datetime` is counted in 1/300 of a second.
        "created = '2024-01-02 00:00:00.003'", "created > '2024-01-02 00:00:00.003'", "created >= '2024-01-02 00:00:00.002'",
        "created > '2024-01-02 00:00:00.002'", "created < '2024-01-04 12:00:00.998'", "created <= '2024-01-04 12:00:00.997'",
        "created >= '2024-01-04'", "created > toDateTime64('2024-01-04 12:00:00.9965', 4)", "created < now()",
        "updated > '2024-01-02 00:00:00.0025'", "updated >= '2024-01-04 12:00:00.997'", "updated < toDateTime('2024-01-05 00:00:00', 'Asia/Tokyo')",
        # A constant of a date and time type is a point in time, in any place of a condition.
        "updated = toDateTime64('2024-01-04 12:00:00.997', 3)", "updated = toDateTime64('2024-01-04 12:00:00.997', 3, 'UTC')",
        "updated IN (toDateTime64('2024-01-04 12:00:00.997', 3), toDateTime64('2024-01-01 00:00:00', 3, 'UTC'))",
        "updated NOT IN (toDateTime64('2024-01-04 21:00:00.997', 3, 'Asia/Tokyo'), toDateTime('2024-01-05 23:59:59'))",
        "(id, updated) = (4, toNullable(toDateTime64('2024-01-04 12:00:00.997', 3, 'UTC')))", "updated = '2024-01-04T12:00:00.997Z'",
        "created >= toDateTime('2024-01-04 07:00:00', 'America/New_York')", "created BETWEEN toDateTime('2024-01-02 00:00:00') AND now()",
        "d = '2024-01-02'", "d <= toDate('2024-01-04')", "d < toDateTime('2024-01-04 00:00:01')", "d IN ('2024-01-01', '2024-01-05')",
        "amount = 2.2", "amount >= 2.20", "amount < 4.4::Decimal(18, 2)", "amount IN (1.1, 5.5)", "amount > 3",
        "flag", "flag = 1", "NOT flag", "flag != true",
        "g = '00000000-0000-0000-0000-0000000000FF'", "g != 'ffffffff-ffff-ffff-ffff-ffffffffffff'", "g > '00000000-0000-0000-0000-000000000002'",
        # The rows 6 to 9 have local times around the changes of the offset of the time zone of New York: in March
        # the times from 02:00 to 03:00 are skipped (ClickHouse reads them as other points in time), in November
        # the times from 01:00 to 02:00 repeat. A point in time is not compared like a local time there.
        "updated = '2024-03-10 01:30:00'", "updated = '2024-03-10 03:30:00'", "updated != '2024-03-10 01:30:00'",
        "updated IN ('2024-03-10 01:30:00', '2024-01-01 00:00:00')", "updated < '2024-03-10 01:45:00'", "updated <= '2024-03-10 01:30:00'",
        "updated >= '2024-03-10 03:00:00'", "updated > '2024-03-10 01:30:00'", "NOT (updated < '2024-03-10 01:45:00')",
        "updated > '2024-03-08 12:00:00' AND updated < '2024-03-12 12:00:00'", "updated < '2024-03-09 02:30:00' OR updated > '2024-03-11 02:30:00'",
        "updated = '2024-11-03 01:30:00'", "updated > '2024-11-03 01:00:00'", "updated <= '2024-11-03 01:30:00'", "updated < '2024-11-03 02:00:00'",
        "created = '2024-03-10 01:30:00'", "created < '2024-03-10 03:00:00'", "created >= '2024-11-03 01:30:00'",
        # The same with the constant on the left.
        "'2024-03-10 01:30:00' < updated", "'2024-03-10 01:45:00' >= updated", "NOT ('2024-03-10 03:30:00' <= updated)", "'2024-11-03 01:30:00' > created",
        # A `NULL` is read as the default value of the type if the column is not `Nullable`: the row 3 matches then.
        "amount = 0", "amount < 1", "amount != 0", "name = ''", "name IN ('', 'one')", "name IS NULL", "name IS NOT NULL", "code = ''",
        "d = '1970-01-01'", "d < '2024-01-02'", "updated = '1970-01-01 00:00:00'", "updated < '2024-01-02 00:00:00'",
        "g = '00000000-0000-0000-0000-000000000000'", "flag = 0", "isNull(amount > 3)", "isNotNull(name = 'one')", "id = 3 AND amount = 0",
        # Transact-SQL has no boolean type: a constant is not a condition there, and a condition is not a value.
        "id > 2 AND true", "id < 2 OR false", "NOT (id > 2 OR false)", "id > 2 AND 1", "id < 2 OR 0", "id > 2 AND 2",
        "id > 2 OR NULL", "id > 2 AND NULL", "(id > 2) = (id < 5)", "(id > 2) = 1", "id > 2 AND flag",
    ]

    table = mssql("'conditions'")
    query = mssql("query('SELECT * FROM dbo.conditions')")
    for condition in conditions:
        for time_zone in ("UTC", "America/New_York"):
            for use_nulls in (1, 0):
                settings = {"session_timezone": time_zone, "external_table_functions_use_nulls": use_nulls}
                sent = node.query(f"SELECT groupArray(id) FROM (SELECT id FROM {table} WHERE {condition} ORDER BY id)", settings=settings)
                local = node.query(f"SELECT groupArray(id) FROM (SELECT id FROM {query} WHERE {condition} ORDER BY id)", settings=settings)
                assert sent == local, f"{condition} with {settings}"

    # The columns of a table can be declared with a time zone: the values are local times of it then. The conditions on
    # the dates and times, with the local times around the changes of the offset of New York, select the same rows as
    # ClickHouse finds itself in all the rows.
    node.query("DROP TABLE IF EXISTS conditions_new_york")
    node.query(
        f"""
        CREATE TABLE conditions_new_york (id Int32, created Nullable(DateTime64(3, 'America/New_York')), updated Nullable(DateTime64(3, 'America/New_York')))
        ENGINE = MSSQL('{cluster.mssql_host}:{cluster.mssql_internal_port}', '{DATABASE}', 'conditions', '{mssql_user}', '{mssql_pass}')
        SETTINGS trust_server_certificate = 1
        """
    )
    for condition in conditions:
        if "created" not in condition and "updated" not in condition:
            continue
        for time_zone in ("UTC", "America/New_York", "Asia/Tokyo"):
            settings = {"session_timezone": time_zone}
            sent = node.query(f"SELECT groupArray(id) FROM (SELECT id FROM conditions_new_york WHERE {condition} ORDER BY id)", settings=settings)
            local = node.query(f"SELECT groupArrayIf(id, {condition}) FROM (SELECT * FROM conditions_new_york ORDER BY id)", settings=settings)
            assert sent == local, f"{condition} with {settings}"
    node.query("DROP TABLE conditions_new_york")

    # The same with a table whose columns are not `Nullable`, whatever the setting is.
    node.query("DROP TABLE IF EXISTS conditions_not_nullable")
    node.query(
        f"""
        CREATE TABLE conditions_not_nullable (id Int32, name String, updated DateTime64(3), amount Decimal(18, 2), flag Bool)
        ENGINE = MSSQL('{cluster.mssql_host}:{cluster.mssql_internal_port}', '{DATABASE}', 'conditions', '{mssql_user}', '{mssql_pass}')
        SETTINGS trust_server_certificate = 1
        """
    )
    for condition, expected in [
        ("amount = 0", "[3,6,7,8,9]"), ("name = ''", "[3]"), ("name IS NOT NULL", "[1,2,3,4,5,6,7,8,9]"),
        ("NOT flag AND amount < 3", "[2,3,6,7,8,9]"), ("updated = '1970-01-01 00:00:00'", "[3]"),
    ]:
        result = node.query(f"SELECT groupArray(id) FROM (SELECT id FROM conditions_not_nullable WHERE {condition} ORDER BY id)", settings=UTC)
        assert result.strip() == expected, condition
    node.query("DROP TABLE conditions_not_nullable")

    # A `NULL` in a column of another type that is not `Nullable` is the default value of the type of the column,
    # not the converted default value of the type in SQL Server.
    node.query("DROP TABLE IF EXISTS conditions_other_types")
    node.query(
        f"""
        CREATE TABLE conditions_other_types (id Int32, name Int32, amount String, d String, flag String, g String, created String, updated Date)
        ENGINE = MSSQL('{cluster.mssql_host}:{cluster.mssql_internal_port}', '{DATABASE}', 'conditions', '{mssql_user}', '{mssql_pass}')
        SETTINGS trust_server_certificate = 1
        """
    )
    assert node.query("SELECT name, amount, d, flag, g FROM conditions_other_types WHERE id = 3 FORMAT JSONEachRow") == (
        '{"name":0,"amount":"","d":"","flag":"","g":""}\n'
    )
    assert node.query("SELECT amount, d, flag FROM conditions_other_types WHERE id = 6") == "0\t2024-03-10\tfalse\n"
    # A date and time in a column of another type is the one that is written in SQL Server, with any time zone of the session.
    for time_zone in ("UTC", "Asia/Tokyo", "America/New_York"):
        assert node.query(
            "SELECT created, updated FROM conditions_other_types WHERE id IN (1, 5) ORDER BY id",
            settings={"session_timezone": time_zone},
        ) == "2024-01-01 00:00:00.000\t2024-01-01\n2024-01-05 23:59:59.000\t2024-01-05\n", time_zone
    node.query("DROP TABLE conditions_other_types")

    # A half of a surrogate pair of UTF-16 is read as U+FFFD, so a string with U+FFFD is not compared by SQL Server:
    # in a binary collation it is another string there.
    execute("IF OBJECT_ID('dbo.unpaired') IS NOT NULL DROP TABLE dbo.unpaired")
    execute("CREATE TABLE dbo.unpaired (id int NOT NULL, s nvarchar(10) COLLATE Latin1_General_100_BIN2 NOT NULL)")
    execute("INSERT INTO dbo.unpaired VALUES (1, NCHAR(0xD800) + N'A'), (2, NCHAR(0xFFFD) + N'A'), (3, N'A')")
    unpaired = mssql("'unpaired'")
    replacement = "\\xEF\\xBF\\xBD"
    assert node.query(f"SELECT groupArray(id) FROM (SELECT id FROM {unpaired} WHERE s = '{replacement}A' ORDER BY id)") == "[1,2]\n"
    assert node.query(f"SELECT groupArray(id) FROM (SELECT id FROM {unpaired} WHERE s IN ('A', '{replacement}A') ORDER BY id)") == "[1,2,3]\n"


def test_insert(started_cluster):
    execute("IF OBJECT_ID('dbo.sink') IS NOT NULL DROP TABLE dbo.sink")
    execute("IF OBJECT_ID('dbo.sink_log') IS NOT NULL DROP TABLE dbo.sink_log")
    execute(
        """
        CREATE TABLE dbo.sink (
            id int IDENTITY(100, 1) NOT NULL PRIMARY KEY,
            k int NOT NULL UNIQUE,
            c_bigint bigint NULL, c_bit bit NULL, c_float float NULL, c_money money NULL, c_decimal decimal(5, 2) NULL,
            c_date date NULL, c_time time(0) NULL, c_datetime2 datetime2(3) NULL, c_datetimeoffset datetimeoffset(3) NULL,
            c_datetime datetime NULL, c_smalldatetime smalldatetime NULL, c_guid uniqueidentifier NULL,
            c_char char(5) NULL, c_cyrillic varchar(20) COLLATE Cyrillic_General_CI_AS NULL, c_nvarchar nvarchar(max) NULL,
            c_binary varbinary(10) NULL, c_xml xml NULL,
            c_checked int NULL CHECK (c_checked < 100),
            c_computed AS (k + 1), c_rowversion rowversion
        )
        """
    )
    execute("CREATE TABLE dbo.sink_log (n int NOT NULL)")
    execute("CREATE TRIGGER dbo.sink_insert ON dbo.sink AFTER INSERT AS BEGIN SET NOCOUNT ON; INSERT INTO dbo.sink_log SELECT COUNT(*) FROM inserted; END")

    node.query("DROP TABLE IF EXISTS sink")
    node.query("DROP TABLE IF EXISTS sink_identity")

    # The values are sent in the types of SQL Server that correspond to their types in ClickHouse,
    # and SQL Server converts them to the types of its columns: it rounds the numbers and the times.
    node.query(
        f"""
        CREATE TABLE sink (k UInt32, c_bigint String, c_bit Bool, c_float Float32, c_money Decimal(20, 6), c_decimal Float64,
            c_date Date, c_time Nullable(Time64(3)), c_datetime2 DateTime64(6), c_datetimeoffset DateTime64(3, 'Asia/Tokyo'),
            c_datetime DateTime64(6), c_smalldatetime DateTime, c_guid UUID,
            c_char String, c_cyrillic String, c_nvarchar String, c_binary String, c_xml String, c_checked Nullable(Int32))
        ENGINE = MSSQL('{cluster.mssql_host}:{cluster.mssql_internal_port}', '{DATABASE}', 'sink', '{mssql_user}', '{mssql_pass}')
        SETTINGS trust_server_certificate = 1
        """
    )
    node.query(
        """
        INSERT INTO sink VALUES
        (1, '-9223372036854775808', true, 1.5, 1.234567, 1.235, '2024-02-29', '12:00:00.500', '2024-02-29 12:34:56.789500', '2024-03-01 03:00:00.123',
            '2024-02-29 12:34:56.998999', '2024-02-29 12:34:30', '01234567-89ab-cdef-0123-456789abcdef',
            'abc', 'Привет', 'Ünïcödé 😀', 'bin', '<a>ü</a>', 7),
        (2, '0', false, 0, 0, -999.99, '1970-01-01', NULL, '1970-01-01 00:00:00', '1970-01-01 09:00:00',
            '1970-01-01 00:00:00', '1970-01-01 00:00:00', '00000000-0000-0000-0000-000000000000', '', '', '', '', '', NULL)
        """,
        settings=UTC,
    )

    def stored():
        return execute(
            """
            SELECT id, k, c_bigint, c_bit, c_float, CAST(c_money AS varchar(30)), CAST(c_decimal AS varchar(30)), CAST(c_date AS varchar(30)),
                CAST(c_time AS varchar(30)), CAST(c_datetime2 AS varchar(30)), CAST(c_datetimeoffset AS varchar(40)),
                CONVERT(varchar(30), c_datetime, 121), CONVERT(varchar(30), c_smalldatetime, 120), LOWER(CAST(c_guid AS varchar(40))),
                '[' + c_char + ']', c_cyrillic, c_nvarchar, c_binary, CAST(c_xml AS nvarchar(100)), c_checked, c_computed
            FROM dbo.sink ORDER BY k
            """
        )

    assert stored() == [
        (100, 1, -9223372036854775808, True, 1.5, "1.23", "1.24", "2024-02-29", "12:00:01", "2024-02-29 12:34:56.790", "2024-02-29 18:00:00.123 +00:00",
            "2024-02-29 12:34:57.000", "2024-02-29 12:35:00", "01234567-89ab-cdef-0123-456789abcdef",
            "[abc  ]", "Привет", "Ünïcödé 😀", b"bin", "<a>ü</a>", 7, 2),
        (101, 2, 0, False, 0.0, "0.00", "-999.99", "1970-01-01", None, "1970-01-01 00:00:00.000", "1970-01-01 00:00:00.000 +00:00",
            "1970-01-01 00:00:00.000", "1970-01-01 00:00:00", "00000000-0000-0000-0000-000000000000",
            "[     ]", "", "", b"", "", None, 3),
    ]
    # The trigger has seen one statement with both rows.
    assert execute("SELECT n FROM dbo.sink_log") == [(2,)]

    # What SQL Server refuses is an error, and nothing of the query is inserted, also if it has many blocks.
    def error(query, settings=None):
        return node.query_and_get_error(query, settings=settings)

    assert "error 2628" in error("INSERT INTO sink (k, c_char) VALUES (10, 'abcdef')")
    assert "error 8115" in error("INSERT INTO sink (k, c_decimal) VALUES (11, 1000)")
    assert "error 547" in error("INSERT INTO sink (k, c_checked) VALUES (12, 500)")
    assert "error 8114" in error("INSERT INTO sink (k, c_bigint) VALUES (13, 'not a number')")
    assert "error 9400" in error("INSERT INTO sink (k, c_xml) VALUES (14, '<a>')")
    assert "CANNOT_CONVERT_CHARSET" in error("INSERT INTO sink (k, c_nvarchar) SELECT 15, unhex('FF')")
    assert "error 2627" in error(
        "INSERT INTO sink (k, c_bigint) SELECT if(number = 29999, 1, 1000 + number), '0' FROM numbers(30000)",
        settings={"max_block_size": 1000, "max_insert_block_size": 1000, "min_insert_block_size_rows": 0, "min_insert_block_size_bytes": 0},
    )
    assert execute("SELECT COUNT(*) FROM dbo.sink") == [(2,)]

    # The values of the identity column are kept on request.
    node.query(
        f"""
        CREATE TABLE sink_identity (id Int32, k Int32)
        ENGINE = MSSQL('{cluster.mssql_host}:{cluster.mssql_internal_port}', '{DATABASE}', 'sink', '{mssql_user}', '{mssql_pass}')
        SETTINGS trust_server_certificate = 1, keep_identity = 1
        """
    )
    node.query("INSERT INTO sink_identity VALUES (7, 3)")
    assert execute("SELECT id, k, c_computed, DATALENGTH(c_rowversion) FROM dbo.sink WHERE k = 3") == [(7, 3, 4, 8)]

    # Many rows come back as they were sent.
    execute("IF OBJECT_ID('dbo.round_trip') IS NOT NULL DROP TABLE dbo.round_trip")
    execute("CREATE TABLE dbo.round_trip (id bigint NOT NULL PRIMARY KEY, s nvarchar(100) NOT NULL, d datetime2(3) NOT NULL, x decimal(18, 4) NOT NULL)")
    rows = (
        "SELECT toInt64(number) AS id, concat('строка ', toString(number), ' 😀') AS s, "
        "toDateTime64('2020-01-01 00:00:00', 3) + number / 1000 AS d, toDecimal64(number, 4) / 7 AS x FROM numbers(100000)"
    )
    round_trip = mssql("'round_trip'")
    node.query(f"INSERT INTO TABLE FUNCTION {round_trip} {rows}", settings=UTC)
    assert node.query(f"SELECT count(), sum(cityHash64(id, s, d, x)) FROM {round_trip}", settings=UTC) == node.query(
        f"SELECT count(), sum(cityHash64(id, s, d, x)) FROM ({rows})", settings=UTC
    )

    node.query("DROP TABLE sink")
    node.query("DROP TABLE sink_identity")


def test_connection(started_cluster):
    execute("IF OBJECT_ID('dbo.numbers') IS NOT NULL DROP TABLE dbo.numbers")
    execute("CREATE TABLE dbo.numbers (id int NOT NULL PRIMARY KEY)")
    execute("INSERT INTO dbo.numbers VALUES (1), (2), (3)")

    # The certificate that SQL Server makes for itself is not trusted.
    not_trusted = mssql("'numbers'", settings="")
    assert "OPENSSL_ERROR" in node.query_and_get_error(f"SELECT count() FROM {not_trusted}")

    # Everything is encrypted, or only the login.
    connection = "query('SELECT CAST(encrypt_option AS varchar(10)) AS encrypted FROM sys.dm_exec_connections WHERE session_id = @@SPID')"
    assert node.query(f"SELECT * FROM {mssql(connection)}") == "TRUE\n"
    only_login = mssql(connection, settings="trust_server_certificate = 1, encrypt = 'optional'")
    assert node.query(f"SELECT * FROM {only_login}") == "FALSE\n"

    # The options of the session that the queries depend on.
    session = mssql("query('SELECT CAST(SESSIONPROPERTY(''QUOTED_IDENTIFIER'') AS int) AS quoted_identifier, @@TEXTSIZE AS text_size')")
    assert node.query(f"SELECT * FROM {session}") == "1\t-1\n"

    wrong_password = mssql("'numbers'", password="wrong")
    assert "error 18456" in node.query_and_get_error(f"SELECT count() FROM {wrong_password}")
    no_such_table = mssql("'no_such_table'")
    assert "error 208" in node.query_and_get_error(f"SELECT count() FROM {no_such_table}")

    # A table keeps its connections, and replaces one that SQL Server has closed.
    node.query("DROP TABLE IF EXISTS numbers_mssql")
    node.query(
        f"""
        CREATE TABLE numbers_mssql
        ENGINE = MSSQL('{cluster.mssql_host}:{cluster.mssql_internal_port}', '{DATABASE}', 'numbers', '{mssql_user}', '{mssql_pass}', 'dbo')
        SETTINGS trust_server_certificate = 1
        """
    )
    assert node.query("SELECT sum(id) FROM numbers_mssql") == "6\n"
    assert node.query("SELECT sum(id) FROM numbers_mssql WHERE id > 1 LIMIT 5") == "5\n"
    for (session_id,) in execute("SELECT session_id FROM sys.dm_exec_sessions WHERE program_name = 'ClickHouse'"):
        execute(f"KILL {session_id}")
    assert node.query("SELECT sum(id) FROM numbers_mssql") == "6\n"
    node.query("DROP TABLE numbers_mssql")
