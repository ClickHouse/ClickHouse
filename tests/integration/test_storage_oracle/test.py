import hashlib

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/named_collections.xml"],
    user_configs=["configs/users.xml"],
    with_oracle=True,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        cluster.run_oracle_sql(
            """
CREATE TABLE types_table
(
    id NUMBER(10) NOT NULL,
    n_int NUMBER(9),
    n_big NUMBER(38),
    n_dec NUMBER(12, 4),
    n_any NUMBER,
    n_float FLOAT,
    bf BINARY_FLOAT,
    bd BINARY_DOUBLE,
    v VARCHAR2(100),
    c CHAR(5),
    nv NVARCHAR2(50),
    r RAW(16),
    d DATE,
    ts TIMESTAMP(6),
    tstz TIMESTAMP(3) WITH TIME ZONE,
    iym INTERVAL YEAR TO MONTH,
    ids INTERVAL DAY TO SECOND,
    cl CLOB,
    bl BLOB,
    b BOOLEAN
);
INSERT INTO types_table VALUES (1, 123456789, 12345678901234567890123456789012345678, 12345.6789, 3.25, 1.5,
    1.25, -2.5, 'hello', 'ab', N'привет 😀', HEXTORAW('DEADBEEF'), DATE '2024-02-29', TIMESTAMP '2024-02-29 13:14:15.123456',
    TIMESTAMP '2024-02-29 13:14:15.5 +03:00', INTERVAL '1-2' YEAR TO MONTH, INTERVAL '3 04:05:06.789' DAY TO SECOND,
    TO_CLOB(RPAD('x', 4000, 'x')) || RPAD('y', 4000, 'y'), HEXTORAW('0001FF'), TRUE);
INSERT INTO types_table VALUES (2, -999999999, -99999999999999999999999999999999999999, -0.0001, -1234567890.0987654321, -1e30,
    -0.5f, 1.0E300D, 'it''s "quoted" \\ back', 'x', N'ж', HEXTORAW('00'), TO_DATE('0001-01-01', 'YYYY-MM-DD'), TIMESTAMP '9999-12-31 23:59:59.999999',
    TIMESTAMP '1999-12-31 23:59:59 -08:00', INTERVAL '-0-11' YEAR TO MONTH, INTERVAL '-1 00:00:00.5' DAY TO SECOND,
    'clob', HEXTORAW('FF'), FALSE);
INSERT INTO types_table (id) VALUES (3);

CREATE TABLE numbers_table (id NUMBER(10) NOT NULL, grp NUMBER(3), val NUMBER(12, 2), name VARCHAR2(30), created DATE NOT NULL);
INSERT INTO numbers_table SELECT level, MOD(level, 7), level * 1.5, 'name' || MOD(level, 100), DATE '2024-01-01' + level / 24 FROM dual CONNECT BY level <= 30000;

CREATE VIEW guarded_view AS
SELECT id, grp, val, name, created,
    1 / (CASE WHEN id > 29000 AND grp IN (1, 2) AND val < 44000 AND created >= DATE '2027-05-01' THEN 1 ELSE 0 END) AS guard
FROM numbers_table;

CREATE TABLE iot_table (id NUMBER(10) PRIMARY KEY, v VARCHAR2(10)) ORGANIZATION INDEX;
INSERT INTO iot_table VALUES (1, 'a');
INSERT INTO iot_table VALUES (2, 'b');

CREATE TABLE insert_table (id NUMBER(10), i64 NUMBER(19), dec NUMBER(20, 5), f BINARY_DOUBLE, s VARCHAR2(200), d DATE, ts TIMESTAMP(6), big CLOB);

CREATE TABLE privilege_table (id NUMBER(10), s VARCHAR2(200));

CREATE TABLE low_cardinality_table (id NUMBER(10), s VARCHAR2(30));

CREATE TABLE vector_table (id NUMBER(10) NOT NULL, v VECTOR(2, FLOAT32), w VECTOR);
INSERT INTO vector_table VALUES (1, TO_VECTOR('[1.5, 2]', 2, FLOAT32), TO_VECTOR('[1, 2, 3]', 3, INT8));
INSERT INTO vector_table VALUES (2, TO_VECTOR('[-0.25, 1e10]', 2, FLOAT32), TO_VECTOR('[0.5]', 1, FLOAT64));
INSERT INTO vector_table (id) VALUES (3);
COMMIT;
"""
        )
        yield cluster
    finally:
        cluster.shutdown()


def oracle(table):
    return (
        f"oracle('{cluster.oracle_host}:{cluster.oracle_port}', '{cluster.oracle_service_name}', {table}, "
        f"'{cluster.oracle_user}', '{cluster.oracle_password}')"
    )


def test_types(started_cluster):
    types_table = oracle("'types_table'")

    expected_structure = [
        ("ID", "Int64"),
        ("N_INT", "Nullable(Int32)"),
        ("N_BIG", "Nullable(Int128)"),
        ("N_DEC", "Nullable(Decimal(12, 4))"),
        ("N_ANY", "Nullable(Decimal(38, 10))"),
        ("N_FLOAT", "Nullable(Float64)"),
        ("BF", "Nullable(Float32)"),
        ("BD", "Nullable(Float64)"),
        ("V", "Nullable(String)"),
        ("C", "Nullable(String)"),
        ("NV", "Nullable(String)"),
        ("R", "Nullable(String)"),
        ("D", "Nullable(DateTime64(0, 'UTC'))"),
        ("TS", "Nullable(DateTime64(6, 'UTC'))"),
        ("TSTZ", "Nullable(DateTime64(3, 'UTC'))"),
        ("IYM", "Nullable(Int32)"),
        ("IDS", "Nullable(Int64)"),
        ("CL", "Nullable(String)"),
        ("BL", "Nullable(String)"),
        ("B", "Nullable(Bool)"),
    ]
    assert node.query(f"DESCRIBE TABLE {types_table} FORMAT TSVRaw") == "".join(
        f"{name}\t{type}\t\t\t\t\t\n" for name, type in expected_structure
    )

    long_text_hash = node.query("SELECT cityHash64(repeat('x', 4000) || repeat('y', 4000))").strip()
    short_text_hash = node.query("SELECT cityHash64('clob')").strip()
    assert node.query(
        f"""
        SELECT ID, N_INT, N_BIG, N_DEC, N_ANY, N_FLOAT, BF, BD, V, C, NV, hex(R), D, TS, TSTZ, IYM, IDS,
               length(CL), cityHash64(CL), hex(BL), B
        FROM {types_table} ORDER BY ID FORMAT TSVRaw
        """,
        settings={"session_timezone": "UTC"},
    ) == (
        "1\t123456789\t12345678901234567890123456789012345678\t12345.6789\t3.25\t1.5\t1.25\t-2.5\thello\tab   \tпривет 😀\tDEADBEEF\t"
        "2024-02-29 00:00:00\t2024-02-29 13:14:15.123456\t2024-02-29 10:14:15.500\t14\t273906789000000\t"
        f"8000\t{long_text_hash}\t0001FF\ttrue\n"
        "2\t-999999999\t-99999999999999999999999999999999999999\t-0.0001\t-1234567890.0987654321\t-1e30\t-0.5\t1e300\t"
        "it's \"quoted\" \\ back\tx    \tж\t00\t"
        "0001-01-01 00:00:00\t9999-12-31 23:59:59.999999\t2000-01-01 07:59:59.000\t-11\t-86400500000000\t"
        f"4\t{short_text_hash}\tFF\tfalse\n"
        "3\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\n"
    )

    # The values are written back in the way they are read: bytes to RAW and BLOB (Oracle would convert a text
    # as hexadecimal digits), numbers to the intervals and to BOOLEAN.
    node.query(
        f"""
        INSERT INTO FUNCTION {types_table} (ID, N_INT, V, NV, R, TSTZ, IYM, IDS, CL, BL, B)
        SELECT 4, -5, 'ABCD', 'жз', unhex('00FF41424344'), toDateTime64('2024-03-01 10:00:00.250', 3, 'UTC'),
               -14, -93784000001000, 'text', repeat(unhex('00FF80'), 20000), true
        """
    )
    assert node.query(
        f"""
        SELECT N_INT, V, NV, hex(R), TSTZ, IYM, IDS, CL, length(BL), BL = repeat(unhex('00FF80'), 20000), B, N_DEC
        FROM {types_table} WHERE ID = 4 FORMAT TSVRaw
        """,
        settings={"session_timezone": "UTC"},
    ) == "-5\tABCD\tжз\t00FF41424344\t2024-03-01 10:00:00.250\t-14\t-93784000001000\ttext\t60000\t1\ttrue\t\\N\n"

    # A column that is not Nullable in ClickHouse and is nullable in Oracle: a NULL is read as a default value,
    # so the conditions on the column are executed by ClickHouse, including IS NOT NULL. Oracle would drop the row 3.
    node.query("DROP TABLE IF EXISTS oracle_not_nullable")
    node.query(
        f"CREATE TABLE oracle_not_nullable (ID UInt8, N_INT Int32, N_BIG String) ENGINE = Oracle"
        f"('{cluster.oracle_host}:{cluster.oracle_port}', '{cluster.oracle_service_name}', 'types_table', '{cluster.oracle_user}', '{cluster.oracle_password}')"
    )
    assert node.query("SELECT count() FROM oracle_not_nullable WHERE N_INT = 0") == "1\n"
    assert node.query("SELECT count() FROM oracle_not_nullable WHERE NOT (N_INT != 0)") == "1\n"
    assert node.query("SELECT count() FROM oracle_not_nullable WHERE N_INT IS NOT NULL") == "4\n"
    assert node.query("SELECT count() FROM oracle_not_nullable WHERE N_INT IS NULL") == "0\n"
    assert node.query("SELECT count() FROM oracle_not_nullable WHERE N_INT < 0 OR N_INT IS NOT NULL") == "4\n"
    # The default value is the one of the type of the column in ClickHouse, not of the type in Oracle.
    assert node.query("SELECT N_INT, N_BIG = '', length(N_BIG) FROM oracle_not_nullable WHERE ID IN (1, 3) ORDER BY ID") == "123456789\t0\t38\n0\t1\t0\n"
    node.query("DROP TABLE oracle_not_nullable")

    # An empty value of bytes is NULL, like an empty string: Oracle has no RAW of zero length,
    # and an empty large object is neither written nor read as a value.
    node.query(f"INSERT INTO FUNCTION {types_table} (ID, V, R, CL, BL) SELECT 5, '', '', '', ''")
    assert node.query(f"SELECT V, R, CL, BL FROM {types_table} WHERE ID = 5 FORMAT TSVRaw") == "\\N\t\\N\t\\N\t\\N\n"
    cluster.run_oracle_sql("DELETE FROM types_table WHERE id = 5;\nCOMMIT;\n")
    empty_objects = oracle("query('SELECT EMPTY_BLOB() AS b, EMPTY_CLOB() AS c FROM dual')")
    assert node.query(f"SELECT B, C FROM {empty_objects} FORMAT TSVRaw") == "\\N\t\\N\n"

    # A VECTOR is read as its text: the client does not announce the capability for vectors,
    # and Oracle then describes such a column as a CLOB, in a table and in a query.
    vector_table = oracle("'vector_table'")
    assert node.query(f"DESCRIBE TABLE {vector_table} FORMAT TSVRaw") == (
        "ID\tInt64\t\t\t\t\t\nV\tNullable(String)\t\t\t\t\t\nW\tNullable(String)\t\t\t\t\t\n"
    )
    assert node.query(f"SELECT ID, V, W FROM {vector_table} ORDER BY ID FORMAT TSVRaw") == (
        "1\t[1.5E+000,2.0E+000]\t[1,2,3]\n2\t[-2.5E-001,1.0E+010]\t[5.0E-001]\n3\t\\N\t\\N\n"
    )
    vector_query = oracle("query('SELECT TO_VECTOR(''[1.5, 2]'', 2, FLOAT32) AS v FROM dual')")
    assert node.query(f"SELECT V, toTypeName(V) FROM {vector_query} FORMAT TSVRaw") == "[1.5E+000,2.0E+000]\tNullable(String)\n"

    # A column with a time zone in Oracle holds an instant, whatever the time zone of the column in ClickHouse is,
    # and a column without a time zone holds the local time of the column in ClickHouse.
    node.query("DROP TABLE IF EXISTS oracle_tokyo")
    node.query(
        f"CREATE TABLE oracle_tokyo (ID UInt8, TSTZ Nullable(DateTime64(3, 'Asia/Tokyo')), TS Nullable(DateTime64(6, 'Asia/Tokyo'))) ENGINE = Oracle"
        f"('{cluster.oracle_host}:{cluster.oracle_port}', '{cluster.oracle_service_name}', 'types_table', '{cluster.oracle_user}', '{cluster.oracle_password}')"
    )
    node.query("INSERT INTO oracle_tokyo VALUES (6, '2024-01-01 09:00:00', '2024-01-01 09:00:00')")
    assert (
        node.query("SELECT TSTZ, toTimeZone(TSTZ, 'UTC'), TS FROM oracle_tokyo WHERE ID = 6 FORMAT TSVRaw")
        == "2024-01-01 09:00:00.000\t2024-01-01 00:00:00.000\t2024-01-01 09:00:00.000000\n"
    )
    assert (
        node.query(f"SELECT TSTZ, TS FROM {types_table} WHERE ID = 6 FORMAT TSVRaw", settings={"session_timezone": "UTC"})
        == "2024-01-01 00:00:00.000\t2024-01-01 09:00:00.000000\n"
    )
    cluster.run_oracle_sql("DELETE FROM types_table WHERE id = 6;\nCOMMIT;\n")
    node.query("DROP TABLE oracle_tokyo")

    # A date and time without a time zone is read in UTC as it is written in Oracle: the time zone of the session
    # that creates a table with an inferred structure, attaches it or reads from it does not change the values,
    # and a string is compared with them as it is written, also by Oracle (the strict mode refuses a query otherwise).
    tokyo = {"session_timezone": "Asia/Tokyo"}
    node.query("DROP TABLE IF EXISTS oracle_inferred")
    node.query(
        f"CREATE TABLE oracle_inferred ENGINE = Oracle"
        f"('{cluster.oracle_host}:{cluster.oracle_port}', '{cluster.oracle_service_name}', 'types_table', '{cluster.oracle_user}', '{cluster.oracle_password}')",
        settings=tokyo,
    )
    select_inferred = (
        "SELECT toUnixTimestamp64Second(TS), TS, toTypeName(TS) FROM oracle_inferred WHERE TS = '2024-02-29 13:14:15.123456' FORMAT TSVRaw"
    )
    expected_inferred = "1709212455\t2024-02-29 13:14:15.123456\tNullable(DateTime64(6, 'UTC'))\n"
    assert node.query(select_inferred, settings=tokyo | {"external_table_strict_query": 1}) == expected_inferred
    assert node.query(select_inferred, settings={"session_timezone": "UTC"}) == expected_inferred
    node.query("DETACH TABLE oracle_inferred", settings={"session_timezone": "UTC"})
    node.query("ATTACH TABLE oracle_inferred", settings={"session_timezone": "UTC"})
    assert node.query(select_inferred, settings=tokyo) == expected_inferred
    node.query("DROP TABLE oracle_inferred")

    # Row identifiers, alone and next to a large object, which makes the columns be defined before the fetch:
    # the physical ROWID of a heap table and the universal one (UROWID) of an index-organized table.
    # The column after the identifier shows that the row is read to its end.
    for source, large_object in [
        ("SELECT ROWID AS r, ROWID || NULL AS rc, id FROM types_table", ""),
        ("SELECT ROWID AS r, ROWID || NULL AS rc, id, cl FROM types_table", ", max(length(CL)) > 0"),
        ("SELECT ROWID AS r, ROWID || NULL AS rc, id FROM iot_table", ""),
        (
            "SELECT i.ROWID AS r, i.ROWID || NULL AS rc, i.id, t.cl FROM iot_table i, types_table t WHERE t.id = 1",
            ", max(length(CL)) > 0",
        ),
    ]:
        rows = oracle(f"query('{source}')")
        expected = "1\t1\t1\t1\t1\n" if large_object else "1\t1\t1\t1\n"
        assert (
            node.query(f"SELECT count() > 1, count() = countIf(R = RC), min(length(R)) > 0, sum(ID) > 2{large_object} FROM {rows}") == expected
        ), source

    # Bool is UInt8 with another name: a number from Oracle is 0 or 1 in it, and a condition on it is executed by ClickHouse.
    node.query("DROP TABLE IF EXISTS oracle_bool")
    node.query(
        f"CREATE TABLE oracle_bool (ID Int64, GRP Nullable(Bool)) ENGINE = Oracle"
        f"('{cluster.oracle_host}:{cluster.oracle_port}', '{cluster.oracle_service_name}', 'numbers_table', '{cluster.oracle_user}', '{cluster.oracle_password}')"
    )
    assert node.query("SELECT ID, GRP, toUInt8(GRP), GRP = true FROM oracle_bool WHERE ID IN (5, 7) ORDER BY ID") == "5\ttrue\t1\t1\n7\tfalse\t0\t0\n"
    assert node.query("SELECT count() FROM oracle_bool WHERE GRP = true") == "25715\n"
    node.query("DROP TABLE oracle_bool")

    # A numeric expression has no declared precision, like an unconstrained NUMBER, and its values may have a fraction.
    expression = oracle("query('SELECT 1 / 8 AS x, COUNT(*) AS c, 2 * id AS y FROM types_table WHERE id = 3 GROUP BY id')")
    assert (
        node.query(f"SELECT X, C, Y, toTypeName(X), toTypeName(C), toTypeName(Y) FROM {expression}")
        == "0.125\t1\t6\tNullable(Decimal(38, 10))\tNullable(Decimal(38, 10))\tNullable(Decimal(38, 10))\n"
    )

    # A value that does not fit the type of the column is an error, not a rounded or a clamped value.
    node.query("DROP TABLE IF EXISTS oracle_declared")
    node.query(
        f"CREATE TABLE oracle_declared (ID UInt8, N_ANY Nullable(Int64), D Nullable(String)) ENGINE = Oracle"
        f"('{cluster.oracle_host}:{cluster.oracle_port}', '{cluster.oracle_service_name}', 'types_table', '{cluster.oracle_user}', '{cluster.oracle_password}')"
    )
    assert "it has a fractional part" in node.query_and_get_error("SELECT N_ANY FROM oracle_declared WHERE ID = 1")
    assert node.query("SELECT ID, N_ANY, D FROM oracle_declared WHERE ID = 3") == "3\t\\N\t\\N\n"
    assert node.query("SELECT D FROM oracle_declared WHERE ID = 2") == "0001-01-01 00:00:00\n"
    node.query("DROP TABLE oracle_declared")


def test_pushdown(started_cluster):
    # The view fails with a division by zero for every row that does not satisfy the conditions,
    # so the query succeeds only if all of them are executed by Oracle.
    guarded_view = oracle("'guarded_view'")
    assert node.query(
        f"SELECT count(), sum(VAL), sum(GUARD) FROM {guarded_view} WHERE ID > 29000 AND GRP IN (1, 2) AND VAL < 44000 AND CREATED >= '2027-05-01 00:00:00'",
        settings={"session_timezone": "UTC"},
    ) == node.query(
        "SELECT count(), sum(toDecimal64(number * 1.5, 2)), count() FROM numbers(1, 30000) WHERE number > 29000 AND number % 7 IN (1, 2)"
        " AND number * 1.5 < 44000 AND toDateTime64('2024-01-01 00:00:00', 0, 'UTC') + INTERVAL number HOUR >= '2027-05-01 00:00:00'"
    )

    # A condition on a string is executed by ClickHouse (an empty string is NULL in Oracle), so all the rows are read.
    assert "ORA-01476" in node.query_and_get_error(f"SELECT sum(GUARD) FROM {guarded_view} WHERE NAME = 'name7'")

    # The SQL of Oracle has no values of the boolean type before the version 23: a comparison cannot be an operand
    # of another comparison or of IS NULL, and a column or a constant is not a condition. Such a condition is executed
    # by ClickHouse, so all the rows are read here, although the other conditions are the ones of the view.
    # The same for a constant that is not exact in Oracle: a floating point number, and `true`.
    for condition in ["(ID > 29000) = (GRP > 0)", "isNotNull(VAL < 44000)", "GRP", "VAL < 44000.5", "GRP != true"]:
        assert "ORA-01476" in node.query_and_get_error(
            f"SELECT sum(GUARD) FROM {guarded_view} WHERE {condition}"
            " AND ID > 29000 AND GRP IN (1, 2) AND VAL < 44000 AND CREATED >= '2027-05-01 00:00:00'",
            settings={"session_timezone": "UTC"},
        ), condition

    numbers_table = oracle("'numbers_table'")
    for condition, expected in [
        ("(ID > 29000) = 1 AND GRP IN (1, 2)", "number > 29000 AND number % 7 IN (1, 2)"),
        ("(ID > 29990) != (GRP > 3)", "(number > 29990) != (number % 7 > 3)"),
        ("ID > 29990 OR GRP", "number > 29990 OR number % 7 != 0"),
        ("isNotNull(GRP > 3) AND ID <= 100", "number <= 100"),
        ("isNull(GRP > 3)", "0"),
        ("GRP AND ID > 29900", "number % 7 != 0 AND number > 29900"),
        ("NOT GRP", "number % 7 = 0"),
        ("ID > 29990 AND 1", "number > 29990"),
        ("ID > 29990 AND 5", "number > 29990"),
        ("ID > 29990 AND true", "number > 29990"),
        ("ID > 29990 AND NULL", "0"),
        ("ID > 29990 OR 0", "number > 29990"),
        # A date is compared with a number of seconds by ClickHouse, and Oracle does not compare a date with a number.
        (
            "CREATED = 1704070800 OR ID = 5",
            "(toDateTime64('2024-01-01 00:00:00', 0, 'UTC') + INTERVAL number HOUR) = 1704070800 OR number = 5",
        ),
        # The same for a date column compared with a number column, and for a number column compared with a date.
        ("CREATED = ID OR ID = 7", "number = 7"),
        ("ID = toDateTime('1970-01-01 00:00:05', 'UTC')", "number = 5"),
        # A floating point constant and `true` are compared by ClickHouse.
        ("ID = 29991.0 OR ID < 0.1 + 0.2", "number = 29991"),
        ("GRP = true AND ID <= 100", "number % 7 = 1 AND number <= 100"),
        # A number with more significant digits than a `NUMBER` holds is rounded by Oracle, so it is compared by ClickHouse.
        (
            "ID < toDecimal256('29990.00000000000000000000000000000000000000000000000001', 50) AND ID > 29980",
            "number <= 29990 AND number > 29980",
        ),
        # The constant on the left, and a number written as a string.
        ("29990 < ID AND 3 >= GRP", "number > 29990 AND number % 7 <= 3"),
        ("ID = '29991' OR GRP = '5'", "number = 29991 OR number % 7 = 5"),
        ("1", "1"),
        ("0", "0"),
    ]:
        assert node.query(f"SELECT count() FROM {numbers_table} WHERE {condition}") == node.query(
            f"SELECT count() FROM numbers(1, 30000) WHERE {expected}"
        ), condition

    # With `external_table_strict_query` a query is refused if Oracle does not execute its conditions on the columns
    # of the table. This is also the case when the whole filter is executed by ClickHouse because of a constant
    # that is not a condition in Oracle.
    strict = {"external_table_strict_query": 1}
    assert node.query(f"SELECT count() FROM {numbers_table} WHERE ID > 29990", settings=strict) == "10\n"
    assert node.query(f"SELECT count() FROM {numbers_table} WHERE ID > 29990 AND 1", settings=strict) == "10\n"
    for condition in ["ID > 29990 AND true", "ID > 29990 AND 5", "ID > 29990 AND GRP", "NAME = 'name7'"]:
        assert "external_table_strict_query" in node.query_and_get_error(
            f"SELECT count() FROM {numbers_table} WHERE {condition}", settings=strict
        ), condition

    # ClickHouse converts a string to the type of the column that it is compared with: it drops the digits of the
    # fraction of a second that the type does not have, and it reads the hour 37 as an hour of the next day.
    # Oracle compares the column with the date and time as it is written, or refuses it. So such a comparison is
    # executed by ClickHouse, and a string that both read as the same date and time is sent to Oracle.
    types_table = oracle("'types_table'")
    utc = {"session_timezone": "UTC"}
    for condition in [
        "TS = '2024-02-29 13:14:15.1234567'",
        "TS IN ('2024-02-29 13:14:15.1234567')",
        "TS >= '2024-02-29 13:14:15.1234569' AND ID = 1",
        "TS = '2024-02-28 37:14:15.123456'",
    ]:
        assert node.query(f"SELECT count() FROM {types_table} WHERE {condition}", settings=utc) == "1\n", condition
        assert "external_table_strict_query" in node.query_and_get_error(
            f"SELECT count() FROM {types_table} WHERE {condition}", settings=strict | utc
        ), condition
    for condition in ["TS = '2024-02-29 13:14:15.123456'", "TS IN ('9999-12-31 23:59:59.999999')", "D >= '0001-01-01' AND ID = 2"]:
        assert node.query(f"SELECT count() FROM {types_table} WHERE {condition}", settings=strict | utc) == "1\n", condition

    # A date out of the range of `DateTime` is replaced by ClickHouse with the nearest one of the range.
    # The time zone of the column is written, because a condition is sent only if it is the one of the session.
    node.query("DROP TABLE IF EXISTS oracle_created")
    node.query(
        f"CREATE TABLE oracle_created (ID Int32, CREATED DateTime('UTC')) ENGINE = Oracle"
        f"('{cluster.oracle_host}:{cluster.oracle_port}', '{cluster.oracle_service_name}', 'numbers_table', '{cluster.oracle_user}', '{cluster.oracle_password}')"
    )
    assert node.query("SELECT count() FROM oracle_created WHERE CREATED < '2024-01-01 03:00:00'", settings=strict | utc) == "2\n"
    assert "external_table_strict_query" in node.query_and_get_error(
        "SELECT count() FROM oracle_created WHERE CREATED > '1960-01-01 00:00:00'", settings=strict | utc
    )
    assert node.query("SELECT count() FROM oracle_created WHERE CREATED > '1960-01-01 00:00:00'", settings=utc) == "30000\n"
    node.query("DROP TABLE oracle_created")

    assert node.query(f"SELECT count() FROM {numbers_table} WHERE NAME = 'name7' AND ID <= 1000") == "10\n"
    assert node.query(f"SELECT count() FROM (SELECT ID FROM {numbers_table} WHERE ID > 100 LIMIT 3)") == "3\n"

    # A query passed to Oracle as is.
    passed_query = oracle("query('SELECT grp, COUNT(*) AS cnt FROM numbers_table WHERE name LIKE ''name1%'' GROUP BY grp')")
    assert node.query(f"SELECT GRP, CNT FROM {passed_query} ORDER BY GRP") == node.query(
        "SELECT number % 7 AS grp, count() FROM numbers(1, 30000) WHERE ('name' || toString(number % 100)) LIKE 'name1%' GROUP BY grp ORDER BY grp"
    )

    # An aggregate that needs no columns still reads one of them.
    assert node.query(f"SELECT count() FROM {passed_query}") == "7\n"
    assert node.query(f"SELECT count() FROM {numbers_table} WHERE ID > 29990") == "10\n"

    # A query that ends with a comment, and a query that declares a function in its `WITH` clause.
    commented_query = oracle("query('SELECT id FROM numbers_table WHERE id <= 2 -- the first rows')")
    assert node.query(f"SELECT ID FROM {commented_query} ORDER BY ID") == "1\n2\n"
    plsql_query = oracle("query('WITH FUNCTION twice(x NUMBER) RETURN NUMBER IS BEGIN RETURN 2 * x; END; SELECT twice(id) AS d FROM numbers_table WHERE id <= 2')")
    assert node.query(f"SELECT D FROM {plsql_query} ORDER BY D") == "2\n4\n"


def test_insert_and_named_collection(started_cluster):
    node.query("DROP TABLE IF EXISTS oracle_insert")
    node.query("CREATE TABLE oracle_insert ENGINE = Oracle(oracle_collection, table = 'insert_table') SETTINGS insert_batch_size = 1000")
    node.query(
        """
        INSERT INTO oracle_insert
        SELECT number, 9000000000000000000 + number, toDecimal128(number, 5) / 8, number / 4, if(number % 10 = 0, NULL, 'строка ' || toString(number)),
               toDateTime64('2024-01-01 00:00:00', 0, 'UTC') + number, toDateTime64('2024-01-01 00:00:00.123456', 6, 'UTC') + number,
               if(number = 7, repeat('long ', 20000), 'short')
        FROM numbers(2500)
        """
    )
    assert node.query(
        "SELECT count(), sum(ID), max(I64), sum(DEC), countIf(S IS NULL), min(D), max(TS), max(length(BIG)), anyIf(S, ID = 1), sum(F) FROM oracle_insert"
    ) == node.query(
        """
        SELECT count(), sum(number), max(9000000000000000000 + number), sum(toDecimal128(number, 5) / 8), countIf(number % 10 = 0),
               min(toDateTime64('2024-01-01 00:00:00', 0, 'UTC') + number), max(toDateTime64('2024-01-01 00:00:00.123456', 6, 'UTC') + number),
               100000, 'строка 1', sum(number / 4)
        FROM numbers(2500)
        """
    )

    # A failed INSERT leaves nothing behind: the rows are committed at the end.
    assert "ORA-01438" in node.query_and_get_error(
        "INSERT INTO oracle_insert (ID) SELECT if(number < 1500, number, 99999999999) FROM numbers(2000) SETTINGS max_block_size = 500, min_insert_block_size_rows = 500"
    )
    assert node.query("SELECT count() FROM oracle_insert") == "2500\n"
    assert cluster.run_oracle_sql("SELECT COUNT(*) FROM insert_table;").strip() == "2500"

    node.query("DROP TABLE oracle_insert")


def test_errors(started_cluster):
    address = f"'{cluster.oracle_host}:{cluster.oracle_port}', '{cluster.oracle_service_name}'"
    credentials = f"'{cluster.oracle_user}', '{cluster.oracle_password}'"

    assert "AUTHENTICATION_FAILED" in node.query_and_get_error(
        f"SELECT * FROM oracle({address}, 'numbers_table', '{cluster.oracle_user}', 'wrong')"
    )
    assert "ORA-00942" in node.query_and_get_error(f"SELECT * FROM oracle({address}, 'no_such_table', {credentials})")
    assert "ORA-12514" in node.query_and_get_error(
        f"SELECT * FROM oracle('{cluster.oracle_host}:{cluster.oracle_port}', 'no_such_service', 'numbers_table', {credentials})"
    )
    # An error in the middle of the result.
    assert "ORA-01476" in node.query_and_get_error(
        f"SELECT * FROM oracle({address}, query('SELECT 1 / (15000 - id) AS x FROM numbers_table ORDER BY id'), {credentials})"
    )
    # The connections are usable after the errors.
    numbers_table = oracle("'numbers_table'")
    assert node.query(f"SELECT count() FROM {numbers_table}") == "30000\n"


def test_11g_verifier(started_cluster):
    # A user that has only the 11g verifier of the password: `S:`, the SHA-1 of the password and the salt, the salt.
    # The server of the test derives the session key the new way for this user as well.
    address = f"'{cluster.oracle_host}:{cluster.oracle_port}', '{cluster.oracle_service_name}'"
    password = "Passw0rd_of_11g"
    salt = bytes(range(1, 11))
    verifier = "S:" + hashlib.sha1(password.encode() + salt).hexdigest().upper() + salt.hex().upper()
    in_pluggable_database = f"ALTER SESSION SET CONTAINER = {cluster.oracle_service_name};"

    try:
        cluster.run_oracle_sql(
            f"{in_pluggable_database}\nCREATE USER only_11g IDENTIFIED BY VALUES '{verifier}';\nGRANT CREATE SESSION TO only_11g;",
            as_sysdba=True,
        )
        assert (
            cluster.run_oracle_sql(
                f"{in_pluggable_database}\nSELECT password_versions FROM dba_users WHERE username = 'ONLY_11G';", as_sysdba=True
            ).strip()
            == "11G"
        )

        assert node.query(f"SELECT U FROM oracle({address}, query('SELECT USER AS u FROM dual'), 'only_11g', '{password}')") == "ONLY_11G\n"
        assert "AUTHENTICATION_FAILED" in node.query_and_get_error(
            f"SELECT U FROM oracle({address}, query('SELECT USER AS u FROM dual'), 'only_11g', 'wrong')"
        )
    finally:
        cluster.run_oracle_sql(f"{in_pluggable_database}\nDROP USER IF EXISTS only_11g CASCADE;", as_sysdba=True)


def test_insert_needs_select_privilege(started_cluster):
    # The types of the columns are asked from Oracle before the first row is sent,
    # so the user of an INSERT needs the SELECT privilege on the table along with the INSERT privilege.
    password = "Passw0rd_of_writer"
    privilege_table = (
        f"oracle('{cluster.oracle_host}:{cluster.oracle_port}', '{cluster.oracle_service_name}', 'privilege_table', "
        f"'writer', '{password}', '{cluster.oracle_user}')"
    )
    in_pluggable_database = f"ALTER SESSION SET CONTAINER = {cluster.oracle_service_name};"

    try:
        cluster.run_oracle_sql(
            f"{in_pluggable_database}\n"
            f'CREATE USER writer IDENTIFIED BY "{password}";\n'
            "GRANT CREATE SESSION TO writer;\n"
            f"GRANT INSERT ON {cluster.oracle_user}.privilege_table TO writer;",
            as_sysdba=True,
        )
        error = node.query_and_get_error(f"INSERT INTO FUNCTION {privilege_table} VALUES (1, 'refused')")
        assert "while describing a query" in error
        assert "ORA-41900" in error  # Missing READ privilege.

        cluster.run_oracle_sql(
            f"{in_pluggable_database}\nGRANT SELECT ON {cluster.oracle_user}.privilege_table TO writer;", as_sysdba=True
        )
        node.query(f"INSERT INTO FUNCTION {privilege_table} VALUES (2, 'inserted')")
        # The refused INSERT has left nothing.
        assert cluster.run_oracle_sql("SELECT id || ' ' || s FROM privilege_table;").strip() == "2 inserted"
    finally:
        cluster.run_oracle_sql(f"{in_pluggable_database}\nDROP USER IF EXISTS writer CASCADE;", as_sysdba=True)


def test_low_cardinality(started_cluster):
    # A column that is declared as LowCardinality is read and written as the type inside it.
    address = f"'{cluster.oracle_host}:{cluster.oracle_port}', '{cluster.oracle_service_name}'"
    credentials = f"'{cluster.oracle_user}', '{cluster.oracle_password}'"

    # Many rows in several blocks: Oracle does not send a value that is the same as in the previous row.
    node.query(
        "CREATE TABLE oracle_low_cardinality (ID Int64, GRP LowCardinality(Nullable(Int16)), NAME LowCardinality(String)) "
        f"ENGINE = Oracle({address}, 'numbers_table', {credentials})",
        settings={"allow_suspicious_low_cardinality_types": 1},
    )
    assert node.query(
        "SELECT any(toTypeName(GRP)), any(toTypeName(NAME)), count(), uniqExact(NAME), sum(GRP), "
        "countIf(NAME = concat('name', toString(ID % 100))) FROM oracle_low_cardinality FORMAT TSVRaw",
        settings={"max_block_size": 1000},
    ) == (
        "LowCardinality(Nullable(Int16))\tLowCardinality(String)\t30000\t100\t"
        f"{sum(level % 7 for level in range(1, 30001))}\t30000\n"
    )
    # The conditions on such columns are sent to Oracle and are applied to what is read.
    assert node.query("SELECT count() FROM oracle_low_cardinality WHERE NAME = 'name7' AND GRP = 3") == (
        f"{sum(1 for level in range(1, 30001) if level % 100 == 7 and level % 7 == 3)}\n"
    )
    node.query("DROP TABLE oracle_low_cardinality")

    node.query(
        "CREATE TABLE oracle_low_cardinality (ID Int64, S LowCardinality(Nullable(String))) "
        f"ENGINE = Oracle({address}, 'low_cardinality_table', {credentials})"
    )
    node.query("INSERT INTO oracle_low_cardinality VALUES (1, 'a'), (2, 'a'), (3, NULL), (4, 'b')")
    assert node.query("SELECT ID, S FROM oracle_low_cardinality ORDER BY ID FORMAT TSVRaw") == "1\ta\n2\ta\n3\t\\N\n4\tb\n"
    assert (
        cluster.run_oracle_sql("SELECT COUNT(*) || ' ' || COUNT(s) || ' ' || COUNT(DISTINCT s) FROM low_cardinality_table;").strip()
        == "4 3 2"
    )
    node.query("DROP TABLE oracle_low_cardinality")


def test_create_table_as_table_function(started_cluster):
    # A table that is created from the table function without a column list is stored as a table of the engine.
    iot_table = oracle("'iot_table'")
    node.query(f"CREATE TABLE oracle_as_function AS {iot_table}")

    show_create = node.query("SHOW CREATE TABLE oracle_as_function")
    assert "ENGINE = Oracle(" in show_create
    assert "[HIDDEN]" in show_create
    assert cluster.oracle_password not in show_create

    expected = node.query(f"SELECT * FROM {iot_table} ORDER BY ALL")
    assert node.query("SELECT * FROM oracle_as_function ORDER BY ALL") == expected

    node.query("DETACH TABLE oracle_as_function")
    node.query("ATTACH TABLE oracle_as_function")
    assert node.query("SELECT * FROM oracle_as_function ORDER BY ALL") == expected
    node.query("DROP TABLE oracle_as_function")


def test_redirect(started_cluster):
    # A listener answers with a redirect when another process serves the connection and the listener does not hand
    # the socket over to it, which is what a `SCAN` listener of a cluster does. Here the other process is a dispatcher
    # of shared servers, and the listener is told not to hand the connections over.
    dispatcher = f"(ADDRESS=(PROTOCOL=TCP)(HOST={cluster.oracle_host})(PORT=1522))"
    listener_config = '"$ORACLE_HOME/network/admin/listener.ora"'
    session_server = oracle("query('SELECT server AS s FROM v$session WHERE sid = SYS_CONTEXT(''USERENV'', ''SID'')')")
    numbers_table = oracle("'numbers_table'")

    cluster.run_oracle_sql(
        f"ALTER SESSION SET CONTAINER = {cluster.oracle_service_name};\nGRANT SELECT ON v_$session TO {cluster.oracle_user};",
        as_sysdba=True,
    )
    assert node.query(f"SELECT S FROM {session_server}") == "DEDICATED\n"
    shared_servers = cluster.run_oracle_sql("SELECT value FROM v$parameter WHERE name = 'shared_servers';", as_sysdba=True).strip()

    # Oracle registers the dispatcher under the host name of its machine, so only the port is known here.
    redirect_message = "redirects to [^ ]*:1522"
    redirects_before = int(node.count_in_log(redirect_message))

    try:
        cluster.exec_in_container(
            cluster.oracle_id,
            ["bash", "-c", f"echo 'DIRECT_HANDOFF_TTC_LISTENER = OFF' >> {listener_config} && lsnrctl reload"],
        )
        cluster.run_oracle_sql(
            f"ALTER SYSTEM SET SHARED_SERVERS = 1 SCOPE = MEMORY;\nALTER SYSTEM SET DISPATCHERS = '{dispatcher}(DISPATCHERS=1)' SCOPE = MEMORY;\n"
            "ALTER SYSTEM REGISTER;",
            as_sysdba=True,
        )

        # The listener learns about the dispatcher when the database registers with it.
        assert_eq_with_retry(node, f"SELECT S FROM {session_server}", "SHARED", retry_count=120, sleep_time=0.5, ignore_error=True)
        assert int(node.count_in_log(redirect_message)) > redirects_before
        assert node.query(f"SELECT count(), sum(ID) FROM {numbers_table}") == "30000\t450015000\n"
    finally:
        cluster.run_oracle_sql(
            f"ALTER SYSTEM SET DISPATCHERS = '{dispatcher}(DISPATCHERS=0)' SCOPE = MEMORY;\n"
            f"ALTER SYSTEM SET SHARED_SERVERS = {shared_servers} SCOPE = MEMORY;",
            as_sysdba=True,
        )
        cluster.exec_in_container(
            cluster.oracle_id,
            ["bash", "-c", f"sed -i '/^DIRECT_HANDOFF_TTC_LISTENER/d' {listener_config} && lsnrctl reload"],
        )
        cluster.run_oracle_sql("ALTER SYSTEM REGISTER;", as_sysdba=True)

    # The connections are served the usual way again.
    assert_eq_with_retry(node, f"SELECT S FROM {session_server}", "DEDICATED", retry_count=120, sleep_time=0.5, ignore_error=True)
