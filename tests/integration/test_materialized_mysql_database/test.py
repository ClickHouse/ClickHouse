import pymysql
import pytest

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import mysql_pass

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    user_configs=["configs/users.xml"],
    with_mysql8=True,
    stay_alive=True,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


class MySQL:
    def __init__(self, started_cluster):
        self.connection = pymysql.connect(
            user="root",
            password=mysql_pass,
            host=started_cluster.mysql8_ip,
            port=started_cluster.mysql8_port,
            charset="utf8mb4",
            autocommit=True,
        )

    def query(self, *queries):
        """Runs the queries in one session and returns the rows of the last one."""
        with self.connection.cursor() as cursor:
            for query in queries:
                cursor.execute(query)
            return cursor.fetchall()


@pytest.fixture
def mysql(started_cluster):
    res = MySQL(started_cluster)
    yield res
    res.connection.close()


def create_mysql_database(mysql, name):
    mysql.query(
        f"DROP DATABASE IF EXISTS {name}",
        f"CREATE DATABASE {name} DEFAULT CHARACTER SET utf8mb4",
    )


def sync(name):
    """Waits until ClickHouse has everything which MySQL has by now."""
    node.query(f"SYSTEM SYNC DATABASE REPLICA {name}", settings={"receive_timeout": 120})


def create_materialized_database(name, table_overrides=""):
    node.query(f"DROP DATABASE IF EXISTS {name} SYNC")
    node.query(
        f"CREATE DATABASE {name} ENGINE = MaterializedMySQL('mysql80:3306', '{name}', 'root', '{mysql_pass}') {table_overrides}"
    )
    sync(name)


def drop_databases(mysql, name):
    node.query(f"DROP DATABASE {name} SYNC")
    mysql.query(f"DROP DATABASE {name}")


def test_rows_and_queries(started_cluster, mysql):
    db = "mm_rows"
    create_mysql_database(mysql, db)
    mysql.query(
        f"CREATE TABLE {db}.t (id INT PRIMARY KEY, name VARCHAR(100), amount DECIMAL(10, 2), created DATETIME(3) NOT NULL)",
        f"INSERT INTO {db}.t VALUES (1, 'one', 1.10, '2024-01-01 10:00:00.123'), (2, 'two', NULL, '2024-01-02 10:00:00'), (3, NULL, 3.30, '2024-01-03 10:00:00')",
        f"CREATE TABLE {db}.composite (a INT, b VARCHAR(20), c INT, PRIMARY KEY (b, a))",
        f"INSERT INTO {db}.composite VALUES (1, 'x', 10), (2, 'x', 20), (1, 'y', 30)",
        f"CREATE TABLE {db}.no_key (a INT)",
    )
    create_materialized_database(db)

    # The rows which were in MySQL before the database was created.
    assert node.query(f"SELECT * FROM {db}.t ORDER BY id") == (
        "1\tone\t1.1\t2024-01-01 10:00:00.123\n"
        "2\ttwo\t\\N\t2024-01-02 10:00:00.000\n"
        "3\t\\N\t3.3\t2024-01-03 10:00:00.000\n"
    )
    assert node.query(f"SELECT * FROM {db}.composite ORDER BY b, a") == "1\tx\t10\n2\tx\t20\n1\ty\t30\n"
    assert node.query(f"SELECT name FROM system.tables WHERE database = '{db}' ORDER BY name") == "composite\nt\n"
    # The tables are read, and the binary log is read from then on.
    assert node.query(f"SELECT status FROM system.materialized_mysql_databases WHERE database = '{db}'") == "Replicating\n"
    assert (
        node.query(f"SELECT status FROM system.materialized_mysql_tables WHERE database = '{db}' AND table = 'no_key'")
        == "skipped\n"
    )
    # A backup without the table which is not replicated would look complete: it is refused, unless it is without the table.
    assert "CANNOT_BACKUP_TABLE" in node.query_and_get_error(f"BACKUP DATABASE {db} TO Null")
    assert "BACKUP_CREATED" in node.query(f"BACKUP DATABASE {db} EXCEPT TABLES {db}.no_key TO Null")

    # The changes of the rows, with a change of a primary key, a rolled back transaction and a savepoint.
    mysql.query(
        f"INSERT INTO {db}.t VALUES (4, 'four', 4.40, '2024-01-04 10:00:00')",
        f"UPDATE {db}.t SET name = 'ONE', amount = amount + 100 WHERE id = 1",
        f"DELETE FROM {db}.t WHERE id = 2",
        f"UPDATE {db}.t SET id = 30 WHERE id = 3",
        "BEGIN",
        f"INSERT INTO {db}.t VALUES (100, 'rolled back', NULL, '2024-01-05 10:00:00')",
        "ROLLBACK",
        "BEGIN",
        f"INSERT INTO {db}.t VALUES (101, 'committed', NULL, '2024-01-05 10:00:00')",
        "SAVEPOINT s",
        f"INSERT INTO {db}.t VALUES (102, 'rolled back to the savepoint', NULL, '2024-01-05 10:00:00')",
        "ROLLBACK TO SAVEPOINT s",
        f"UPDATE {db}.t SET name = 'changed' WHERE id = 101",
        "COMMIT",
        f"UPDATE {db}.composite SET c = c + 1, a = a + 10 WHERE b = 'x'",
        f"DELETE FROM {db}.composite WHERE b = 'y'",
    )
    sync(db)
    assert node.query(f"SELECT * FROM {db}.t ORDER BY id") == (
        "1\tONE\t101.1\t2024-01-01 10:00:00.123\n"
        "4\tfour\t4.4\t2024-01-04 10:00:00.000\n"
        "30\t\\N\t3.3\t2024-01-03 10:00:00.000\n"
        "101\tchanged\t\\N\t2024-01-05 10:00:00.000\n"
    )
    assert node.query(f"SELECT * FROM {db}.composite ORDER BY b, a") == "11\tx\t11\n12\tx\t21\n"

    # A query sees the rows as they are in MySQL without `FINAL`, wherever the table is in the query.
    assert node.query(f"SELECT count() FROM {db}.t") == "4\n"
    assert node.query(f"SELECT (SELECT count() FROM {db}.t), count() FROM {db}.t AS x") == "4\t4\n"
    assert node.query(f"SELECT count() FROM {db}.t AS a INNER JOIN {db}.t AS b USING (id)") == "4\n"
    assert node.query(f"SELECT count() FROM merge('{db}', '^t$')") == "4\n"
    # The versions of the rows and the deleted rows are seen by a query which asks for the version.
    assert node.query(f"SELECT count() > 4 FROM {db}.t WHERE _version > 0") == "1\n"
    assert node.query(f"SELECT count() FROM {db}.t WHERE id = 2 AND _is_deleted AND _version > 0") == "1\n"

    # The tables are what the tables of MySQL are.
    assert "TABLE_IS_READ_ONLY" in node.query_and_get_error(f"INSERT INTO {db}.t VALUES (5, 'five', 5, now())")
    assert "TABLE_IS_READ_ONLY" in node.query_and_get_error(
        f"ALTER TABLE {db}.t DELETE WHERE id = 1 SETTINGS mutations_sync = 2"
    )
    assert "TABLE_IS_READ_ONLY" in node.query_and_get_error(
        f"ALTER TABLE {db}.t UPDATE amount = 0 WHERE id = 1 SETTINGS mutations_sync = 2"
    )
    assert "QUERY_NOT_ALLOWED" in node.query_and_get_error(f"DROP TABLE {db}.t")
    assert "TABLE_IS_READ_ONLY" in node.query_and_get_error(f"TRUNCATE ALL TABLES FROM {db}")
    assert "TABLE_IS_READ_ONLY" in node.query_and_get_error(
        f"ALTER TABLE {db}.t MOVE PARTITION tuple() TO TABLE {db}.composite"
    )
    assert node.query(f"SELECT count() FROM {db}.t") == "4\n"

    drop_databases(mysql, db)


def test_schema_changes(started_cluster, mysql):
    db = "mm_schema"
    create_mysql_database(mysql, db)
    create_materialized_database(
        db, "TABLE OVERRIDE overridden (COLUMNS (value Int64) PARTITION BY intDiv(id, 10))"
    )

    mysql.query(
        f"CREATE TABLE {db}.t (id INT PRIMARY KEY, name VARCHAR(100))",
        f"INSERT INTO {db}.t VALUES (1, 'one'), (2, 'two')",
        f"ALTER TABLE {db}.t ADD COLUMN n INT NOT NULL DEFAULT 42 AFTER id, ADD COLUMN extra VARCHAR(10)",
        f"INSERT INTO {db}.t (id, name) VALUES (3, 'three')",
        f"ALTER TABLE {db}.t CHANGE COLUMN name title VARCHAR(200), MODIFY COLUMN n BIGINT NOT NULL DEFAULT 42, DROP COLUMN extra",
        f"UPDATE {db}.t SET n = 7 WHERE id = 1",
    )
    sync(db)
    assert node.query(f"SELECT * FROM {db}.t ORDER BY id") == "1\t7\tone\n2\t42\ttwo\n3\t42\tthree\n"
    assert node.query(
        f"SELECT name, type FROM system.columns WHERE database = '{db}' AND table = 't' AND default_kind != 'MATERIALIZED' ORDER BY position"
    ) == "id\tInt32\nn\tInt64\ntitle\tNullable(String)\n"

    # MySQL cuts the values of a column which becomes shorter, without events in the binary log:
    # the table is read again.
    mysql.query("SET SESSION sql_mode = ''", f"ALTER TABLE {db}.t MODIFY COLUMN title VARCHAR(2)")
    sync(db)
    assert node.query(f"SELECT title FROM {db}.t ORDER BY id") == "on\ntw\nth\n"

    # In the strict mode MySQL does not convert the values of a column which becomes not nullable:
    # the column becomes not nullable in ClickHouse as well.
    mysql.query(
        "SET SESSION sql_mode = 'STRICT_ALL_TABLES'",
        f"ALTER TABLE {db}.t MODIFY COLUMN title VARCHAR(2) NOT NULL",
        "SET SESSION sql_mode = ''",
    )
    sync(db)
    assert node.query(
        f"SELECT type FROM system.columns WHERE database = '{db}' AND table = 't' AND name = 'title'"
    ) == "String\n"
    assert node.query(f"SELECT status FROM system.materialized_mysql_tables WHERE database = '{db}' AND table = 't'") == "replicating\n"
    assert node.query(f"SELECT title FROM {db}.t ORDER BY id") == "on\ntw\nth\n"

    # A change of the primary key makes ClickHouse read the table again.
    mysql.query(
        f"RENAME TABLE {db}.t TO {db}.renamed",
        f"ALTER TABLE {db}.renamed DROP PRIMARY KEY, ADD PRIMARY KEY (id, n)",
        f"INSERT INTO {db}.renamed VALUES (4, 1, 'four')",
        f"CREATE TABLE {db}.to_drop (id INT PRIMARY KEY)",
        f"CREATE TABLE {db}.to_truncate (id INT PRIMARY KEY)",
        f"INSERT INTO {db}.to_truncate VALUES (1), (2)",
        f"TRUNCATE TABLE {db}.to_truncate",
        f"INSERT INTO {db}.to_truncate VALUES (3)",
        f"DROP TABLE {db}.to_drop",
    )
    sync(db)
    assert node.query(f"SELECT name FROM system.tables WHERE database = '{db}' ORDER BY name") == "renamed\nto_truncate\n"
    assert node.query(f"SELECT * FROM {db}.renamed ORDER BY id") == "1\t7\ton\n2\t42\ttw\n3\t42\tth\n4\t1\tfo\n"
    assert node.query(f"SELECT sorting_key FROM system.tables WHERE database = '{db}' AND name = 'renamed'") == "id, n\n"
    assert node.query(f"SELECT * FROM {db}.to_truncate") == "3\n"

    # The comments whose content MySQL executes (or does not: then it writes them to the binary log as usual comments),
    # and a column which gets the binary character set of the table: `CHAR` is `BINARY` then.
    mysql.query(
        f"CREATE TABLE {db}.comments (id INT PRIMARY KEY /*!999999 , ghost INT */ /*M! , maria INT */ /*!50000 , b CHAR(4) */) DEFAULT CHARSET = binary",
        f"INSERT INTO {db}.comments VALUES (1, 'a')",
    )
    sync(db)
    assert node.query(f"SELECT id, hex(b) FROM {db}.comments") == "1\t61000000\n"

    # A table override. The names of its columns are compared as MySQL compares them: without the case.
    mysql.query(
        f"CREATE TABLE {db}.overridden (id INT PRIMARY KEY, Value INT NOT NULL)",
        f"INSERT INTO {db}.overridden VALUES (1, 10), (20, 200)",
    )
    sync(db)
    assert node.query(
        f"SELECT name, type FROM system.columns WHERE database = '{db}' AND table = 'overridden' AND default_kind != 'MATERIALIZED' ORDER BY position"
    ) == "id\tInt32\nValue\tInt64\n"
    assert node.query(f"SELECT partition_key FROM system.tables WHERE database = '{db}' AND name = 'overridden'") == "intDiv(id, 10)\n"
    assert node.query(f"SELECT * FROM {db}.overridden ORDER BY id") == "1\t10\n20\t200\n"

    # The server makes the actions of the foreign keys without writing the changed rows to the binary log:
    # a table with such an action is not replicated, and it is when the foreign key is dropped.
    mysql.query(
        f"CREATE TABLE {db}.parent (id INT PRIMARY KEY)",
        f"CREATE TABLE {db}.child (id INT PRIMARY KEY, parent_id INT, CONSTRAINT child_fk FOREIGN KEY (parent_id) REFERENCES {db}.parent (id) ON DELETE CASCADE)",
        f"INSERT INTO {db}.parent VALUES (1), (2)",
        f"INSERT INTO {db}.child VALUES (10, 1), (20, 2)",
        f"DELETE FROM {db}.parent WHERE id = 1",
    )
    sync(db)
    assert node.query(
        f"SELECT status, message LIKE '%foreign key with the action `ON DELETE CASCADE`%' FROM system.materialized_mysql_tables WHERE database = '{db}' AND table = 'child'"
    ) == "skipped\t1\n"
    mysql.query(f"ALTER TABLE {db}.child DROP FOREIGN KEY child_fk")
    sync(db)
    assert node.query(f"SELECT * FROM {db}.child ORDER BY id") == "20\t2\n"

    # A column with the default `CURRENT_TIMESTAMP` gets the time of the statement in the rows which are already in the table,
    # without events of the rows in the binary log: the time is taken from the event of the statement,
    # with its time zone and its microseconds.
    mysql.query(
        f"CREATE TABLE {db}.backfill (id INT PRIMARY KEY)",
        f"INSERT INTO {db}.backfill VALUES (1), (2)",
        "SET SESSION time_zone = '+03:00'",
        "SET SESSION timestamp = 1735689600.123456",
        f"ALTER TABLE {db}.backfill ADD COLUMN ts6 DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), "
        "ADD COLUMN ts0 DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP",
        "SET SESSION timestamp = DEFAULT",
        "SET SESSION time_zone = DEFAULT",
    )
    expected = "1\t2025-01-01 03:00:00.123456\t2025-01-01 03:00:00\n2\t2025-01-01 03:00:00.123456\t2025-01-01 03:00:00\n"
    assert mysql.query(
        f"SELECT id, DATE_FORMAT(ts6, '%Y-%m-%d %H:%i:%s.%f'), DATE_FORMAT(ts0, '%Y-%m-%d %H:%i:%s') FROM {db}.backfill ORDER BY id"
    ) == ((1, "2025-01-01 03:00:00.123456", "2025-01-01 03:00:00"), (2, "2025-01-01 03:00:00.123456", "2025-01-01 03:00:00"))
    sync(db)
    assert node.query(f"SELECT * FROM {db}.backfill ORDER BY id") == expected

    # MySQL computes these values itself, without events of the rows: a default with an exponent, the values of an `ENUM`
    # converted to the character set of the column, a new order of the values of an `ENUM` which a case-insensitive collation
    # finds differently. The tables are read again and have what MySQL has.
    mysql.query(
        "SET SESSION sql_mode = ''",
        f"CREATE TABLE {db}.evaluated (id INT PRIMARY KEY, e ENUM('a', 'A') CHARACTER SET binary)",
        f"INSERT INTO {db}.evaluated VALUES (1, 1), (2, 2)",
        f"ALTER TABLE {db}.evaluated ADD d DECIMAL(10, 2) DEFAULT 1.0e1",
        f"ALTER TABLE {db}.evaluated MODIFY e ENUM('A', 'a') CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci",
        f"CREATE TABLE {db}.enum_charset (id INT PRIMARY KEY, e ENUM('é') CHARACTER SET ascii)",
        f"INSERT INTO {db}.enum_charset VALUES (1, 1)",
        # `utf8mb4_unicode_ci` ignores the control characters: `a` and `a\0` are equal there.
        f"CREATE TABLE {db}.enum_control (id INT PRIMARY KEY, e ENUM('a', 'a\\0') CHARACTER SET binary)",
        f"INSERT INTO {db}.enum_control VALUES (1, 1), (2, 2)",
        f"ALTER TABLE {db}.enum_control MODIFY e ENUM('a\\0', 'a') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci",
        # A number is the ordinal of a value of an `ENUM` and the bits of the values of a `SET`, it has its own form
        # in a string, and a hexadecimal literal is a number in a numeric column.
        f"CREATE TABLE {db}.numeric_defaults (id INT PRIMARY KEY)",
        f"INSERT INTO {db}.numeric_defaults VALUES (1)",
        f"ALTER TABLE {db}.numeric_defaults ADD e ENUM('2', 'x') DEFAULT 2, ADD s SET('2', 'x') DEFAULT 2, "
        "ADD b VARCHAR(10) DEFAULT b'01000001', ADD h INT DEFAULT X'31', ADD z VARCHAR(10) DEFAULT 001",
        "SET SESSION sql_mode = DEFAULT",
    )
    sync(db)
    for table, mysql_columns, columns in [
        ("evaluated", "id, HEX(e), CAST(d AS UNSIGNED)", "id, hex(e), toUInt64(d)"),
        ("enum_charset", "id, HEX(e)", "id, hex(e)"),
        ("enum_control", "id, HEX(e)", "id, hex(e)"),
        ("numeric_defaults", "id, e, s, b, h, z", "id, e, s, b, h, z"),
    ]:
        rows = mysql.query(f"SELECT {mysql_columns} FROM {db}.{table} ORDER BY id")
        expected = "".join("\t".join(str(value) for value in row) + "\n" for row in rows)
        assert node.query(f"SELECT {columns} FROM {db}.{table} ORDER BY id") == expected

    assert (
        node.query(f"SELECT DISTINCT status FROM system.materialized_mysql_tables WHERE database = '{db}'")
        == "replicating\n"
    )

    drop_databases(mysql, db)


def test_types(started_cluster, mysql):
    db = "mm_types"
    definition = """
    (
        id INT PRIMARY KEY,
        c_tinyint TINYINT, c_bigint_u BIGINT UNSIGNED, c_bool BOOLEAN,
        c_float FLOAT, c_double DOUBLE, c_decimal DECIMAL(30, 10),
        c_date DATE, c_datetime DATETIME(6), c_timestamp TIMESTAMP(3) NULL, c_time TIME(3), c_year YEAR,
        c_char CHAR(10), c_text TEXT, c_binary BINARY(4), c_blob BLOB, c_bit BIT(10),
        c_enum ENUM('small', 'large'), c_set SET('a', 'b', 'c'), c_json JSON,
        c_latin1 VARCHAR(20) CHARACTER SET latin1
    )"""
    rows = """
        (1, -128, 18446744073709551615, TRUE, 1.5, -2.25, 12345678901234567890.0123456789,
         '2024-02-29', '2024-02-29 23:59:59.123456', '2024-02-29 12:00:00.5', '-838:59:59.000', 2024,
         'char', 'текст 😀', 'ab', x'00ff10', b'1000000001',
         'large', 'a,c', '{"k": [1, 2.5, "s", null, true], "n": {"x": 1}}', 'café'),
        (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
         NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
        (3, 127, 0, FALSE, 0, 0, -0.0000000001,
         '1970-01-02', '1970-01-02 00:00:00', '2001-01-01 00:00:00', '838:59:59', 1901,
         '', '', '', '', b'0', 'small', '', '[]', '')"""

    create_mysql_database(mysql, db)
    # The rows of one table are read by a query, and the rows of another one are read from the binary log:
    # the values must be the same.
    mysql.query(
        "SET time_zone = '+03:00'",
        f"CREATE TABLE {db}.dump {definition}",
        f"INSERT INTO {db}.dump VALUES {rows}",
    )
    create_materialized_database(db)
    mysql.query(
        "SET time_zone = '+03:00'",
        f"CREATE TABLE {db}.binlog {definition}",
        f"INSERT INTO {db}.binlog VALUES {rows}",
    )
    sync(db)

    select = """
        SELECT id, c_tinyint, c_bigint_u, c_bool, c_float, c_double, c_decimal, c_date, c_datetime,
            toTimeZone(c_timestamp, 'UTC'), c_time, c_year, c_char, c_text, hex(c_binary), hex(c_blob), c_bit,
            c_enum, c_set, c_json, c_latin1
        FROM {} ORDER BY id"""
    expected = (
        "1\t-128\t18446744073709551615\t1\t1.5\t-2.25\t12345678901234567890.0123456789\t2024-02-29\t"
        "2024-02-29 23:59:59.123456\t2024-02-29 09:00:00.500\t-838:59:59.000\t2024\tchar\tтекст 😀\t61620000\t00FF10\t513\t"
        'large\ta,c\t{"k": [1, 2.5, "s", null, true], "n": {"x": 1}}\tcafé\n'
        "2\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\n"
        "3\t127\t0\t0\t0\t0\t-0.0000000001\t1970-01-02\t"
        "1970-01-02 00:00:00.000000\t2000-12-31 21:00:00.000\t838:59:59.000\t1901\t\t\t00000000\t\t0\t"
        "small\t\t[]\t\n"
    )
    assert node.query(select.format(f"{db}.dump")) == expected
    assert node.query(select.format(f"{db}.binlog")) == expected
    assert node.query(f"SELECT count() FROM (SELECT * FROM {db}.dump EXCEPT SELECT * FROM {db}.binlog)") == "0\n"

    drop_databases(mysql, db)


HIDDEN_MESSAGE = "(it is shown to the users who are allowed to read all the rows of all the tables of the database)"


def check_restricted_diagnostics(db):
    """The tables `t` and `other` of the database are broken, and the message of `t` has the statement from the binary log
    with the values of the rows. The users who are not allowed to read all the rows of all the tables do not see the messages,
    and the users who are not allowed to see a table do not see its name."""
    users = ["mm_table_reader", "mm_metadata_reader", "mm_policy_reader"]
    for user in users:
        node.query(f"DROP USER IF EXISTS {user}")
        node.query(f"CREATE USER {user}")
        node.query(f"GRANT SYSTEM SYNC DATABASE REPLICA ON {db}.* TO {user}")
        # `select_from_system_db_requires_grant` is enabled in the tests.
        node.query(f"GRANT SELECT ON system.materialized_mysql_tables TO {user}")
        node.query(f"GRANT SELECT ON system.materialized_mysql_databases TO {user}")
    node.query(f"GRANT SELECT ON {db}.t TO mm_table_reader")
    node.query(f"GRANT SHOW TABLES ON {db}.* TO mm_metadata_reader")
    node.query(f"GRANT SELECT ON {db}.* TO mm_policy_reader")
    node.query(f"CREATE ROW POLICY OR REPLACE mm_policy ON {db}.t USING id = 3 TO mm_policy_reader")
    # The user who can read everything: with `throw_on_unmatched_row_policies` (enabled in the tests)
    # a user who has no policy for the table is not allowed to read it.
    node.query(f"CREATE ROW POLICY OR REPLACE mm_policy_all ON {db}.t USING 1 TO default")

    tables_query = (
        f"SELECT table, message IN ('', '{HIDDEN_MESSAGE}'), message LIKE '%as a statement%' "
        f"FROM system.materialized_mysql_tables WHERE database = '{db}' AND status = 'broken' ORDER BY table"
    )
    databases_query = f"SELECT arraySort(broken_tables), last_error IN ('', '{HIDDEN_MESSAGE}') FROM system.materialized_mysql_databases WHERE database = '{db}'"
    sync_query = f"SYSTEM SYNC DATABASE REPLICA {db}"

    try:
        # The control: the user who can read everything sees the messages.
        assert node.query(tables_query).splitlines()[1] == "t\t0\t1"
        error = node.query_and_get_error(sync_query, settings={"receive_timeout": 120})
        assert "`other`" in error and "`t`" in error and "not allowed to see" not in error

        # Only one table is allowed: the name of the other table is not shown, and the messages are hidden.
        assert node.query(tables_query, user="mm_table_reader") == "t\t1\t0\n"
        assert node.query(databases_query, user="mm_table_reader") == "['t']\t1\n"
        error = node.query_and_get_error(sync_query, user="mm_table_reader", settings={"receive_timeout": 120})
        assert "`t`, and the tables which you are not allowed to see" in error
        assert "other" not in error

        # The names of the tables are allowed, but not their rows.
        for user in ["mm_metadata_reader", "mm_policy_reader"]:
            assert node.query(tables_query, user=user) == "other\t1\t0\nt\t1\t0\n"
            assert node.query(databases_query, user=user) == "['other','t']\t1\n"
            error = node.query_and_get_error(sync_query, user=user, settings={"receive_timeout": 120})
            assert "`other`" in error and "`t`" in error and "not allowed to see" not in error
    finally:
        node.query(f"DROP ROW POLICY IF EXISTS mm_policy ON {db}.t")
        node.query(f"DROP ROW POLICY IF EXISTS mm_policy_all ON {db}.t")
        for user in users:
            node.query(f"DROP USER IF EXISTS {user}")


def test_restarts_and_commands(started_cluster, mysql):
    db = "mm_restarts"
    create_mysql_database(mysql, db)
    mysql.query(
        f"CREATE TABLE {db}.t (id INT PRIMARY KEY, v INT)",
        f"INSERT INTO {db}.t VALUES (1, 1)",
        f"CREATE TABLE {db}.other (id INT PRIMARY KEY)",
        f"INSERT INTO {db}.other VALUES (1)",
    )
    create_materialized_database(db)

    # The changes which were made while ClickHouse was down are read from where it has stopped.
    node.stop_clickhouse()
    mysql.query(f"INSERT INTO {db}.t VALUES (2, 2)", f"UPDATE {db}.t SET v = 10 WHERE id = 1")
    node.start_clickhouse()
    sync(db)
    assert node.query(f"SELECT * FROM {db}.t ORDER BY id") == "1\t10\n2\t2\n"
    assert node.query(f"SELECT sum(rows_read) FROM system.materialized_mysql_tables WHERE database = '{db}'") == "0\n"

    # MySQL closes the connection. The connection of ClickHouse from before the restart can still be in the list.
    connections = mysql.query(
        "SELECT id FROM information_schema.processlist WHERE command LIKE 'Binlog Dump%'"
    )
    assert len(connections) >= 1
    for (connection_id,) in connections:
        try:
            mysql.query(f"KILL {connection_id}")
        except pymysql.err.OperationalError:
            # It has ended by itself.
            pass
    mysql.query(f"INSERT INTO {db}.t VALUES (3, 3)")
    sync(db)
    assert node.query(f"SELECT * FROM {db}.t ORDER BY id") == "1\t10\n2\t2\n3\t3\n"

    # A table is read from MySQL again on request. What was changed in it in ClickHouse is kept.
    node.query(f"ALTER TABLE {db}.t ADD INDEX idx_v v TYPE minmax GRANULARITY 1")
    node.query(f"ALTER TABLE {db}.t MODIFY COMMENT 'a replica'")
    node.query(f"SYSTEM RESTART REPLICA {db}.t")
    mysql.query(f"DELETE FROM {db}.t WHERE id = 2")
    sync(db)
    assert node.query(f"SELECT * FROM {db}.t ORDER BY id") == "1\t10\n3\t3\n"
    definition = node.query(f"SHOW CREATE TABLE {db}.t")
    assert "INDEX idx_v v TYPE minmax GRANULARITY 1" in definition
    assert "COMMENT \\'a replica\\'" in definition
    assert (
        node.query(f"SELECT rows_read > 0 FROM system.materialized_mysql_tables WHERE database = '{db}' AND table = 't'")
        == "1\n"
    )

    # A change which is in the binary log as a statement and not as the changed rows cannot be applied, and the binary log
    # does not tell which tables the statement has changed (the triggers and the stored functions change tables too):
    # the replication of the tables of the database stops, and it is told instead of the stale data being shown as up to date.
    mysql.query(
        "SET SESSION binlog_format = 'STATEMENT'",
        f"UPDATE {db}.t SET v = 100 WHERE id = 1",
        "SET SESSION binlog_format = 'ROW'",
    )
    assert "has stopped" in node.query_and_get_error(
        f"SYSTEM SYNC DATABASE REPLICA {db}", settings={"receive_timeout": 120}
    )
    assert (
        node.query(
            f"SELECT status, message LIKE '%as a statement%' FROM system.materialized_mysql_tables WHERE database = '{db}' AND table = 't'"
        )
        == "broken\t1\n"
    )
    assert (
        node.query(f"SELECT arraySort(broken_tables) FROM system.materialized_mysql_databases WHERE database = '{db}'")
        == "['other','t']\n"
    )
    check_restricted_diagnostics(db)
    node.query(f"SYSTEM RESTART REPLICA {db}.other")
    # A backup would have the stale table as if it were the table of MySQL: it is refused, unless it is without the table.
    assert "CANNOT_BACKUP_TABLE" in node.query_and_get_error(f"BACKUP DATABASE {db} TO Null")
    assert "BACKUP_CREATED" in node.query(f"BACKUP DATABASE {db} EXCEPT TABLES {db}.t TO Null")
    node.query(f"SYSTEM RESTART REPLICA {db}.t")
    sync(db)
    assert node.query(f"SELECT * FROM {db}.t ORDER BY id") == "1\t100\n3\t3\n"
    assert node.query(f"SELECT broken_tables FROM system.materialized_mysql_databases WHERE database = '{db}'") == "[]\n"
    assert "BACKUP_CREATED" in node.query(f"BACKUP DATABASE {db} TO Null")

    # A table which is detached permanently is not replicated anymore.
    node.query(f"DETACH TABLE {db}.other PERMANENTLY")
    mysql.query(f"INSERT INTO {db}.other VALUES (2)")
    sync(db)
    assert node.query(f"SELECT name FROM system.tables WHERE database = '{db}'") == "t\n"
    assert "materialized_mysql_exclude_tables_list = \\'`other`\\'" in node.query(f"SHOW CREATE DATABASE {db}")

    drop_databases(mysql, db)
