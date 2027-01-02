import random
import threading

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.postgres_utility import (
    PostgresManager,
    check_several_tables_are_synchronized,
    check_tables_are_synchronized,
    create_postgres_schema,
    create_postgres_table_with_schema,
)
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=["configs/log_conf.xml"],
    user_configs=["configs/users.xml"],
    with_postgres=True,
    stay_alive=True,
)

instance2 = cluster.add_instance(
    "instance2",
    main_configs=["configs/log_conf.xml", "configs/merge_tree_too_many_parts.xml"],
    user_configs=["configs/users.xml"],
    with_postgres=True,
    stay_alive=True,
)


pg_manager = PostgresManager()
pg_manager2 = PostgresManager()
pg_manager_instance2 = PostgresManager()


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        pg_manager.init(
            instance,
            cluster.postgres_ip,
            cluster.postgres_port,
            default_database="postgres_database",
        )
        pg_manager_instance2.init(
            instance2,
            cluster.postgres_ip,
            cluster.postgres_port,
            default_database="postgres_database",
            postgres_db_exists=True,
        )
        pg_manager2.init(
            instance2, cluster.postgres_ip, cluster.postgres_port, "postgres_database2"
        )

        yield cluster

    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def setup_teardown():
    print("PostgreSQL is available - running test")
    yield  # run test
    pg_manager.restart()


def test_add_new_table_to_replication(started_cluster):
    NUM_TABLES = 5

    pg_manager.create_and_fill_postgres_tables(NUM_TABLES, 10000)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    check_several_tables_are_synchronized(instance, NUM_TABLES)

    result = instance.query("SHOW TABLES FROM test_database")
    assert (
        result
        == "postgresql_replica_0\npostgresql_replica_1\npostgresql_replica_2\npostgresql_replica_3\npostgresql_replica_4\n"
    )

    table_name = "postgresql_replica_5"
    pg_manager.create_and_fill_postgres_table(table_name)

    result = instance.query("SHOW CREATE DATABASE test_database")
    assert (
        result[:63]
        == "CREATE DATABASE test_database\\nENGINE = MaterializedPostgreSQL("
    )  # Check without ip
    assert result[-51:] == "\\'postgres_database\\', \\'postgres\\', \\'[HIDDEN]\\')\n"

    result = instance.query_and_get_error(
        "ALTER DATABASE test_database MODIFY SETTING materialized_postgresql_tables_list='tabl1'"
    )
    assert (
        "Changing setting `materialized_postgresql_tables_list` is not allowed"
        in result
    )

    result = instance.query_and_get_error(
        "ALTER DATABASE test_database MODIFY SETTING materialized_postgresql_tables='tabl1'"
    )
    assert "Database engine MaterializedPostgreSQL does not support setting" in result

    instance.query(f"ATTACH TABLE test_database.{table_name}")

    result = instance.query("SHOW TABLES FROM test_database")
    assert (
        result
        == "postgresql_replica_0\npostgresql_replica_1\npostgresql_replica_2\npostgresql_replica_3\npostgresql_replica_4\npostgresql_replica_5\n"
    )

    check_tables_are_synchronized(instance, table_name)
    instance.query(
        f"INSERT INTO postgres_database.{table_name} SELECT number, number from numbers(10000, 10000)"
    )
    check_tables_are_synchronized(instance, table_name)

    result = instance.query_and_get_error(f"ATTACH TABLE test_database.{table_name}")
    assert "Table test_database.postgresql_replica_5 already exists" in result

    result = instance.query_and_get_error("ATTACH TABLE test_database.unknown_table")
    assert "PostgreSQL table unknown_table does not exist" in result

    result = instance.query("SHOW CREATE DATABASE test_database")
    assert (
        result[:63]
        == "CREATE DATABASE test_database\\nENGINE = MaterializedPostgreSQL("
    )
    assert (
        result[-180:]
        == ")\\nSETTINGS materialized_postgresql_tables_list = \\'postgresql_replica_0,postgresql_replica_1,postgresql_replica_2,postgresql_replica_3,postgresql_replica_4,postgresql_replica_5\\'\n"
    )

    table_name = "postgresql_replica_6"
    pg_manager.create_postgres_table(table_name)
    instance.query(
        "INSERT INTO postgres_database.{} SELECT number, number from numbers(10000)".format(
            table_name
        )
    )
    instance.query(f"ATTACH TABLE test_database.{table_name}")

    instance.restart_clickhouse()

    table_name = "postgresql_replica_7"
    pg_manager.create_postgres_table(table_name)
    instance.query(
        "INSERT INTO postgres_database.{} SELECT number, number from numbers(10000)".format(
            table_name
        )
    )
    instance.query(f"ATTACH TABLE test_database.{table_name}")

    result = instance.query("SHOW CREATE DATABASE test_database")
    assert (
        result[:63]
        == "CREATE DATABASE test_database\\nENGINE = MaterializedPostgreSQL("
    )
    assert (
        result[-222:]
        == ")\\nSETTINGS materialized_postgresql_tables_list = \\'postgresql_replica_0,postgresql_replica_1,postgresql_replica_2,postgresql_replica_3,postgresql_replica_4,postgresql_replica_5,postgresql_replica_6,postgresql_replica_7\\'\n"
    )

    instance.query(
        f"INSERT INTO postgres_database.{table_name} SELECT number, number from numbers(10000, 10000)"
    )

    result = instance.query("SHOW TABLES FROM test_database")
    assert (
        result
        == "postgresql_replica_0\npostgresql_replica_1\npostgresql_replica_2\npostgresql_replica_3\npostgresql_replica_4\npostgresql_replica_5\npostgresql_replica_6\npostgresql_replica_7\n"
    )
    check_several_tables_are_synchronized(instance, NUM_TABLES + 3)


@pytest.mark.parametrize(
    "query,error",
    [
        (
            "DROP DATABASE test_database SETTINGS max_table_size_to_drop = 1",
            "TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT",
        ),
    ],
)
def test_refused_database_drop_keeps_replication(started_cluster, query, error):
    table_name = "postgresql_replica_0"
    pg_manager.create_and_fill_postgres_tables(1, 1000)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    check_tables_are_synchronized(instance, table_name)

    assert error in instance.query_and_get_error(query)

    instance.query(
        f"INSERT INTO postgres_database.{table_name} SELECT number, number FROM numbers(1000, 1000)"
    )
    check_tables_are_synchronized(instance, table_name)


def test_remove_table_from_replication(started_cluster):
    NUM_TABLES = 5
    pg_manager.create_and_fill_postgres_tables(NUM_TABLES, 10000)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    check_several_tables_are_synchronized(instance, NUM_TABLES)

    result = instance.query("SHOW TABLES FROM test_database")
    assert (
        result
        == "postgresql_replica_0\npostgresql_replica_1\npostgresql_replica_2\npostgresql_replica_3\npostgresql_replica_4\n"
    )

    result = instance.query("SHOW CREATE DATABASE test_database")
    assert (
        result[:63]
        == "CREATE DATABASE test_database\\nENGINE = MaterializedPostgreSQL("
    )
    assert result[-51:] == "\\'postgres_database\\', \\'postgres\\', \\'[HIDDEN]\\')\n"

    table_name = "postgresql_replica_4"
    instance.query(f"DETACH TABLE test_database.{table_name} PERMANENTLY")
    result = instance.query_and_get_error(f"SELECT * FROM test_database.{table_name}")
    assert "UNKNOWN_TABLE" in result

    result = instance.query("SHOW TABLES FROM test_database")
    assert (
        result
        == "postgresql_replica_0\npostgresql_replica_1\npostgresql_replica_2\npostgresql_replica_3\n"
    )

    result = instance.query("SHOW CREATE DATABASE test_database")
    assert (
        result[:63]
        == "CREATE DATABASE test_database\\nENGINE = MaterializedPostgreSQL("
    )
    assert (
        result[-138:]
        == ")\\nSETTINGS materialized_postgresql_tables_list = \\'postgresql_replica_0,postgresql_replica_1,postgresql_replica_2,postgresql_replica_3\\'\n"
    )

    instance.query(f"ATTACH TABLE test_database.{table_name}")
    check_tables_are_synchronized(instance, table_name)
    check_several_tables_are_synchronized(instance, NUM_TABLES)
    instance.query(
        f"INSERT INTO postgres_database.{table_name} SELECT number, number from numbers(10000, 10000)"
    )
    check_tables_are_synchronized(instance, table_name)

    result = instance.query("SHOW CREATE DATABASE test_database")
    assert (
        result[:63]
        == "CREATE DATABASE test_database\\nENGINE = MaterializedPostgreSQL("
    )
    assert (
        result[-159:]
        == ")\\nSETTINGS materialized_postgresql_tables_list = \\'postgresql_replica_0,postgresql_replica_1,postgresql_replica_2,postgresql_replica_3,postgresql_replica_4\\'\n"
    )

    table_name = "postgresql_replica_1"
    instance.query(f"DETACH TABLE test_database.{table_name} PERMANENTLY")
    result = instance.query("SHOW CREATE DATABASE test_database")
    assert (
        result[:63]
        == "CREATE DATABASE test_database\\nENGINE = MaterializedPostgreSQL("
    )
    assert (
        result[-138:]
        == ")\\nSETTINGS materialized_postgresql_tables_list = \\'postgresql_replica_0,postgresql_replica_2,postgresql_replica_3,postgresql_replica_4\\'\n"
    )

    pg_manager.execute("drop table if exists postgresql_replica_0;")

    # Removing from replication table which does not exist in PostgreSQL must be ok.
    instance.query("DETACH TABLE test_database.postgresql_replica_0 PERMANENTLY")
    assert instance.contains_in_log(
        "from publication, because table does not exist in PostgreSQL"
    )


def test_predefined_connection_configuration(started_cluster):
    pg_manager.execute("DROP TABLE IF EXISTS test_table")
    pg_manager.execute(
        "CREATE TABLE test_table (key integer PRIMARY KEY, value integer)"
    )
    pg_manager.execute("INSERT INTO test_table SELECT 1, 2")
    instance.query(
        "CREATE DATABASE test_database ENGINE = MaterializedPostgreSQL(postgres1) SETTINGS materialized_postgresql_tables_list='test_table'"
    )
    check_tables_are_synchronized(instance, "test_table")
    pg_manager.drop_materialized_db()


insert_counter = 0


def test_database_with_single_non_default_schema(started_cluster):
    cursor = pg_manager.get_db_cursor()
    NUM_TABLES = 5
    schema_name = "test_schema"
    clickhouse_postgres_db = "postgres_database_with_schema"
    global insert_counter
    insert_counter = 0

    def insert_into_tables():
        global insert_counter
        clickhouse_postgres_db = "postgres_database_with_schema"
        for i in range(NUM_TABLES):
            table_name = f"postgresql_replica_{i}"
            instance.query(
                f"INSERT INTO {clickhouse_postgres_db}.{table_name} SELECT number, number from numbers(1000 * {insert_counter}, 1000)"
            )
        insert_counter += 1

    def assert_show_tables(expected):
        result = instance.query("SHOW TABLES FROM test_database")
        assert result == expected
        print("assert show tables Ok")

    def check_all_tables_are_synchronized():
        for i in range(NUM_TABLES):
            print("checking table", i)
            check_tables_are_synchronized(
                instance,
                f"postgresql_replica_{i}",
                postgres_database=clickhouse_postgres_db,
            )
        print("synchronization Ok")

    create_postgres_schema(cursor, schema_name)
    pg_manager.create_clickhouse_postgres_db(
        database_name=clickhouse_postgres_db,
        schema_name=schema_name,
        postgres_database="postgres_database",
    )

    for i in range(NUM_TABLES):
        create_postgres_table_with_schema(
            cursor, schema_name, f"postgresql_replica_{i}"
        )

    insert_into_tables()
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        settings=[
            f"materialized_postgresql_schema = '{schema_name}'",
        ],
    )

    insert_into_tables()
    check_all_tables_are_synchronized()
    assert_show_tables(
        "postgresql_replica_0\npostgresql_replica_1\npostgresql_replica_2\npostgresql_replica_3\npostgresql_replica_4\n"
    )

    instance.restart_clickhouse()
    check_all_tables_are_synchronized()
    assert_show_tables(
        "postgresql_replica_0\npostgresql_replica_1\npostgresql_replica_2\npostgresql_replica_3\npostgresql_replica_4\n"
    )
    insert_into_tables()
    check_all_tables_are_synchronized()

    altered_table = random.randint(0, NUM_TABLES - 1)
    pg_manager.execute(
        "ALTER TABLE test_schema.postgresql_replica_{} ADD COLUMN value2 integer".format(
            altered_table
        )
    )

    instance.query(
        f"INSERT INTO {clickhouse_postgres_db}.postgresql_replica_{altered_table} SELECT number, number, number from numbers(5000, 1000)"
    )

    assert instance.wait_for_log_line(
        f"Table postgresql_replica_{altered_table} is skipped from replication stream"
    )
    instance.query(
        f"DETACH TABLE test_database.postgresql_replica_{altered_table} PERMANENTLY"
    )
    assert not instance.contains_in_log(
        "from publication, because table does not exist in PostgreSQL"
    )
    instance.query(f"ATTACH TABLE test_database.postgresql_replica_{altered_table}")

    check_tables_are_synchronized(
        instance,
        f"postgresql_replica_{altered_table}",
        postgres_database=clickhouse_postgres_db,
    )


def test_database_with_multiple_non_default_schemas_1(started_cluster):
    cursor = pg_manager.get_db_cursor()

    NUM_TABLES = 5
    schema_name = "test_schema"
    clickhouse_postgres_db = "postgres_database_with_schema"
    materialized_db = "test_database"
    publication_tables = ""
    global insert_counter
    insert_counter = 0

    def insert_into_tables():
        global insert_counter
        clickhouse_postgres_db = "postgres_database_with_schema"
        for i in range(NUM_TABLES):
            table_name = f"postgresql_replica_{i}"
            instance.query(
                f"INSERT INTO {clickhouse_postgres_db}.{table_name} SELECT number, number from numbers(1000 * {insert_counter}, 1000)"
            )
        insert_counter += 1

    def assert_show_tables(expected):
        result = instance.query("SHOW TABLES FROM test_database")
        assert result == expected
        print("assert show tables Ok")

    def check_all_tables_are_synchronized():
        for i in range(NUM_TABLES):
            print("checking table", i)
            check_tables_are_synchronized(
                instance,
                "postgresql_replica_{}".format(i),
                schema_name=schema_name,
                postgres_database=clickhouse_postgres_db,
            )
        print("synchronization Ok")

    create_postgres_schema(cursor, schema_name)
    pg_manager.create_clickhouse_postgres_db(
        database_name=clickhouse_postgres_db,
        schema_name=schema_name,
        postgres_database="postgres_database",
    )

    for i in range(NUM_TABLES):
        table_name = "postgresql_replica_{}".format(i)
        create_postgres_table_with_schema(cursor, schema_name, table_name)
        if publication_tables != "":
            publication_tables += ", "
        publication_tables += schema_name + "." + table_name

    insert_into_tables()
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        settings=[
            f"materialized_postgresql_tables_list = '{publication_tables}'",
            "materialized_postgresql_tables_list_with_schema=1",
        ],
    )

    check_all_tables_are_synchronized()
    assert_show_tables(
        "test_schema.postgresql_replica_0\ntest_schema.postgresql_replica_1\ntest_schema.postgresql_replica_2\ntest_schema.postgresql_replica_3\ntest_schema.postgresql_replica_4\n"
    )

    instance.restart_clickhouse()
    check_all_tables_are_synchronized()
    assert_show_tables(
        "test_schema.postgresql_replica_0\ntest_schema.postgresql_replica_1\ntest_schema.postgresql_replica_2\ntest_schema.postgresql_replica_3\ntest_schema.postgresql_replica_4\n"
    )

    insert_into_tables()
    check_all_tables_are_synchronized()

    altered_table = random.randint(0, NUM_TABLES - 1)
    pg_manager.execute(
        "ALTER TABLE test_schema.postgresql_replica_{} ADD COLUMN value2 integer".format(
            altered_table
        )
    )

    instance.query(
        f"INSERT INTO {clickhouse_postgres_db}.postgresql_replica_{altered_table} SELECT number, number, number from numbers(5000, 1000)"
    )

    assert instance.wait_for_log_line(
        f"Table test_schema.postgresql_replica_{altered_table} is skipped from replication stream"
    )
    altered_materialized_table = (
        f"{materialized_db}.`test_schema.postgresql_replica_{altered_table}`"
    )
    instance.query(f"DETACH TABLE {altered_materialized_table} PERMANENTLY")
    assert not instance.contains_in_log(
        "from publication, because table does not exist in PostgreSQL"
    )
    instance.query(f"ATTACH TABLE {altered_materialized_table}")

    assert_show_tables(
        "test_schema.postgresql_replica_0\ntest_schema.postgresql_replica_1\ntest_schema.postgresql_replica_2\ntest_schema.postgresql_replica_3\ntest_schema.postgresql_replica_4\n"
    )
    check_tables_are_synchronized(
        instance,
        f"postgresql_replica_{altered_table}",
        schema_name=schema_name,
        postgres_database=clickhouse_postgres_db,
    )


def test_database_with_multiple_non_default_schemas_2(started_cluster):
    cursor = pg_manager.get_db_cursor()
    NUM_TABLES = 2
    schemas_num = 2
    schema_list = "schema0, schema1"
    materialized_db = "test_database"
    global insert_counter
    insert_counter = 0

    def check_all_tables_are_synchronized():
        for i in range(schemas_num):
            schema_name = f"schema{i}"
            clickhouse_postgres_db = f"clickhouse_postgres_db{i}"
            for ti in range(NUM_TABLES):
                table_name = f"postgresql_replica_{ti}"
                print(f"checking table {schema_name}.{table_name}")
                check_tables_are_synchronized(
                    instance,
                    f"{table_name}",
                    schema_name=schema_name,
                    postgres_database=clickhouse_postgres_db,
                )
        print("synchronized Ok")

    def insert_into_tables():
        global insert_counter
        for i in range(schemas_num):
            clickhouse_postgres_db = f"clickhouse_postgres_db{i}"
            for ti in range(NUM_TABLES):
                table_name = f"postgresql_replica_{ti}"
                instance.query(
                    f"INSERT INTO {clickhouse_postgres_db}.{table_name} SELECT number, number from numbers(1000 * {insert_counter}, 1000)"
                )
        insert_counter += 1

    def assert_show_tables(expected):
        result = instance.query("SHOW TABLES FROM test_database")
        assert result == expected
        print("assert show tables Ok")

    for i in range(schemas_num):
        schema_name = f"schema{i}"
        clickhouse_postgres_db = f"clickhouse_postgres_db{i}"
        create_postgres_schema(cursor, schema_name)
        pg_manager.create_clickhouse_postgres_db(
            database_name=clickhouse_postgres_db,
            schema_name=schema_name,
            postgres_database="postgres_database",
        )
        for ti in range(NUM_TABLES):
            table_name = f"postgresql_replica_{ti}"
            create_postgres_table_with_schema(cursor, schema_name, table_name)

    insert_into_tables()
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        settings=[
            f"materialized_postgresql_schema_list = '{schema_list}'",
        ],
    )

    check_all_tables_are_synchronized()
    insert_into_tables()
    assert_show_tables(
        "schema0.postgresql_replica_0\nschema0.postgresql_replica_1\nschema1.postgresql_replica_0\nschema1.postgresql_replica_1\n"
    )

    instance.restart_clickhouse()
    assert_show_tables(
        "schema0.postgresql_replica_0\nschema0.postgresql_replica_1\nschema1.postgresql_replica_0\nschema1.postgresql_replica_1\n"
    )
    check_all_tables_are_synchronized()
    insert_into_tables()
    check_all_tables_are_synchronized()

    print("ALTER")
    altered_schema = random.randint(0, schemas_num - 1)
    altered_table = random.randint(0, NUM_TABLES - 1)
    clickhouse_postgres_db = f"clickhouse_postgres_db{altered_schema}"
    pg_manager.execute(
        f"ALTER TABLE schema{altered_schema}.postgresql_replica_{altered_table} ADD COLUMN value2 integer"
    )

    instance.query(
        f"INSERT INTO clickhouse_postgres_db{altered_schema}.postgresql_replica_{altered_table} SELECT number, number, number from numbers(1000 * {insert_counter}, 1000)"
    )

    assert instance.wait_for_log_line(
        f"Table schema{altered_schema}.postgresql_replica_{altered_table} is skipped from replication stream"
    )

    altered_materialized_table = (
        f"{materialized_db}.`schema{altered_schema}.postgresql_replica_{altered_table}`"
    )
    instance.query(f"DETACH TABLE {altered_materialized_table} PERMANENTLY")
    assert not instance.contains_in_log(
        "from publication, because table does not exist in PostgreSQL"
    )
    instance.query(f"ATTACH TABLE {altered_materialized_table}")

    assert_show_tables(
        "schema0.postgresql_replica_0\nschema0.postgresql_replica_1\nschema1.postgresql_replica_0\nschema1.postgresql_replica_1\n"
    )
    check_tables_are_synchronized(
        instance,
        f"postgresql_replica_{altered_table}",
        schema_name=f"schema{altered_schema}",
        postgres_database=clickhouse_postgres_db,
    )


def test_failed_attach_rolls_back_setting_and_table(started_cluster):
    # A failed ATTACH TABLE must not leave the database claiming the table is attached. The persisted
    # `materialized_postgresql_tables_list` is altered and the wrapper is published before
    # `addTableToReplication` makes the attach durable, so on failure both are rolled back together
    # with the already created nested table - otherwise SHOW TABLES and the persisted tables list
    # would keep the table although it never joined the publication and nothing would replicate
    # into it.
    table_name = "postgresql_replica_0"
    pg_manager.create_and_fill_postgres_tables(1, 100)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        settings=[f"materialized_postgresql_tables_list = '{table_name}'"],
    )
    check_tables_are_synchronized(instance, table_name)

    attached_table_name = "postgresql_replica_attach"
    pg_manager.create_and_fill_postgres_table(attached_table_name)

    try:
        instance.query(
            "SYSTEM ENABLE FAILPOINT materialized_postgresql_fail_add_table_to_replication"
        )
        error = instance.query_and_get_error(
            f"ATTACH TABLE test_database.{attached_table_name}"
        )
        assert "Injected failure while adding table" in error, error

        # Nothing of the failed attach is left behind: neither the table itself...
        assert (
            attached_table_name
            not in instance.query("SHOW TABLES FROM test_database").split()
        )
        # ...nor a mention in the persisted tables list.
        assert attached_table_name not in instance.query(
            "SHOW CREATE DATABASE test_database"
        )
    finally:
        instance.query(
            "SYSTEM DISABLE FAILPOINT materialized_postgresql_fail_add_table_to_replication"
        )

    # A retry after the failure starts from a clean state and succeeds.
    instance.query(f"ATTACH TABLE test_database.{attached_table_name}")
    check_tables_are_synchronized(instance, attached_table_name)
    instance.query(
        f"INSERT INTO postgres_database.{attached_table_name} SELECT number, number FROM numbers(50, 50)"
    )
    check_tables_are_synchronized(instance, attached_table_name)
    assert attached_table_name in instance.query(
        "SHOW CREATE DATABASE test_database"
    )

    pg_manager.drop_materialized_db()


def test_failed_attach_with_failed_cleanup_keeps_table_attached(started_cluster):
    # When the cleanup of a failed ATTACH TABLE cannot drop the nested table it created (a disk error, or
    # Keeper disappearing while a replicated nested table removes its metadata), the visible state must NOT
    # be rolled back: a rolled-back attach plus a surviving nested table is unrecoverable, because the table
    # is invisible while every retry of the ATTACH collides with it. Instead the attach stays visible, so the
    # wrapper, the persisted tables list and the nested table keep describing the same table, and
    # DETACH TABLE ... PERMANENTLY can remove it (it tolerates a table that never reached the publication),
    # after which the ATTACH can be retried.
    table_name = "postgresql_replica_0"
    pg_manager.create_and_fill_postgres_tables(1, 100)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        settings=[f"materialized_postgresql_tables_list = '{table_name}'"],
    )
    check_tables_are_synchronized(instance, table_name)

    attached_table_name = "postgresql_replica_attach"
    pg_manager.create_and_fill_postgres_table(attached_table_name)

    try:
        instance.query(
            "SYSTEM ENABLE FAILPOINT materialized_postgresql_fail_add_table_to_replication"
        )
        instance.query(
            "SYSTEM ENABLE FAILPOINT materialized_postgresql_fail_nested_drop_on_attach"
        )
        error = instance.query_and_get_error(
            f"ATTACH TABLE test_database.{attached_table_name}"
        )
        assert "Injected failure while adding table" in error, error
    finally:
        instance.query(
            "SYSTEM DISABLE FAILPOINT materialized_postgresql_fail_add_table_to_replication"
        )
        instance.query(
            "SYSTEM DISABLE FAILPOINT materialized_postgresql_fail_nested_drop_on_attach"
        )

    # The attach stayed visible: both the table and its entry in the persisted tables list.
    assert (
        attached_table_name in instance.query("SHOW TABLES FROM test_database").split()
    )
    assert attached_table_name in instance.query("SHOW CREATE DATABASE test_database")

    # The already replicating table is unaffected.
    instance.query(
        f"INSERT INTO postgres_database.{table_name} SELECT number, number FROM numbers(100, 50)"
    )
    check_tables_are_synchronized(instance, table_name)

    # And the state is recoverable: the table can be detached from replication and attached again.
    instance.query(f"DETACH TABLE test_database.{attached_table_name} PERMANENTLY")
    assert (
        attached_table_name
        not in instance.query("SHOW TABLES FROM test_database").split()
    )
    assert attached_table_name not in instance.query(
        "SHOW CREATE DATABASE test_database"
    )

    instance.query(f"ATTACH TABLE test_database.{attached_table_name}")
    check_tables_are_synchronized(instance, attached_table_name)
    instance.query(
        f"INSERT INTO postgres_database.{attached_table_name} SELECT number, number FROM numbers(50, 50)"
    )
    check_tables_are_synchronized(instance, attached_table_name)

    pg_manager.drop_materialized_db()


def test_attach_table_keeps_changes_made_while_loading_snapshot(started_cluster):
    # ATTACH TABLE reloads the table from a snapshot and replicates its changes after that snapshot. PostgreSQL
    # decides whether a change is published by the publication membership at the moment of that change, so the
    # table must be published before the snapshot is exported: a row deleted while the snapshot is being
    # loaded would otherwise never reach the consumer and would stay in ClickHouse for good.
    table_name = "postgresql_replica_0"
    pg_manager.create_and_fill_postgres_tables(1, 100)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        settings=[f"materialized_postgresql_tables_list = '{table_name}'"],
    )
    check_tables_are_synchronized(instance, table_name)

    attached_table_name = "postgresql_replica_attach"
    pg_manager.create_and_fill_postgres_table(attached_table_name)

    failpoint = "materialized_postgresql_pause_in_load_from_snapshot"
    errors = []

    def attach():
        try:
            instance.query(f"ATTACH TABLE test_database.{attached_table_name}")
        except Exception as e:
            errors.append(e)

    instance.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
    attach_thread = threading.Thread(target=attach)
    try:
        attach_thread.start()
        assert instance.wait_for_log_line(
            f"Pausing while loading table `{attached_table_name}` from a snapshot"
        )
        # The snapshot has been exported already, so it still contains these rows.
        pg_manager.execute(f'DELETE FROM "{attached_table_name}" WHERE key < 10')
        pg_manager.execute(
            f'UPDATE "{attached_table_name}" SET value = value + 1000 WHERE key >= 40'
        )
    finally:
        instance.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        attach_thread.join()
    assert not errors, errors

    check_tables_are_synchronized(instance, attached_table_name)
    assert (
        int(
            instance.query(
                f"SELECT count() FROM test_database.{attached_table_name} WHERE key < 10"
            )
        )
        == 0
    )

    pg_manager.drop_materialized_db()


def test_attach_table_skips_changes_made_before_snapshot_export(started_cluster):
    # ATTACH TABLE publishes the table before it exports the snapshot, so the changes committed in between
    # are both in the snapshot and in the replication stream. The consumer must skip them until the
    # snapshot LSN. Otherwise an update with an unchanged TOAST value of a row deleted before the export
    # cannot find the previous row (it is not in the snapshot), and the table would stop replicating.
    table_name = "postgresql_replica_0"
    pg_manager.create_and_fill_postgres_tables(1, 100)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        settings=[f"materialized_postgresql_tables_list = '{table_name}'"],
    )
    check_tables_are_synchronized(instance, table_name)

    attached_table_name = "postgresql_replica_attach_toast"
    pg_manager.create_postgres_table(
        attached_table_name,
        "",
        """CREATE TABLE "{}" (key integer PRIMARY KEY, toast_value text, other text)""",
    )
    pg_manager.execute(
        f'ALTER TABLE "{attached_table_name}" ALTER COLUMN toast_value SET STORAGE EXTERNAL'
    )
    pg_manager.execute(
        f"INSERT INTO \"{attached_table_name}\" SELECT number, repeat('a', 30000), 'initial' "
        "FROM generate_series(1, 3) AS number"
    )

    failpoint = "materialized_postgresql_pause_before_snapshot_export"
    errors = []

    def attach():
        try:
            instance.query(f"ATTACH TABLE test_database.{attached_table_name}")
        except Exception as e:
            errors.append(e)

    instance.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
    attach_thread = threading.Thread(target=attach)
    try:
        attach_thread.start()
        assert instance.wait_for_log_line(
            f"Pausing before exporting the snapshot of table `{attached_table_name}`"
        )
        # The table is already published, but the snapshot is not exported yet.
        pg_manager.execute(
            f"UPDATE \"{attached_table_name}\" SET other = 'updated' WHERE key = 1"
        )
        pg_manager.execute(f'DELETE FROM "{attached_table_name}" WHERE key = 1')
    finally:
        instance.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        attach_thread.join()
    assert not errors, errors

    # Changes after the snapshot must still be applied, including ones that keep the TOAST value unchanged.
    pg_manager.execute(
        f"UPDATE \"{attached_table_name}\" SET other = 'later' WHERE key = 2"
    )
    pg_manager.execute(
        f"INSERT INTO \"{attached_table_name}\" VALUES (4, repeat('b', 30000), 'inserted')"
    )
    check_tables_are_synchronized(instance, attached_table_name)
    assert (
        instance.query(
            f"SELECT key, other, length(toast_value) FROM test_database.{attached_table_name} ORDER BY key"
        )
        == "2\tlater\t30000\n3\tinitial\t30000\n4\tinserted\t30000\n"
    )

    pg_manager.drop_materialized_db()


def test_attach_table_changes_before_and_after_snapshot_export_in_one_batch(
    started_cluster,
):
    # The consumer does not read the slot while ATTACH TABLE runs, so the changes made before the snapshot
    # export and the ones made after it (while the snapshot is loading) arrive in one batch. PostgreSQL
    # sends the definition of the table only once per batch, together with the first change, which is
    # skipped here. The definition must be kept for the changes after the snapshot LSN, and the changes
    # before it must stay skipped.
    table_name = "postgresql_replica_0"
    pg_manager.create_and_fill_postgres_tables(1, 100)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        settings=[f"materialized_postgresql_tables_list = '{table_name}'"],
    )
    check_tables_are_synchronized(instance, table_name)

    attached_table_name = "postgresql_replica_attach_toast_one_batch"
    pg_manager.create_postgres_table(
        attached_table_name,
        "",
        """CREATE TABLE "{}" (key integer PRIMARY KEY, toast_value text, other text)""",
    )
    pg_manager.execute(
        f'ALTER TABLE "{attached_table_name}" ALTER COLUMN toast_value SET STORAGE EXTERNAL'
    )
    pg_manager.execute(
        f"INSERT INTO \"{attached_table_name}\" SELECT number, repeat('a', 30000), 'initial' "
        "FROM generate_series(1, 3) AS number"
    )

    export_failpoint = "materialized_postgresql_pause_before_snapshot_export"
    load_failpoint = "materialized_postgresql_pause_in_load_from_snapshot"
    errors = []

    def attach():
        try:
            instance.query(f"ATTACH TABLE test_database.{attached_table_name}")
        except Exception as e:
            errors.append(e)

    instance.query(f"SYSTEM ENABLE FAILPOINT {export_failpoint}")
    instance.query(f"SYSTEM ENABLE FAILPOINT {load_failpoint}")
    attach_thread = threading.Thread(target=attach)
    try:
        attach_thread.start()
        assert instance.wait_for_log_line(
            f"Pausing before exporting the snapshot of table `{attached_table_name}`"
        )
        # The table is already published, but the snapshot is not exported yet.
        pg_manager.execute(
            f"UPDATE \"{attached_table_name}\" SET other = 'updated' WHERE key = 1"
        )
        pg_manager.execute(f'DELETE FROM "{attached_table_name}" WHERE key = 1')

        instance.query(f"SYSTEM DISABLE FAILPOINT {export_failpoint}")
        assert instance.wait_for_log_line(
            f"Pausing while loading table `{attached_table_name}` from a snapshot"
        )
        # The snapshot is exported, but ATTACH TABLE has not finished, so the consumer is still stopped.
        pg_manager.execute(
            f"UPDATE \"{attached_table_name}\" SET other = 'later' WHERE key = 2"
        )
        pg_manager.execute(
            f"INSERT INTO \"{attached_table_name}\" VALUES (4, repeat('b', 30000), 'inserted')"
        )
    finally:
        instance.query(f"SYSTEM DISABLE FAILPOINT {export_failpoint}")
        instance.query(f"SYSTEM DISABLE FAILPOINT {load_failpoint}")
        attach_thread.join()
    assert not errors, errors

    check_tables_are_synchronized(instance, attached_table_name)
    assert (
        instance.query(
            f"SELECT key, other, length(toast_value) FROM test_database.{attached_table_name} ORDER BY key"
        )
        == "2\tlater\t30000\n3\tinitial\t30000\n4\tinserted\t30000\n"
    )

    pg_manager.drop_materialized_db()


def test_attached_table_can_be_detached_permanently(started_cluster):
    # A table added by ATTACH TABLE gets a freshly built wrapper, which never went through
    # `startSynchronization`. It must still be marked as belonging to a database whose replication has
    # started, or the startup-window guard of `checkTableCanBeDetachedPermanently` refuses every later
    # DETACH TABLE ... PERMANENTLY of it, and the supported attach/detach round trip is broken.
    table_name = "postgresql_replica_0"
    pg_manager.create_and_fill_postgres_tables(1, 100)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        settings=[f"materialized_postgresql_tables_list = '{table_name}'"],
    )
    check_tables_are_synchronized(instance, table_name)

    attached_table_name = "postgresql_replica_attach"
    pg_manager.create_and_fill_postgres_table(attached_table_name)
    instance.query(f"ATTACH TABLE test_database.{attached_table_name}")
    check_tables_are_synchronized(instance, attached_table_name)

    # Without a server restart in between: the wrapper published by the attach is the one being checked.
    instance.query(f"DETACH TABLE test_database.{attached_table_name} PERMANENTLY")
    assert (
        attached_table_name
        not in instance.query("SHOW TABLES FROM test_database").split()
    )
    assert attached_table_name not in instance.query(
        "SHOW CREATE DATABASE test_database"
    )

    # The rest of the database keeps replicating.
    instance.query(
        f"INSERT INTO postgres_database.{table_name} SELECT number, number FROM numbers(100, 50)"
    )
    check_tables_are_synchronized(instance, table_name)

    pg_manager.drop_materialized_db()


def test_idle_in_transaction_session_timeout(started_cluster):
    """
    The session that exported the snapshot stays idle in transaction while the tables are copied,
    so it must not be terminated by `idle_in_transaction_session_timeout`, otherwise the tables
    loaded after the timeout fail with "invalid snapshot identifier".
    https://github.com/ClickHouse/ClickHouse/issues/80724
    """
    tables = ["idle_timeout_1", "idle_timeout_2"]

    # The tables are loaded in an unspecified order. Each one takes longer to copy than the timeout
    # below, so the table loaded second imports the snapshot after the timeout has expired.
    for table in tables:
        pg_manager.create_postgres_table(table)
        pg_manager.execute(
            f'INSERT INTO "{table}" SELECT i, i FROM generate_series(0, 2999999) AS i'
        )

    pg_manager.execute("ALTER SYSTEM SET idle_in_transaction_session_timeout = '200ms'")
    pg_manager.execute("SELECT pg_reload_conf()")
    try:
        pg_manager.create_materialized_db(
            ip=started_cluster.postgres_ip,
            port=started_cluster.postgres_port,
            settings=[
                f"materialized_postgresql_tables_list = '{','.join(tables)}'"
            ],
        )
        # Wait for the initial load while the timeout is still in effect.
        for table in tables:
            assert_eq_with_retry(
                instance,
                f"SELECT count() FROM test_database.`{table}`",
                "3000000",
                retry_count=120,
                sleep_time=1,
                ignore_error=True,
            )
    finally:
        pg_manager.execute("ALTER SYSTEM RESET idle_in_transaction_session_timeout")
        pg_manager.execute("SELECT pg_reload_conf()")

    # Compare the data only after the timeout is reset: reading the expected result from PostgreSQL
    # opens a transaction that may stay idle longer than the timeout in slow (sanitizer) builds.
    for table in tables:
        check_tables_are_synchronized(instance, table)


if __name__ == "__main__":
    cluster.start()
    input("Cluster created, press any key to destroy...")
    cluster.shutdown()
