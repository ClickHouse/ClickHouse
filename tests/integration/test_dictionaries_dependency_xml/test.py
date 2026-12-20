import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

DICTIONARY_FILES = [
    "configs/dictionaries/dep_x.xml",
    "configs/dictionaries/dep_y.xml",
    "configs/dictionaries/dep_z.xml",
    "configs/dictionaries/node.xml",
]

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=["configs/no_async_load_databases.xml"],
    dictionaries=DICTIONARY_FILES,
    stay_alive=True,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def get_status(dictionary_name):
    return instance.query(
        "SELECT status FROM system.dictionaries WHERE name='" + dictionary_name + "'"
    ).rstrip("\n")


def cleanup_dependent_tables():
    """Clean up tables in correct dependency order to allow repeatable test runs."""
    # Tables/objects must be dropped in reverse dependency order:
    # a.t depends on: system.join, test.d, default.join
    # default.join depends on: test.d
    # src depends on: system.join
    # test.d depends on: src
    instance.query("DROP TABLE IF EXISTS a.t")
    instance.query("DROP TABLE IF EXISTS default.join")
    instance.query("DROP DICTIONARY IF EXISTS test.d")
    instance.query("DROP TABLE IF EXISTS default.src")
    instance.query("DROP TABLE IF EXISTS system.join")
    instance.query("DROP DATABASE IF EXISTS a")
    instance.query("DROP DATABASE IF EXISTS test")
    instance.query("DROP DATABASE IF EXISTS dict")


def test_get_data(started_cluster):
    query = instance.query
    instance.restart_clickhouse()
    cleanup_dependent_tables()
    instance.query(
        """
        CREATE DATABASE dict ENGINE=Dictionary;
        CREATE DATABASE test;
        DROP TABLE IF EXISTS test.elements;
        CREATE TABLE test.elements (id UInt64, a String, b Int32, c Float64) ENGINE=Log;
        INSERT INTO test.elements VALUES (0, 'water', 10, 1), (1, 'air', 40, 0.01), (2, 'earth', 100, 1.7);
        """
    )

    # dictionaries_lazy_load == false, so these dictionary are not loaded.
    assert get_status("dep_x") == "NOT_LOADED"
    assert get_status("dep_y") == "NOT_LOADED"
    assert get_status("dep_z") == "NOT_LOADED"

    # Dictionary 'dep_x' depends on 'dep_z', which depends on 'dep_y'.
    # So they all should be loaded at once.
    assert query("SELECT dictGetString('dep_x', 'a', toUInt64(1))") == "air\n"
    assert get_status("dep_x") == "LOADED"
    assert get_status("dep_y") == "LOADED"
    assert get_status("dep_z") == "LOADED"

    # Other dictionaries should work too.
    assert query("SELECT dictGetString('dep_y', 'a', toUInt64(1))") == "air\n"
    assert query("SELECT dictGetString('dep_z', 'a', toUInt64(1))") == "air\n"

    assert query("SELECT dictGetString('dep_x', 'a', toUInt64(3))") == "XX\n"
    assert query("SELECT dictGetString('dep_y', 'a', toUInt64(3))") == "YY\n"
    assert query("SELECT dictGetString('dep_z', 'a', toUInt64(3))") == "ZZ\n"

    # Update the source table.
    query("INSERT INTO test.elements VALUES (3, 'fire', 30, 8)")

    # Wait for dictionaries to be reloaded.
    assert_eq_with_retry(
        instance,
        "SELECT dictHas('dep_x', toUInt64(3))",
        "1",
        sleep_time=2,
        retry_count=10,
    )
    assert query("SELECT dictGetString('dep_x', 'a', toUInt64(3))") == "fire\n"
    assert query("SELECT dictGetString('dep_y', 'a', toUInt64(3))") == "fire\n"
    # dep_z has invalidate_query = `intDiv(count(), 4) from dict.dep_y`. With 4 rows, intDiv(4,4)=1 ≠ 0,
    # so dep_z must reload. Wait for it to pick up key 3 before proceeding, so its cached invalidation
    # result is 1. Without this wait, dep_z might not have fired its lifetime check yet (still cached 0
    # from when dep_y had 3 rows), causing the second INSERT to trigger an unexpected reload.
    assert_eq_with_retry(
        instance,
        "SELECT dictGetString('dep_z', 'a', toUInt64(3))",
        "fire",
        sleep_time=2,
        retry_count=10,
    )

    # dep_z (and hence dep_x) are updated only when there `intDiv(count(), 4)` is changed, now `count()==4`,
    # so dep_x and dep_z are not going to be updated after the following INSERT.
    query("INSERT INTO test.elements VALUES (4, 'ether', 404, 0.001)")
    assert_eq_with_retry(
        instance,
        "SELECT dictHas('dep_y', toUInt64(4))",
        "1",
        sleep_time=2,
        retry_count=10,
    )
    assert query("SELECT dictGetString('dep_x', 'a', toUInt64(4))") == "XX\n"
    assert query("SELECT dictGetString('dep_y', 'a', toUInt64(4))") == "ether\n"
    assert query("SELECT dictGetString('dep_z', 'a', toUInt64(4))") == "ZZ\n"


def dependent_tables_assert():
    res = instance.query("select database || '.' || name from system.tables")
    assert "system.join" in res
    assert "default.src" in res
    assert "dict.dep_y" in res
    assert "test.d" in res
    assert "default.join" in res
    assert "a.t" in res


def test_dependent_tables(started_cluster):
    query = instance.query
    cleanup_dependent_tables()
    query("create database a")
    query("create database test")
    query("create database dict engine=Dictionary")
    query("create table system.join (n int, m int) engine=Join(any, left, n)")
    query("insert into system.join values (1, 1)")
    query(
        "create table src (n int, m default joinGet('system.join', 'm', 1::int))"
        "engine=MergeTree order by n"
    )
    query(
        "create dictionary test.d (n int default 0, m int default 42) primary key n "
        "source(clickhouse(host 'localhost' port tcpPort() user 'default' table 'src' password '' db 'default'))"
        "lifetime(min 1 max 10) layout(flat())"
    )
    query(
        "create table join (n int,"
        "k default dictGet('test.d', 'm', toUInt64(0))) engine=Join(any, left, n)"
    )
    query(
        "create table a.t (n default joinGet('system.join', 'm', 1::int),"
        "m default dictGet('test.d', 'm', toUInt64(3)),"
        "k default joinGet(join, 'k', 1::int)) engine=MergeTree order by n"
    )

    dependent_tables_assert()
    instance.restart_clickhouse()
    dependent_tables_assert()
    query("drop table a.t")
    query("drop table join")
    query("drop dictionary test.d")
    query("drop table src")
    query("drop table system.join")
    query("drop database test")
    query("drop database a")


def test_xml_dict_same_name(started_cluster):
    instance.query("DROP TABLE IF EXISTS default.node")
    instance.query(
        "create table default.node ( key UInt64, name String ) Engine=Dictionary(node);"
    )
    instance.restart_clickhouse()
    assert "node" in instance.query("show tables from default")
    instance.query("drop table default.node")


@pytest.mark.parametrize("database", ["default", "system"])
def test_projection_with_xml_dict(started_cluster, database):
    # The dictionaries from the configuration files have to be known when the tables are attached at startup,
    # otherwise the projection cannot be analyzed and is skipped. The `system` database is loaded before the others.
    table = f"{database}.prj"
    instance.query(f"DROP TABLE IF EXISTS {table}")
    instance.query(
        f"CREATE TABLE {table} (x UInt64, "
        "PROJECTION p (SELECT x, dictGet('node', 'name', x % 2) AS v GROUP BY x, v)) "
        "ENGINE = MergeTree ORDER BY x"
    )
    instance.query(f"INSERT INTO {table} SELECT number FROM numbers(10)")
    instance.restart_clickhouse()
    assert (
        instance.query(
            f"SELECT name FROM system.projections WHERE database = '{database}' AND table = 'prj'"
        )
        == "p\n"
    )
    instance.query(f"ALTER TABLE {table} ADD COLUMN y UInt64")
    assert instance.query(f"SELECT count() FROM {table}") == "10\n"
    instance.query(f"DROP TABLE {table}")


def test_dependency_on_removed_dictionary(started_cluster):
    # `DROP` and `DETACH ... PERMANENTLY` finish when a dependent is registered concurrently, after the object
    # has been shut down (see `04648_detach_post_shutdown_dependency_recheck`), so the dependent is left with
    # a dependency on an object that is gone. The dependency is rebuilt from the metadata of the dependent on
    # every startup, so the state persists, and the server must start with it. The instance loads the tables
    # synchronously, where a table that fails to load stops the startup.
    #
    # The state is produced by disabling the dependency checks instead of winning the race: it is the same.
    query = instance.query
    database = "removed_dependency"
    query(f"DROP DATABASE IF EXISTS {database} SYNC")
    query(f"CREATE DATABASE {database}")
    query(
        f"CREATE TABLE {database}.src (id UInt64, val String) ENGINE = MergeTree ORDER BY id"
    )

    def create_dictionary():
        query(
            f"CREATE DICTIONARY {database}.dict (id UInt64, val String) PRIMARY KEY id "
            f"SOURCE(CLICKHOUSE(TABLE 'src' DB '{database}')) LAYOUT(FLAT()) LIFETIME(0)"
        )

    create_dictionary()
    query(
        f"CREATE TABLE {database}.dep (id UInt64, v String DEFAULT dictGetString('{database}.dict', 'val', id)) "
        "ENGINE = MergeTree ORDER BY id"
    )
    # A table without dependencies in the same database: its loading must not be affected.
    query(f"CREATE TABLE {database}.other (id UInt64) ENGINE = MergeTree ORDER BY id")
    query(f"INSERT INTO {database}.other VALUES (7)")

    query(
        f"DROP DICTIONARY {database}.dict",
        settings={
            "check_table_dependencies": 0,
            "check_referential_table_dependencies": 0,
        },
    )

    instance.restart_clickhouse()

    assert query(f"SELECT count() FROM {database}.other") == "1\n"

    # The dependent is attached and readable; only the default that cannot be resolved fails.
    assert query(f"SELECT count() FROM {database}.dep") == "0\n"
    assert "dict" in instance.query_and_get_error(
        f"INSERT INTO {database}.dep (id) VALUES (1)"
    )

    # The loader reported the dependency that cannot be resolved.
    assert instance.contains_in_log(
        f"depend on {database}.dict, but seems like that does not exist"
    )

    # The dependency was rebuilt from the metadata of `dep`: a dictionary created under the same name
    # is protected again, until the dependent is dropped.
    create_dictionary()
    assert "HAVE_DEPENDENT_OBJECTS" in instance.query_and_get_error(
        f"DROP DICTIONARY {database}.dict"
    )
    query(f"DROP TABLE {database}.dep")
    query(f"DROP DICTIONARY {database}.dict")

    query(f"DROP DATABASE {database} SYNC")
