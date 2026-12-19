import pytest

from helpers.cluster import ClickHouseCluster
from helpers.database_disk import get_database_disk_name, write_metadata
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)

replica1 = cluster.add_instance(
    "replica1", with_zookeeper=True, main_configs=["configs/remote_servers.xml"]
)
replica2 = cluster.add_instance(
    "replica2", with_zookeeper=True, main_configs=["configs/remote_servers.xml"]
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    except Exception as ex:
        print(ex)
    finally:
        cluster.shutdown()


# Retry parameters for queries that read from a `web` disk backed by
# `raw.githubusercontent.com`. The endpoint occasionally returns
# `Poco::TimeoutException: connect timed out` under CI network load,
# so all queries that touch the source table or its data are wrapped
# in `query_with_retry`.
WEB_RETRY_COUNT = 5
WEB_RETRY_SLEEP = 10


def cleanup(nodes):
    for node in nodes:
        node.query_with_retry(
            "DROP TABLE IF EXISTS source SYNC",
            retry_count=WEB_RETRY_COUNT,
            sleep_time=WEB_RETRY_SLEEP,
        )
        node.query_with_retry(
            "DROP TABLE IF EXISTS destination SYNC",
            retry_count=WEB_RETRY_COUNT,
            sleep_time=WEB_RETRY_SLEEP,
        )


def attach_with_definition(node, table, table_uuid, definition):
    # A query cannot state a table definition: give a detached stand-in with this UUID the stored definition.
    node.query(f"CREATE TABLE {table} UUID '{table_uuid}' (x UInt8) ENGINE = Memory")
    node.query(f"DETACH TABLE {table}")
    metadata_path = node.query(
        f"SELECT metadata_path FROM system.detached_tables WHERE database = currentDatabase() AND table = '{table}'"
    ).strip()
    write_metadata(node, metadata_path, f"ATTACH TABLE _ UUID '{table_uuid}' {definition}")
    db_disk_name = get_database_disk_name(node)
    if db_disk_name != "default":
        node.query(f"SYSTEM CLEAR DISK METADATA CACHE {db_disk_name}")
    node.query_with_retry(f"ATTACH TABLE {table}")


def create_source_table(node, table_name, replicated):
    replica = node.name
    engine = (
        f"ReplicatedMergeTree('/clickhouse/tables/1/{table_name}', '{replica}')"
        if replicated
        else "MergeTree()"
    )
    uuid = "cf712b4f-2ca8-435c-ac23-c4393efe52f7"
    definition = """
        (
        price UInt32,
        date Date,
        postcode1 LowCardinality(String),
        postcode2 LowCardinality(String),
        type Enum8('other' = 0, 'terraced' = 1, 'semi-detached' = 2, 'detached' = 3, 'flat' = 4),
        is_new UInt8,
        duration Enum8('unknown' = 0, 'freehold' = 1, 'leasehold' = 2),
        addr1 String,
        addr2 String,
        street LowCardinality(String),
        locality LowCardinality(String),
        town LowCardinality(String),
        district LowCardinality(String),
        county LowCardinality(String)
        )
        ENGINE = {engine}
        ORDER BY (postcode1, postcode2, addr1, addr2)
        SETTINGS disk = disk(type = web, endpoint = 'https://raw.githubusercontent.com/ClickHouse/web-tables-demo/main/web/')
        """.format(engine=engine)
    if replicated:
        # A ReplicatedMergeTree refuses a CREATE over parts that already exist.
        attach_with_definition(node, table_name, uuid, definition)
    else:
        node.query_with_retry(f"CREATE TABLE {table_name} UUID '{uuid}' {definition}")


def create_destination_table(node, table_name, replicated):
    replica = node.name
    engine = (
        f"ReplicatedMergeTree('/clickhouse/tables/1/{table_name}', '{replica}')"
        if replicated
        else "MergeTree()"
    )
    node.query_with_retry(
        """
        CREATE TABLE {table_name}
        (
        price UInt32,
        date Date,
        postcode1 LowCardinality(String),
        postcode2 LowCardinality(String),
        type Enum8('other' = 0, 'terraced' = 1, 'semi-detached' = 2, 'detached' = 3, 'flat' = 4),
        is_new UInt8,
        duration Enum8('unknown' = 0, 'freehold' = 1, 'leasehold' = 2),
        addr1 String,
        addr2 String,
        street LowCardinality(String),
        locality LowCardinality(String),
        town LowCardinality(String),
        district LowCardinality(String),
        county LowCardinality(String)
        )
        ENGINE = {engine}
        ORDER BY (postcode1, postcode2, addr1, addr2)
        """.format(
            table_name=table_name, engine=engine
        )
    )


def test_both_mergetree(start_cluster):
    cleanup([replica1, replica2])
    create_source_table(replica1, "source", False)
    create_destination_table(replica1, "destination", False)

    replica1.query_with_retry(
        "ALTER TABLE destination ATTACH PARTITION tuple() FROM source",
        retry_count=WEB_RETRY_COUNT,
        sleep_time=WEB_RETRY_SLEEP,
    )

    expected = replica1.query_with_retry(
        "SELECT toYear(date) AS year,round(avg(price)) AS price,"
        "bar(price, 0, 1000000, 80) FROM source GROUP BY year ORDER BY year ASC",
        retry_count=WEB_RETRY_COUNT,
        sleep_time=WEB_RETRY_SLEEP,
    )
    assert_eq_with_retry(
        replica1,
        "SELECT toYear(date) AS year,round(avg(price)) AS price,"
        "bar(price, 0, 1000000, 80) FROM destination GROUP BY year ORDER BY year ASC",
        expected,
    )

    assert_eq_with_retry(
        replica1, "SELECT town from destination LIMIT 1", "SCARBOROUGH"
    )

    cleanup([replica1])


def test_all_replicated(start_cluster):
    cleanup([replica1, replica2])
    create_source_table(replica1, "source", True)
    create_destination_table(replica1, "destination", True)
    create_destination_table(replica2, "destination", True)

    replica1.query_with_retry(
        "ALTER TABLE destination ATTACH PARTITION tuple() FROM source",
        retry_count=WEB_RETRY_COUNT,
        sleep_time=WEB_RETRY_SLEEP,
    )
    replica2.query("SYSTEM SYNC REPLICA destination")

    expected = replica1.query_with_retry(
        "SELECT toYear(date) AS year,round(avg(price)) AS price,"
        "bar(price, 0, 1000000, 80) FROM source GROUP BY year ORDER BY year ASC",
        retry_count=WEB_RETRY_COUNT,
        sleep_time=WEB_RETRY_SLEEP,
    )
    assert_eq_with_retry(
        replica1,
        "SELECT toYear(date) AS year,round(avg(price)) AS price,"
        "bar(price, 0, 1000000, 80) FROM destination GROUP BY year ORDER BY year ASC",
        expected,
    )
    assert_eq_with_retry(
        replica2,
        "SELECT toYear(date) AS year,round(avg(price)) AS price,"
        "bar(price, 0, 1000000, 80) FROM destination GROUP BY year ORDER BY year ASC",
        expected,
    )

    assert_eq_with_retry(
        replica1, "SELECT town from destination LIMIT 1", "SCARBOROUGH"
    )

    assert_eq_with_retry(
        replica2, "SELECT town from destination LIMIT 1", "SCARBOROUGH"
    )

    cleanup([replica1, replica2])


def test_only_destination_replicated(start_cluster):
    cleanup([replica1, replica2])
    create_source_table(replica1, "source", False)
    create_destination_table(replica1, "destination", True)
    create_destination_table(replica2, "destination", True)

    replica1.query_with_retry(
        "ALTER TABLE destination ATTACH PARTITION tuple() FROM source",
        retry_count=WEB_RETRY_COUNT,
        sleep_time=WEB_RETRY_SLEEP,
    )
    replica2.query("SYSTEM SYNC REPLICA destination")

    expected = replica1.query_with_retry(
        "SELECT toYear(date) AS year,round(avg(price)) AS price,"
        "bar(price, 0, 1000000, 80) FROM source GROUP BY year ORDER BY year ASC",
        retry_count=WEB_RETRY_COUNT,
        sleep_time=WEB_RETRY_SLEEP,
    )
    assert_eq_with_retry(
        replica1,
        "SELECT toYear(date) AS year,round(avg(price)) AS price,"
        "bar(price, 0, 1000000, 80) FROM destination GROUP BY year ORDER BY year ASC",
        expected,
    )
    assert_eq_with_retry(
        replica2,
        "SELECT toYear(date) AS year,round(avg(price)) AS price,"
        "bar(price, 0, 1000000, 80) FROM destination GROUP BY year ORDER BY year ASC",
        expected,
    )

    assert_eq_with_retry(
        replica1, "SELECT town from destination LIMIT 1", "SCARBOROUGH"
    )

    assert_eq_with_retry(
        replica2, "SELECT town from destination LIMIT 1", "SCARBOROUGH"
    )

    cleanup([replica1, replica2])


def test_not_work_on_different_disk(start_cluster):
    cleanup([replica1, replica2])
    # Replace and move should not work on replace
    create_source_table(replica1, "source", False)
    create_destination_table(replica2, "destination", False)

    replica1.query_and_get_error(
        "ALTER TABLE destination REPLACE PARTITION tuple() FROM source"
    )
    replica1.query_and_get_error(
        "ALTER TABLE destination MOVE PARTITION tuple() FROM source"
    )
    cleanup([replica1, replica2])
