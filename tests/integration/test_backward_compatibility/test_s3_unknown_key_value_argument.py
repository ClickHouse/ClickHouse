import pytest

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import minio_secret_key

cluster = ClickHouseCluster(__file__)

# A released version that ignores an unknown key-value argument of the S3 parser. The definitions are stored
# there, then the server restarts on the current binary, which rejects such a key only in a new or restored definition.
node = cluster.add_instance(
    "node",
    main_configs=["configs/backups.xml"],
    image="clickhouse/clickhouse-server",
    tag="26.3.63.123",
    with_installed_binary=True,
    with_minio=True,
    with_zookeeper=True,
    stay_alive=True,
)

URL = "http://minio1:9001/root/data/s3_unknown_key_value_argument"
CREDENTIALS = f"'minio', '{minio_secret_key}'"
S3 = f"s3('{URL}/a.tsv', {CREDENTIALS}, 'TSV', 'a UInt8', foo_bar = 'x')"
SA_KEY_JSON = '{"type": "service_account", "private_key": "SA_KEY_LEAK_CHECK"}'

DEFINITIONS = {
    "t_engine": f"CREATE TABLE t_engine (a UInt8) ENGINE = S3('{URL}/a.tsv', {CREDENTIALS}, 'TSV', foo_bar = 'x')",
    "t_queue": f"CREATE TABLE t_queue (a UInt8) ENGINE = S3Queue('{URL}/queue/*', {CREDENTIALS}, 'TSV', foo_bar = 'x') "
    "SETTINGS mode = 'unordered', keeper_path = '/clickhouse/s3_unknown_key_value_argument'",
    "t_as": f"CREATE TABLE t_as AS {S3}",
    "t_sa_key": f"CREATE TABLE t_sa_key (a UInt8) ENGINE = S3('{URL}/a.tsv', {CREDENTIALS}, "
    f"google_service_account_key = '{SA_KEY_JSON}', format = 'TSV')",
}

READS = [
    ("SELECT sum(a) FROM t_engine", "6\n"),
    ("SELECT sum(a) FROM t_as", "6\n"),
    ("SELECT sum(a) FROM t_sa_key", "6\n"),
]


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def check_tables(names):
    assert node.query(
        "SELECT name FROM system.tables WHERE database = 'default' AND name LIKE 't\\_%' ORDER BY name"
    ) == "".join(f"{name}\n" for name in sorted(names))
    for query, expected in READS:
        assert node.query(query) == expected, query


def test_stored_unknown_key_value_argument(started_cluster):
    node.query(f"INSERT INTO FUNCTION s3('{URL}/a.tsv', {CREDENTIALS}, 'TSV', 'a UInt8') VALUES (1), (2), (3)")
    for definition in DEFINITIONS.values():
        node.query(definition)
    # The current version refuses `CREATE TABLE ... AS loop(...)`, an older one stored it. Only its loading is checked:
    # a read resolves the inner function as a new query, like the query of a view.
    node.query(f"CREATE TABLE t_loop AS loop({S3})")
    tables = [*DEFINITIONS, "t_loop"]
    check_tables(tables)
    node.query("BACKUP TABLE t_as TO File('s3_unknown_key_value_argument')")

    node.restart_with_latest_version()
    check_tables(tables)

    for name in DEFINITIONS:
        node.query(f"DETACH TABLE {name}")
        node.query(f"ATTACH TABLE {name}")
    check_tables(tables)

    node.query("DROP TABLE t_as SYNC")
    # `RESTORE` checks a definition like `CREATE`, so the stored key needs the setting.
    restore = "RESTORE TABLE t_as FROM File('s3_unknown_key_value_argument')"
    error = node.query_and_get_error(restore)
    assert "Unexpected key-value argument `foo_bar`" in error and "(BAD_ARGUMENTS)" in error, error
    node.query(restore, settings={"throw_on_unknown_storage_setting": 0})
    check_tables(tables)

    # The stored key is still masked.
    show_create = node.query("SHOW CREATE TABLE t_sa_key SETTINGS format_display_secrets_in_show_and_select = 0")
    assert "SA_KEY_LEAK_CHECK" not in show_create
    assert "google_service_account_key = \\'[HIDDEN]\\'" in show_create, show_create

    # A new definition with the same key is rejected.
    for name, definition in DEFINITIONS.items():
        error = node.query_and_get_error(definition.replace(f"TABLE {name} ", f"TABLE {name}_new ", 1))
        assert "Unexpected key-value argument `" in error and "(BAD_ARGUMENTS)" in error, error
