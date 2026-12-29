"""RESTORE accepts a column codec which an older version accepted in an engine that does not apply codecs.
One such table must not stop the restore of the other tables. Only an encryption codec is refused."""

import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/backups.xml", "configs/encryption_codecs.xml"],
    image="clickhouse/clickhouse-server",
    tag="26.11",
    stay_alive=True,
    with_installed_binary=True,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def backup_database(database):
    backup = f"File('/var/lib/clickhouse/backups/{database}_{uuid.uuid4().hex}')"
    assert "BACKUP_CREATED" in node.query(f"BACKUP DATABASE {database} TO {backup}")
    return backup


def check_restored_rows(database):
    assert node.query(f"SELECT count(), sum(k) FROM {database}.mt") == "5\t10\n"
    assert (
        node.query(f"SELECT count(), sum(k), sum(v) FROM {database}.stripelog")
        == "3\t3\t6\n"
    )


def test_restore_column_codecs_not_applied_by_engine(started_cluster):
    columns = "k UInt64 CODEC(ZSTD(1)), v UInt64 CODEC(T64, LZ4)"
    node.query("CREATE DATABASE db")
    node.query(
        "CREATE TABLE db.mt (k UInt64 CODEC(ZSTD(1))) ENGINE = MergeTree ORDER BY k"
    )
    node.query("INSERT INTO db.mt SELECT number FROM numbers(5)")
    node.query(f"CREATE TABLE db.stripelog ({columns}) ENGINE = StripeLog")
    node.query("INSERT INTO db.stripelog SELECT number, number * 2 FROM numbers(3)")
    # Nothing listens on this address: the table is only created, not read.
    node.query(
        f"CREATE TABLE db.s3 ({columns}) ENGINE = S3('http://127.0.0.1:11111/test/x.tsv', NOSIGN, 'TSV')"
    )
    node.query(
        "CREATE TABLE db.fn_structure (k UInt64 CODEC(ZSTD(1))) AS file('x.tsv', 'TSV', 'k UInt64 CODEC(ZSTD(1))')"
    )
    node.query(
        "CREATE MATERIALIZED VIEW db.rmv REFRESH EVERY 1 YEAR (k UInt64 CODEC(ZSTD(1))) ENGINE = StripeLog "
        "AS SELECT number AS k FROM numbers(3)"
    )
    assert_eq_with_retry(node, "SELECT count() FROM db.rmv", "3")
    old_backup = backup_database("db")

    node.query("CREATE DATABASE db_aes")
    node.query(
        "CREATE TABLE db_aes.enc (s String CODEC(AES_128_GCM_SIV)) ENGINE = StripeLog"
    )
    old_aes_backup = backup_database("db_aes")

    node.query("CREATE DATABASE db_first_aes")
    node.query(
        "CREATE TABLE db_first_aes.enc (k UInt64 CODEC(FirstApplicable(T64, AES_128_GCM_SIV))) ENGINE = StripeLog"
    )
    old_first_aes_backup = backup_database("db_first_aes")

    node.restart_with_latest_version()

    assert "RESTORED" in node.query(f"RESTORE DATABASE db AS r1 FROM {old_backup}")
    check_restored_rows("r1")
    assert (
        node.query(
            "SELECT name FROM system.tables WHERE database = 'r1' AND name IN ('s3', 'fn_structure') ORDER BY name"
        )
        == "fn_structure\ns3\n"
    )
    # The codec stays in the definition, as in a table which is loaded after an upgrade.
    assert (
        node.query(
            "SELECT compression_codec FROM system.columns WHERE database = 'r1' AND table = 'stripelog' AND name = 'k'"
        )
        == "CODEC(ZSTD(1))\n"
    )
    # A refresh re-creates the inner table of the view from its restored definition.
    node.query("SYSTEM REFRESH VIEW r1.rmv")
    node.query("SYSTEM WAIT VIEW r1.rmv")
    assert node.query("SELECT count() FROM r1.rmv") == "3\n"

    # The upgraded server must be able to restore its own backup of the loaded tables.
    new_backup = backup_database("db")
    assert "RESTORED" in node.query(f"RESTORE DATABASE db AS r2 FROM {new_backup}")
    check_restored_rows("r2")

    # The restored table would store new data unencrypted.
    # With `FirstApplicable`, only the offsets of a sparse column would be encrypted.
    for database, backup in (
        ("db_aes", old_aes_backup),
        ("db_first_aes", old_first_aes_backup),
    ):
        error = node.query_and_get_error(
            f"RESTORE DATABASE {database} AS r_{database} FROM {backup}"
        )
        assert "ILLEGAL_COLUMN" in error
        assert "AES_128_GCM_SIV" in error

    assert "ILLEGAL_COLUMN" in node.query_and_get_error(
        "CREATE TABLE db.t_new (k UInt64 CODEC(ZSTD(1))) ENGINE = StripeLog"
    )
