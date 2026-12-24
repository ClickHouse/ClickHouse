"""BACKUP/RESTORE destinations must be authorized against the user's SOURCES grants.

`SOURCES ON *.*` revoked, a regex-scoped `WRITE ON S3` for one prefix, and MinIO. Without the
check, the user can write a backup to (and read one from) any bucket the server can reach.
"""

import re

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import minio_secret_key

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=[
        "configs/enable_grants.xml",
        "configs/remote_servers.xml",
        "configs/backups.xml",
    ],
    with_minio=True,
    with_azurite=True,
    with_zookeeper=True,
)

USER = "u67785"
ALLOWED = "http://minio1:9001/root/data/allowed"
DENIED = "http://minio1:9001/root/data/denied"


def s3(url):
    return f"S3('{url}', 'minio', '{minio_secret_key}')"


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        node.query(
            """
            CREATE DATABASE IF NOT EXISTS d67785;
            CREATE TABLE d67785.secrets (x UInt64) ENGINE = MergeTree ORDER BY x;
            INSERT INTO d67785.secrets VALUES (42);
            """
        )
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def restricted_user(started_cluster):
    node.query(f"DROP USER IF EXISTS {USER}")
    node.query(
        f"""
        CREATE USER {USER};
        GRANT BACKUP ON d67785.* TO {USER};
        GRANT CREATE DATABASE, DROP DATABASE ON *.* TO {USER};
        GRANT CREATE TABLE, INSERT, SELECT ON d67785.* TO {USER};
        GRANT CLUSTER ON *.* TO {USER};
        REVOKE SOURCES ON *.* FROM {USER};
        """
    )
    yield
    node.query(f"DROP USER IF EXISTS {USER}")


def test_backup_requires_write_on_the_destination(started_cluster):
    # The reporter's exact case: only the `allowed` prefix is granted, so a backup to `denied`
    # must be refused with ACCESS_DENIED rather than reaching S3 (which used to give S3_ERROR).
    node.query(f"GRANT WRITE ON S3('{ALLOWED}/.*') TO {USER}")

    error = node.query_and_get_error(
        f"BACKUP TABLE d67785.secrets TO {s3(DENIED + '/b1')}", user=USER
    )
    assert "ACCESS_DENIED" in error, error
    assert "WRITE ON S3" in error, error

    node.query(
        f"BACKUP TABLE d67785.secrets TO {s3(ALLOWED + '/b1')} FORMAT Null", user=USER
    )


def test_restore_requires_read_on_the_source(started_cluster):
    node.query(f"BACKUP TABLE d67785.secrets TO {s3(DENIED + '/b2')} FORMAT Null")

    # WRITE alone must not authorize reading a backup back.
    node.query(f"GRANT WRITE ON S3 TO {USER}")
    error = node.query_and_get_error(
        f"RESTORE TABLE d67785.secrets AS d67785.r2 FROM {s3(DENIED + '/b2')}", user=USER
    )
    assert "ACCESS_DENIED" in error, error
    assert (
        node.query("SELECT count() FROM system.tables WHERE database = 'd67785' AND name = 'r2'")
        == "0\n"
    )

    node.query(f"GRANT READ ON S3('{DENIED}/.*') TO {USER}")
    node.query(
        f"RESTORE TABLE d67785.secrets AS d67785.r2 FROM {s3(DENIED + '/b2')} FORMAT Null",
        user=USER,
    )
    assert node.query("SELECT x FROM d67785.r2") == "42\n"
    node.query("DROP TABLE d67785.r2 SYNC")


def test_create_database_backup_engine_requires_read(started_cluster):
    node.query(f"BACKUP DATABASE d67785 TO {s3(DENIED + '/b3')} FORMAT Null")

    error = node.query_and_get_error(
        f"CREATE DATABASE db67785 ENGINE = Backup('d67785', {s3(DENIED + '/b3')})", user=USER
    )
    assert "ACCESS_DENIED" in error, error
    assert node.query("SELECT count() FROM system.databases WHERE name = 'db67785'") == "0\n"

    node.query(f"GRANT READ ON S3('{DENIED}/.*') TO {USER}")
    node.query(
        f"CREATE DATABASE db67785 ENGINE = Backup('d67785', {s3(DENIED + '/b3')})", user=USER
    )
    assert node.query("SELECT x FROM db67785.secrets") == "42\n"
    node.query("DROP DATABASE db67785 SYNC")


def test_named_collection_destination_requires_the_whole_source_grant(started_cluster):
    # A collection can be re-pointed after the check, so it is authorized whole-source: a grant
    # filtered on the URL it currently resolves to is deliberately not enough.
    collection = "nc67785"
    node.query(
        f"""
        CREATE NAMED COLLECTION IF NOT EXISTS {collection} AS
            url = '{DENIED}/b8',
            access_key_id = 'minio',
            secret_access_key = '{minio_secret_key}'
        """
    )
    try:
        # Not what this case tests: the collection itself must be usable by the user.
        node.query(f"GRANT NAMED COLLECTION ON {collection} TO {USER}")
        node.query(f"GRANT WRITE ON S3('{DENIED}/.*') TO {USER}")

        error = node.query_and_get_error(
            f"BACKUP TABLE d67785.secrets TO S3({collection})", user=USER
        )
        assert "ACCESS_DENIED" in error, error
        # Not a missing NAMED COLLECTION privilege, which would also deny.
        assert "WRITE ON S3" in error, error

        node.query(f"GRANT WRITE ON S3 TO {USER}")
        node.query(f"BACKUP TABLE d67785.secrets TO S3({collection}) FORMAT Null", user=USER)
    finally:
        node.query(f"DROP NAMED COLLECTION IF EXISTS {collection}")


def azure(path, container=None):
    return (
        f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', "
        f"'{container or cluster.azurite_container}', '{path}')"
    )


def test_azure_destination_requires_the_matching_direction(started_cluster):
    # The Azure hook is not a copy of the S3 one: its own pre-split blob path and its own
    # reader-UNLOCK direction, so S3 coverage does not transfer.
    error = node.query_and_get_error(
        f"BACKUP TABLE d67785.secrets TO {azure('b9')}", user=USER
    )
    assert "ACCESS_DENIED" in error, error
    assert "WRITE ON AZURE" in error, error

    node.query(f"GRANT WRITE ON AZURE TO {USER}")
    node.query(f"BACKUP TABLE d67785.secrets TO {azure('b9')} FORMAT Null", user=USER)

    # WRITE alone must not authorize reading it back.
    error = node.query_and_get_error(
        f"RESTORE TABLE d67785.secrets AS d67785.r9 FROM {azure('b9')}", user=USER
    )
    assert "ACCESS_DENIED" in error, error
    assert "READ ON AZURE" in error, error
    assert (
        node.query("SELECT count() FROM system.tables WHERE database = 'd67785' AND name = 'r9'")
        == "0\n"
    )

    node.query(f"GRANT READ ON AZURE TO {USER}")
    node.query(
        f"RESTORE TABLE d67785.secrets AS d67785.r9 FROM {azure('b9')} FORMAT Null", user=USER
    )
    assert node.query("SELECT x FROM d67785.r9") == "42\n"
    node.query("DROP TABLE d67785.r9 SYNC")


def test_azure_filtered_grant_matches_the_blob_url(started_cluster):
    # The whole-source case above would still pass if the hook returned an empty URI, which is what
    # a filtered grant distinguishes: an empty URI can only be satisfied whole-source. It also pins
    # WHICH string the filter is matched against - the URL of the blob, the same one the
    # `azureBlobStorage` table function authorizes, so the account and the container are part of it.
    connection_string = cluster.env_variables["AZURITE_CONNECTION_STRING"]
    blob_endpoint = re.search(r"BlobEndpoint=([^;]+)", connection_string).group(1).removesuffix("/")
    container_url = re.escape(f"{blob_endpoint}/{cluster.azurite_container}").replace("\\", "\\\\")
    node.query(f"GRANT WRITE ON AZURE('{container_url}/backups/.*') TO {USER}")

    node.query(f"BACKUP TABLE d67785.secrets TO {azure('backups/az_ok')} FORMAT Null", user=USER)

    error = node.query_and_get_error(
        f"BACKUP TABLE d67785.secrets TO {azure('other/az_denied')}", user=USER
    )
    assert "ACCESS_DENIED" in error, error
    assert "WRITE ON AZURE" in error, error

    error = node.query_and_get_error(
        f"BACKUP TABLE d67785.secrets TO {azure('backups/az_other', 'other-container')}", user=USER
    )
    assert "ACCESS_DENIED" in error, error
    assert "WRITE ON AZURE" in error, error


def test_archive_locator_is_authorized_with_the_archive_name(started_cluster):
    # The locator is captured before a trailing archive filename is stripped from it, so the grant
    # must match the path WITH the archive name. A filter for the containing directory alone must
    # not be enough, otherwise the pre-split field has silently regressed to the stripped path.
    node.query(f"GRANT WRITE ON S3('{ALLOWED}/arc/b.tar.gz') TO {USER}")

    node.query(
        f"BACKUP TABLE d67785.secrets TO {s3(ALLOWED + '/arc/b.tar.gz')} FORMAT Null", user=USER
    )

    error = node.query_and_get_error(
        f"BACKUP TABLE d67785.secrets TO {s3(ALLOWED + '/arc/other.tar.gz')}", user=USER
    )
    assert "ACCESS_DENIED" in error, error
    assert "WRITE ON S3" in error, error


def test_create_database_on_cluster_is_authorized_on_the_initiator(started_cluster):
    # `is_create_database` returns from executeQueryOnCluster before DatabaseFactory runs, so
    # only the initiator preflight can gate this; worker legs have no user by default.
    node.query(f"BACKUP DATABASE d67785 TO {s3(DENIED + '/b7')} FORMAT Null")

    error = node.query_and_get_error(
        f"CREATE DATABASE dbcluster ON CLUSTER one_shard "
        f"ENGINE = Backup('d67785', {s3(DENIED + '/b7')})",
        user=USER,
    )
    assert "ACCESS_DENIED" in error, error
    assert "READ ON S3" in error, error
    assert (
        node.query("SELECT count() FROM system.databases WHERE name = 'dbcluster'")
        == "0\n"
    )

    node.query(f"GRANT READ ON S3('{DENIED}/.*') TO {USER}")
    node.query(
        f"CREATE DATABASE dbcluster ON CLUSTER one_shard "
        f"ENGINE = Backup('d67785', {s3(DENIED + '/b7')})",
        user=USER,
    )
    assert node.query("SELECT x FROM dbcluster.secrets") == "42\n"
    node.query("DROP DATABASE dbcluster ON CLUSTER one_shard SYNC")


def test_restore_on_cluster_authorizes_an_embedded_definition_over_an_existing_database(
    started_cluster,
):
    # `CHECK_ACCESS_ONLY` runs in the initiator process for every host, so a local existence answer
    # cannot stand in for the host that will actually create the database. Without the mode conjunct
    # the check is skipped here and the restricted user reaches the embedded locator unchecked.
    #
    # The outer locator is File and IS granted, so a denial naming READ ON S3 can only come from the
    # embedded S3 locator, which is why the manifest is rewritten to hold one - the
    # attacker-controlled-manifest shape this authorization exists for.
    # The embedded S3 locator carries explicit credentials: the preflight opens the backup with the
    # context of the user, which refuses the credentials of the server. The backup does not exist, so the
    # restore fails on opening it and never logs the definitions, where a masked credential would trip
    # the tests-only `throw_on_match` masking rule.
    node.query("DROP DATABASE IF EXISTS dbembedded SYNC")
    node.query("BACKUP DATABASE d67785 TO File('inner10') FORMAT Null")
    node.query("CREATE DATABASE dbembedded ENGINE = Backup('d67785', File('inner10'))")
    node.query("BACKUP DATABASE dbembedded TO File('outer10') FORMAT Null")
    node.exec_in_container(
        [
            "bash",
            "-c",
            "printf \"CREATE DATABASE dbembedded ENGINE = Backup('d67785', "
            f"{s3(DENIED + '/b10')})\\n\" "
            "> /var/lib/clickhouse/backups/outer10/metadata/dbembedded.sql",
        ],
        user="root",
    )

    # The target database exists on the initiator, which is what used to skip the check.
    assert node.query("SELECT count() FROM system.databases WHERE name = 'dbembedded'") == "1\n"
    node.query(f"GRANT READ ON FILE TO {USER}")

    error = node.query_and_get_error(
        "RESTORE DATABASE dbembedded ON CLUSTER one_shard FROM File('outer10')", user=USER
    )
    assert "ACCESS_DENIED" in error, error
    # Not the outer File locator, and not some other missing privilege.
    assert "READ ON S3" in error, error

    # With the grant, authorization passes: the restore fails on opening the missing embedded backup,
    # not on a missing privilege (code 497).
    node.query(f"GRANT READ ON S3 TO {USER}")
    error = node.query_and_get_error(
        "RESTORE DATABASE dbembedded ON CLUSTER one_shard FROM File('outer10')", user=USER
    )
    assert "Code: 497" not in error, error

    node.query("DROP DATABASE dbembedded SYNC")


def test_restore_on_cluster_refuses_a_quoted_embedded_locator_over_an_existing_database(
    started_cluster,
):
    # The pre-fix carrier: metadata an older server rewrote holds the locator as a string literal, and
    # such a manifest can end up inside a backup. On this path the creation-time refusal never runs -
    # the target database exists, so `CREATE DATABASE IF NOT EXISTS` returns before `DatabaseFactory`,
    # and `allow_different_database_def = 1` waives the definition mismatch that would stop it next.
    # The preflight is therefore the only place that can see the quoted locator, and it must refuse it
    # rather than wave it through unauthorized: the function form of the very same manifest is denied
    # for a missing `READ ON S3` in the case above.
    #
    # The refusal must not print the locator, which is why the assertion below looks for the host that
    # a quoted locator could carry credentials next to.
    node.query("DROP DATABASE IF EXISTS dbquoted SYNC")
    node.query("BACKUP DATABASE d67785 TO File('inner13') FORMAT Null")
    node.query("CREATE DATABASE dbquoted ENGINE = Backup('d67785', File('inner13'))")
    node.query("BACKUP DATABASE dbquoted TO File('outer13') FORMAT Null")
    manifest = (
        "CREATE DATABASE dbquoted ENGINE = Backup('d67785', "
        "'S3(\\'http://minio1:9001/root/data/denied/b13\\')')"
    )
    node.exec_in_container(
        [
            "bash",
            "-c",
            "cat > /var/lib/clickhouse/backups/outer13/metadata/dbquoted.sql <<'MANIFEST'\n"
            f"{manifest}\nMANIFEST",
        ],
        user="root",
    )

    assert node.query("SELECT count() FROM system.databases WHERE name = 'dbquoted'") == "1\n"
    node.query(f"GRANT READ ON FILE TO {USER}")

    error = node.query_and_get_error(
        "RESTORE DATABASE dbquoted ON CLUSTER one_shard FROM File('outer13') "
        "SETTINGS allow_different_database_def = 1",
        user=USER,
    )
    assert "BAD_ARGUMENTS" in error, error
    assert "Expected function as the backup destination" in error, error
    assert "minio1" not in error, error

    node.query("DROP DATABASE dbquoted SYNC")


def test_restore_on_cluster_of_a_real_backup_engine_manifest_authorizes_the_inner_locator(
    started_cluster,
):
    # The manifest is NOT crafted here, which is the point: `BACKUP DATABASE` writes the inner locator
    # as the function it is, so a real manifest carries a locator that authorization can decode, and
    # the embedded one is checked exactly as a rewritten one is. Only this shape can see that, so it is
    # a separate case from the rewritten one - which asserts the security property against a locator
    # the definition never held. The outer locator is a Disk backup, which needs READ ON DISK, so a
    # denial naming READ ON FILE can only come from the inner one.
    node.query("DROP DATABASE IF EXISTS dbreal SYNC")
    node.query("BACKUP DATABASE d67785 TO File('inner11') FORMAT Null")
    node.query("CREATE DATABASE dbreal ENGINE = Backup('d67785', File('inner11'))")
    node.query("BACKUP DATABASE dbreal TO Disk('backup_disk', 'outer11') FORMAT Null")
    manifest = node.exec_in_container(
        [
            "bash",
            "-c",
            "cat /var/lib/clickhouse/disks/backup_disk/outer11/metadata/dbreal.sql",
        ],
        user="root",
    )
    # The locator really is the function form: an ASTFunction, not an ASTLiteral holding its text.
    assert "Backup('d67785', File('inner11'))" in manifest, manifest

    # Only the outer locator's own grant, so the embedded File locator is the one that is missing.
    node.query(f"GRANT READ ON DISK TO {USER}")

    error = node.query_and_get_error(
        "RESTORE DATABASE dbreal ON CLUSTER one_shard FROM Disk('backup_disk', 'outer11')",
        user=USER,
    )
    assert "ACCESS_DENIED" in error, error
    assert "READ ON FILE" in error, error

    # Target exists and its definition matches the manifest, so nothing is created and the restore
    # fully succeeds.
    node.query(f"GRANT READ ON FILE TO {USER}")
    node.query(
        "RESTORE DATABASE dbreal ON CLUSTER one_shard FROM Disk('backup_disk', 'outer11') FORMAT Null",
        user=USER,
    )

    # Target absent, so creation runs: the locator parses, and the created database reads the tables of
    # the inner backup.
    node.query("DROP DATABASE dbreal SYNC")
    node.query(
        "RESTORE DATABASE dbreal ON CLUSTER one_shard FROM Disk('backup_disk', 'outer11') FORMAT Null",
        user=USER,
    )
    assert node.query("SELECT x FROM dbreal.secrets") == "42\n"
    node.query("DROP DATABASE dbreal SYNC")


def test_explicit_base_backup_locator_is_authorized_on_the_initiator(started_cluster):
    # A base backup opens lazily and a worker leg carries no user, so on RESTORE ON CLUSTER the
    # workers read the base while the initiator never opens it at all: only a preflight before
    # dispatch can authorize it. The outer locator is granted throughout, so a denial naming
    # READ ON S3 can only come from the base.
    #
    # The table comment makes the two manifests differ, which is load-bearing: with identical
    # metadata the initiator's own manifest write opens the base and denies for that reason
    # instead, so the case would pass without the preflight. Only the data file dedups, and that
    # read happens exclusively on the workers. Measured on a binary without the preflight: this
    # RESTORE succeeds and hands the user the base's rows.
    node.query("DROP TABLE IF EXISTS d67785.based SYNC")
    node.query(
        "CREATE TABLE d67785.based (x UInt64) ENGINE = MergeTree ORDER BY x "
        "COMMENT 'a comment long enough that dropping it shrinks the .sql file'"
    )
    node.query("INSERT INTO d67785.based VALUES (7)")
    node.query(f"BACKUP TABLE d67785.based TO {s3(DENIED + '/base12')} FORMAT Null")
    node.query("ALTER TABLE d67785.based MODIFY COMMENT ''")
    node.query(
        f"BACKUP TABLE d67785.based TO {s3(ALLOWED + '/outer12')} "
        f"SETTINGS base_backup={s3(DENIED + '/base12')} FORMAT Null"
    )

    node.query(f"GRANT SELECT, INSERT ON d67785.based TO {USER}")
    node.query(f"GRANT WRITE ON S3('{ALLOWED}/.*') TO {USER}")
    node.query(f"GRANT READ ON S3('{ALLOWED}/.*') TO {USER}")

    error = node.query_and_get_error(
        f"RESTORE TABLE d67785.based AS d67785.r12 ON CLUSTER one_shard "
        f"FROM {s3(ALLOWED + '/outer12')} SETTINGS base_backup={s3(DENIED + '/base12')}",
        user=USER,
    )
    assert "ACCESS_DENIED" in error, error
    assert "READ ON S3" in error, error
    assert (
        node.query("SELECT count() FROM system.tables WHERE database = 'd67785' AND name = 'r12'")
        == "0\n"
    )

    # An incremental BACKUP reads its base, so the base is READ even though the outer locator is
    # WRITE. A denial naming WRITE ON S3 would mean the base inherited the outer's direction.
    error = node.query_and_get_error(
        f"BACKUP TABLE d67785.based ON CLUSTER one_shard TO {s3(ALLOWED + '/inc12')} "
        f"SETTINGS base_backup={s3(DENIED + '/base12')}",
        user=USER,
    )
    assert "ACCESS_DENIED" in error, error
    assert "READ ON S3" in error, error

    node.query(f"GRANT READ ON S3('{DENIED}/.*') TO {USER}")
    node.query(
        f"BACKUP TABLE d67785.based ON CLUSTER one_shard TO {s3(ALLOWED + '/inc12')} "
        f"SETTINGS base_backup={s3(DENIED + '/base12')} FORMAT Null",
        user=USER,
    )
    node.query(
        f"RESTORE TABLE d67785.based AS d67785.r12 ON CLUSTER one_shard "
        f"FROM {s3(ALLOWED + '/outer12')} SETTINGS base_backup={s3(DENIED + '/base12')} FORMAT Null",
        user=USER,
    )
    # The row lives in the base: `outer12`'s data file deduplicated fully against it, so a correct
    # value here also proves the base really is read rather than skipped.
    assert node.query("SELECT x FROM d67785.r12") == "7\n"
    node.query("DROP TABLE d67785.r12 SYNC")
    node.query("DROP TABLE d67785.based SYNC")


def test_on_cluster_is_authorized_on_the_initiator(started_cluster):
    # A worker leg runs with no user by default, so the initiator must reject the query before
    # distributing it; and a granted user's ON CLUSTER backup must keep working.
    error = node.query_and_get_error(
        f"BACKUP TABLE d67785.secrets ON CLUSTER one_shard TO {s3(DENIED + '/b4')}", user=USER
    )
    assert "ACCESS_DENIED" in error, error
    # The denial must be the source check, not some other missing privilege.
    assert "WRITE ON S3" in error, error

    node.query(f"GRANT WRITE ON S3 TO {USER}")
    node.query(
        f"BACKUP TABLE d67785.secrets ON CLUSTER one_shard TO {s3(ALLOWED + '/b4')} FORMAT Null",
        user=USER,
    )


def test_restore_on_cluster_refuses_a_cyclic_base_backup_chain(started_cluster):
    # The initiator opens the whole base chain to authorize it, and the metadata is writable by
    # whoever can write the backup, so a -> b -> a must be refused instead of being walked forever.
    # The comment change keeps `.sql` in each backup, so no file of `cyc_a` needs its crafted base:
    # without the walk this RESTORE succeeds.
    node.query("DROP TABLE IF EXISTS d67785.cyclic SYNC")
    node.query(
        "CREATE TABLE d67785.cyclic (x UInt64) ENGINE = MergeTree ORDER BY x "
        "COMMENT 'a comment long enough that dropping it shrinks the .sql file'"
    )
    node.query("INSERT INTO d67785.cyclic VALUES (5)")
    node.query("BACKUP TABLE d67785.cyclic TO File('cyc_a') FORMAT Null")
    node.query("ALTER TABLE d67785.cyclic MODIFY COMMENT ''")
    node.query(
        "BACKUP TABLE d67785.cyclic TO File('cyc_b') "
        "SETTINGS base_backup = File('cyc_a') FORMAT Null"
    )

    metadata_b = node.exec_in_container(
        ["cat", "/var/lib/clickhouse/backups/cyc_b/.backup"], user="root"
    )
    uuid_b = re.search(r"<uuid>([^<]+)</uuid>", metadata_b).group(1)
    base_of_a = (
        f"<base_backup>File('cyc_b')</base_backup><base_backup_uuid>{uuid_b}</base_backup_uuid>"
    )
    node.exec_in_container(
        [
            "bash",
            "-c",
            f"sed -i \"s#</uuid>#</uuid>{base_of_a}#\" /var/lib/clickhouse/backups/cyc_a/.backup",
        ],
        user="root",
    )
    assert base_of_a in node.exec_in_container(
        ["cat", "/var/lib/clickhouse/backups/cyc_a/.backup"], user="root"
    )

    error = node.query_and_get_error(
        "RESTORE TABLE d67785.cyclic AS d67785.r_cyc ON CLUSTER one_shard FROM File('cyc_b')",
        timeout=60,
    )
    assert "WRONG_BASE_BACKUP" in error, error
    assert (
        node.query("SELECT count() FROM system.tables WHERE database = 'd67785' AND name = 'r_cyc'")
        == "0\n"
    )
    node.query("DROP TABLE d67785.cyclic SYNC")
