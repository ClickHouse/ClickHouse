"""
Remote sources (table functions and engines that connect to a network address) are available only to the user `default`
while a connection to the server can be made without credentials: there is a user without a password, or the interserver
interface or the Keeper interface accepts connections without credentials.
See `access_control_improvements.remote_sources_require_authenticated_local_access`.

The server `node` has a password for every user, credentials for the interserver interface, and a password for Keeper.
The tests open one of these doors and close it back.
"""

import os

import pytest

from helpers.cluster import ClickHouseCluster

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
CONFIG_DIR = "/etc/clickhouse-server/config.d"

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=[
        "configs/restriction.xml",
        "configs/interserver_credentials.xml",
        "configs/keeper.xml",
        "configs/clusters.xml",
    ],
    user_configs=["configs/users.xml"],
    # `test_attach_detached_table_with_remote_disk` edits the stored definition of a table in the local filesystem.
    with_remote_database_disk=False,
)

# The same, but Keeper has no password: it is read at the start of the server.
node_keeper_without_password = cluster.add_instance(
    "node_keeper_without_password",
    main_configs=[
        "configs/restriction.xml",
        "configs/interserver_credentials.xml",
        "configs/keeper_without_password.xml",
    ],
    user_configs=["configs/users.xml"],
)

DEFAULT = {"user": "default", "password": "default_password"}
# Has all the privileges.
ALICE = {"user": "alice", "password": "alice_password"}
# Has only a grant with a filter: `READ ON URL('<regexp>')`.
BOB = {"user": "bob", "password": "bob_password"}

PING_URL = "http://localhost:8123/ping"

USERS_WITHOUT_PASSWORD = "there are users who can log in without a password"
INTERSERVER_WITHOUT_CREDENTIALS = (
    "the interserver interface accepts connections without credentials"
)
KEEPER_WITHOUT_PASSWORD = "the Keeper interface accepts connections without a password"

REMOTE_QUERIES = [
    "SELECT * FROM remote('127.0.0.1', system.one, 'alice', 'alice_password')",
    f"SELECT * FROM url('{PING_URL}', LineAsString, 's String')",
    f"CREATE TABLE remote_source_table (s String) ENGINE = URL('{PING_URL}', LineAsString)",
    "CREATE DICTIONARY remote_source_dictionary (id UInt64, value UInt64) PRIMARY KEY id"
    " SOURCE(CLICKHOUSE(QUERY 'SELECT 1 AS id, 2 AS value' USER 'alice' PASSWORD 'alice_password'))"
    " LAYOUT(FLAT()) LIFETIME(0)",
]

URL_QUERY = REMOTE_QUERIES[1]

# A disk defined in the query is checked before it is built, so this query is only expected to be refused.
REMOTE_DISK_QUERY = (
    "CREATE TABLE remote_disk_table (x UInt8) ENGINE = MergeTree ORDER BY x"
    " SETTINGS disk = disk(type = web, endpoint = 'http://localhost:8123/ping/')"
)

LOCAL_QUERIES = [
    "SELECT * FROM file('local_source.tsv', TSV, 'x UInt8')",
    "CREATE TABLE local_source_table (x UInt8) ENGINE = File(TSV)",
    "CREATE DICTIONARY local_source_dictionary (id UInt64, value UInt64) PRIMARY KEY id"
    " SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0)",
    "CREATE TABLE local_disk_table (x UInt8) ENGINE = MergeTree ORDER BY x"
    " SETTINGS disk = disk(type = local, path = '/var/lib/clickhouse/disks/local_disk/')",
    # Reads a local file in `user_files`, like the `file` source.
    "CREATE DICTIONARY local_regexp_tree_dictionary (regexp String, value String) PRIMARY KEY regexp"
    " SOURCE(YAMLRegExpTree(PATH '/var/lib/clickhouse/user_files/regexp_tree.yaml'))"
    " LAYOUT(REGEXP_TREE) LIFETIME(0)",
]


def cleanup(instance):
    instance.query(
        "DROP TABLE IF EXISTS remote_source_table;"
        " DROP TABLE IF EXISTS local_source_table;"
        " DROP TABLE IF EXISTS local_disk_table SYNC;"
        " DROP DICTIONARY IF EXISTS remote_source_dictionary;"
        " DROP DICTIONARY IF EXISTS local_source_dictionary;"
        " DROP DICTIONARY IF EXISTS local_regexp_tree_dictionary;",
        **DEFAULT,
    )


def check_allowed(instance=node, user=ALICE, queries=REMOTE_QUERIES):
    for query in queries:
        instance.query(query, **user)
    cleanup(instance)


def check_restricted(
    reason, instance=node, user=ALICE, queries=REMOTE_QUERIES + [REMOTE_DISK_QUERY]
):
    for query in queries:
        error = instance.query_and_get_error(query, **user)
        assert "ACCESS_DENIED" in error, query
        assert reason in error, query

    # The local sources and the user `default` are not affected.
    check_allowed(instance, user=ALICE, queries=LOCAL_QUERIES)
    check_allowed(instance, user=DEFAULT)


def replace_config(name, replacement):
    node.copy_file_to_container(
        os.path.join(SCRIPT_DIR, "configs", replacement), f"{CONFIG_DIR}/{name}"
    )
    node.query("SYSTEM RELOAD CONFIG", **DEFAULT)


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        for instance in (node, node_keeper_without_password):
            instance.query(
                "INSERT INTO FUNCTION file('local_source.tsv', TSV, 'x UInt8') VALUES (1)",
                **DEFAULT,
            )
            instance.query(
                "INSERT INTO FUNCTION file('regexp_tree.yaml', TSVRaw, 's String')"
                " VALUES ('- regexp: ''.*'''), ('  value: ''ok''')",
                **DEFAULT,
            )
            instance.query(
                "CREATE USER alice IDENTIFIED BY 'alice_password';"
                " GRANT ALL ON *.* TO alice;"
                " CREATE USER bob IDENTIFIED BY 'bob_password';"
                " GRANT CREATE TEMPORARY TABLE ON *.* TO bob;"
                " GRANT READ ON URL('http://localhost:8123/.*') TO bob;",
                **DEFAULT,
            )
        yield cluster
    finally:
        cluster.shutdown()


def test_users_without_password():
    check_allowed()
    check_allowed(user=BOB, queries=[URL_QUERY])

    node.query("CREATE USER nobody IDENTIFIED WITH no_password", **DEFAULT)
    check_restricted(USERS_WITHOUT_PASSWORD)
    check_restricted(USERS_WITHOUT_PASSWORD, user=BOB, queries=[URL_QUERY])

    # Nobody can log in as a user without allowed hosts.
    node.query("ALTER USER nobody HOST NONE", **DEFAULT)
    check_allowed()

    # An empty password is as good as no password.
    node.query(
        "ALTER USER nobody IDENTIFIED WITH sha256_password BY ''", **DEFAULT
    )
    check_allowed()
    node.query("ALTER USER nobody HOST LOCAL", **DEFAULT)
    check_restricted(USERS_WITHOUT_PASSWORD)

    node.query("ALTER USER nobody IDENTIFIED BY 'nobody_password'", **DEFAULT)
    check_allowed()

    node.query("ALTER USER nobody IDENTIFIED WITH no_password", **DEFAULT)
    check_restricted(USERS_WITHOUT_PASSWORD)

    node.query("DROP USER nobody", **DEFAULT)
    check_allowed()
    check_allowed(user=BOB, queries=[URL_QUERY])


def test_interserver_interface_without_credentials():
    check_allowed()

    # A user name with an empty password needs no secret either, be it the current credentials or old ones.
    for credentials in [
        "interserver_credentials_allow_empty.xml",
        "interserver_credentials_empty_password.xml",
        "interserver_credentials_old_empty_password.xml",
    ]:
        try:
            replace_config("interserver_credentials.xml", credentials)
            check_restricted(INTERSERVER_WITHOUT_CREDENTIALS)
        finally:
            replace_config("interserver_credentials.xml", "interserver_credentials.xml")

        check_allowed()


def test_keeper_without_password():
    check_allowed()
    check_restricted(KEEPER_WITHOUT_PASSWORD, instance=node_keeper_without_password)


def test_restore_dictionary_with_remote_source():
    # A restored dictionary is created by an internal query, so its source is checked by `RESTORE` itself.
    backup = "File('/backups/remote_source_dictionary/')"
    node.query(REMOTE_QUERIES[3], **ALICE)
    node.query(f"BACKUP DICTIONARY remote_source_dictionary TO {backup}", **ALICE)
    cleanup(node)

    node.query("CREATE USER nobody IDENTIFIED WITH no_password", **DEFAULT)
    try:
        error = node.query_and_get_error(
            f"RESTORE DICTIONARY remote_source_dictionary FROM {backup}", **ALICE
        )
        assert "ACCESS_DENIED" in error
        assert USERS_WITHOUT_PASSWORD in error
        assert (
            node.query("EXISTS DICTIONARY remote_source_dictionary", **DEFAULT).strip()
            == "0"
        )
    finally:
        node.query("DROP USER nobody", **DEFAULT)

    node.query(f"RESTORE DICTIONARY remote_source_dictionary FROM {backup}", **ALICE)
    cleanup(node)


def test_restore_query_runner_with_cluster():
    # `QueryRunner` with a cluster requires `READ` and `WRITE` on `REMOTE` rather than a remote table engine.
    # The restored table is created by an internal query, so the source is checked by `RESTORE` itself.
    backup = "File('/backups/remote_source_query_runner/')"
    node.query(
        "CREATE TABLE remote_source_query_runner (query String) ENGINE = QueryRunner SETTINGS cluster = 'some_cluster'",
        **ALICE,
    )
    node.query(f"BACKUP TABLE remote_source_query_runner TO {backup}", **ALICE)
    node.query("DROP TABLE remote_source_query_runner", **ALICE)

    node.query("CREATE USER nobody IDENTIFIED WITH no_password", **DEFAULT)
    try:
        error = node.query_and_get_error(
            f"RESTORE TABLE remote_source_query_runner FROM {backup}", **ALICE
        )
        assert "ACCESS_DENIED" in error
        assert USERS_WITHOUT_PASSWORD in error
        assert (
            node.query("EXISTS TABLE remote_source_query_runner", **DEFAULT).strip()
            == "0"
        )
    finally:
        node.query("DROP USER nobody", **DEFAULT)

    node.query(f"RESTORE TABLE remote_source_query_runner FROM {backup}", **ALICE)
    node.query("DROP TABLE remote_source_query_runner", **ALICE)


def test_attach_detached_remote_database():
    # A short `ATTACH DATABASE` takes the engine from the stored definition, which is checked as well.
    node.query(
        "CREATE DATABASE remote_source_database ENGINE = Remote('127.0.0.1', system, 'alice', 'alice_password')",
        **ALICE,
    )
    node.query("DETACH DATABASE remote_source_database", **ALICE)

    node.query("CREATE USER nobody IDENTIFIED WITH no_password", **DEFAULT)
    try:
        error = node.query_and_get_error("ATTACH DATABASE remote_source_database", **ALICE)
        assert "ACCESS_DENIED" in error
        assert USERS_WITHOUT_PASSWORD in error
    finally:
        node.query("DROP USER nobody", **DEFAULT)

    node.query("ATTACH DATABASE remote_source_database", **ALICE)
    node.query("DROP DATABASE remote_source_database", **ALICE)


def test_attach_detached_dictionary_and_query_runner():
    # A short `ATTACH` takes the source of a dictionary and the settings of an engine from the stored definition,
    # which are checked as well: they are not controlled by the name of the engine.
    node.query(REMOTE_QUERIES[3], **ALICE)
    node.query(
        "CREATE TABLE remote_source_query_runner (query String) ENGINE = QueryRunner SETTINGS cluster = 'some_cluster'",
        **ALICE,
    )
    node.query("DETACH DICTIONARY remote_source_dictionary", **ALICE)
    node.query("DETACH TABLE remote_source_query_runner", **ALICE)

    attach_queries = [
        "ATTACH DICTIONARY remote_source_dictionary",
        "ATTACH TABLE remote_source_query_runner",
    ]
    node.query("CREATE USER nobody IDENTIFIED WITH no_password", **DEFAULT)
    try:
        for query in attach_queries:
            error = node.query_and_get_error(query, **ALICE)
            assert "ACCESS_DENIED" in error, query
            assert USERS_WITHOUT_PASSWORD in error, query
    finally:
        node.query("DROP USER nobody", **DEFAULT)

    for query in attach_queries:
        node.query(query, **ALICE)
    node.query("DROP TABLE remote_source_query_runner", **ALICE)
    cleanup(node)


def test_attach_detached_in_replicated_database():
    # In a `Replicated` database, a short `ATTACH` is replicated before the stored definition is read, and the replicas
    # run it without the user. So the stored definition of the initiator is checked before the query is replicated.
    node.query(
        "CREATE DATABASE replicated_attach ENGINE = Replicated('/clickhouse/replicated_attach', 's1', 'r1')",
        **ALICE,
    )
    try:
        node.query(
            "CREATE DICTIONARY replicated_attach.remote_dictionary (id UInt64, value UInt64) PRIMARY KEY id"
            " SOURCE(CLICKHOUSE(QUERY 'SELECT 1 AS id, 2 AS value' USER 'alice' PASSWORD 'alice_password'))"
            " LAYOUT(FLAT()) LIFETIME(0)",
            **ALICE,
        )
        node.query(
            f"CREATE TABLE replicated_attach.remote_table (s String) ENGINE = URL('{PING_URL}', LineAsString)",
            **ALICE,
        )
        node.query(
            "CREATE TABLE replicated_attach.local_table (x UInt8) ENGINE = MergeTree ORDER BY x",
            **ALICE,
        )
        node.query("DETACH DICTIONARY replicated_attach.remote_dictionary PERMANENTLY", **ALICE)
        node.query("DETACH TABLE replicated_attach.remote_table PERMANENTLY", **ALICE)
        node.query("DETACH TABLE replicated_attach.local_table PERMANENTLY", **ALICE)

        attach_queries = [
            "ATTACH DICTIONARY replicated_attach.remote_dictionary",
            "ATTACH TABLE replicated_attach.remote_table",
        ]
        node.query("CREATE USER nobody IDENTIFIED WITH no_password", **DEFAULT)
        try:
            for query in attach_queries:
                error = node.query_and_get_error(query, **ALICE)
                assert "ACCESS_DENIED" in error, query
                assert USERS_WITHOUT_PASSWORD in error, query
            # A table without a remote source is not affected.
            node.query("ATTACH TABLE replicated_attach.local_table", **ALICE)
        finally:
            node.query("DROP USER nobody", **DEFAULT)

        for query in attach_queries:
            node.query(query, **ALICE)
        assert node.query("SELECT dictGet('replicated_attach.remote_dictionary', 'value', toUInt64(1))", **ALICE) == "2\n"
    finally:
        node.query("DROP DATABASE IF EXISTS replicated_attach SYNC", **DEFAULT)


def test_alter_remote_database_settings():
    # `MODIFY SETTING` can change the remote source of a database, e.g. the credentials of a `DataLakeCatalog`.
    # A `Glue` catalog does not connect on `CREATE DATABASE`; the restriction is checked before the engine applies the settings.
    glue_settings = {
        "allow_experimental_database_glue_catalog": 1,
        "allow_database_glue_catalog": 1,
    }
    node.query(
        "CREATE DATABASE remote_source_catalog ENGINE = DataLakeCatalog('http://localhost:1/')"
        " SETTINGS catalog_type = 'glue', region = 'us-east-1',"
        " aws_access_key_id = 'key', aws_secret_access_key = 'secret'",
        settings=glue_settings,
        **ALICE,
    )
    alter = "ALTER DATABASE remote_source_catalog MODIFY SETTING region = 'us-east-2'"

    node.query("CREATE USER nobody IDENTIFIED WITH no_password", **DEFAULT)
    try:
        error = node.query_and_get_error(alter, **ALICE)
        assert "ACCESS_DENIED" in error
        assert USERS_WITHOUT_PASSWORD in error
    finally:
        node.query("DROP USER nobody", **DEFAULT)

    # Without the restriction, the engine itself decides: `Glue` does not support `MODIFY SETTING`.
    assert "ACCESS_DENIED" not in node.query_and_get_error(alter, **ALICE)
    node.query("DROP DATABASE remote_source_catalog", **ALICE)


def test_attach_detached_table_with_remote_disk():
    # A short `ATTACH TABLE` builds the disk of the stored definition, which is checked like the engine.
    # The stored definition is edited to define a remote disk: it is refused before the disk is built.
    node.query(LOCAL_QUERIES[3], **DEFAULT)
    metadata_path = node.query(
        "SELECT metadata_path FROM system.tables WHERE database = currentDatabase() AND name = 'local_disk_table'",
        **DEFAULT,
    ).strip()
    # Relative to the data directory.
    metadata_path = f"/var/lib/clickhouse/{metadata_path}"
    node.query("DETACH TABLE local_disk_table", **DEFAULT)

    local_disk = "type = local"
    remote_disk = "type = web, endpoint = 'http://localhost:8123/ping/'"

    def edit_metadata(old, new):
        node.exec_in_container(
            ["bash", "-c", f"sed -i \"s|{old}|{new}|\" {metadata_path}"], user="root"
        )

    edit_metadata(local_disk, remote_disk)
    node.query("CREATE USER nobody IDENTIFIED WITH no_password", **DEFAULT)
    try:
        error = node.query_and_get_error("ATTACH TABLE local_disk_table", **ALICE)
        assert "ACCESS_DENIED" in error
        assert USERS_WITHOUT_PASSWORD in error
    finally:
        node.query("DROP USER nobody", **DEFAULT)
        edit_metadata(remote_disk, local_disk)

    node.query("ATTACH TABLE local_disk_table", **ALICE)
    cleanup(node)


def test_attach_detached_database_with_remote_metadata_disk():
    # A short `ATTACH DATABASE` builds the metadata disk of the stored definition, which is checked like the engine.
    # The stored definition is edited to define a remote disk: it is refused before the disk is built.
    node.query(
        "CREATE DATABASE local_disk_database ENGINE = Atomic"
        " SETTINGS disk = disk(type = local, path = '/var/lib/clickhouse/disks/local_metadata_disk/')",
        **DEFAULT,
    )
    node.query("DETACH DATABASE local_disk_database", **DEFAULT)
    metadata_path = "/var/lib/clickhouse/metadata/local_disk_database.sql"

    local_disk = "type = local"
    remote_disk = "type = web, endpoint = 'http://localhost:8123/ping/'"

    def edit_metadata(old, new):
        node.exec_in_container(
            ["bash", "-c", f"sed -i \"s|{old}|{new}|\" {metadata_path}"], user="root"
        )

    edit_metadata(local_disk, remote_disk)
    node.query("CREATE USER nobody IDENTIFIED WITH no_password", **DEFAULT)
    try:
        error = node.query_and_get_error("ATTACH DATABASE local_disk_database", **ALICE)
        assert "ACCESS_DENIED" in error
        assert USERS_WITHOUT_PASSWORD in error
    finally:
        node.query("DROP USER nobody", **DEFAULT)
        edit_metadata(remote_disk, local_disk)

    node.query("ATTACH DATABASE local_disk_database", **ALICE)
    node.query("DROP DATABASE local_disk_database SYNC", **ALICE)


def test_on_cluster():
    # Without `distributed_ddl_use_initial_user_and_roles`, the hosts run an `ON CLUSTER` query without the user,
    # so what they find only then is checked by the initiator: the stored engine of a short `ATTACH` and a disk defined in the query.
    node.query(
        "CREATE DATABASE remote_source_database ENGINE = Remote('127.0.0.1', system, 'alice', 'alice_password')",
        **ALICE,
    )
    node.query("DETACH DATABASE remote_source_database", **ALICE)

    node.query("CREATE USER nobody IDENTIFIED WITH no_password", **DEFAULT)
    try:
        for query in [
            "ATTACH DATABASE remote_source_database ON CLUSTER some_cluster",
            # The initiator authorizes the locator of `Backup` before the dispatch, it includes the restriction.
            "CREATE DATABASE remote_backup_database ON CLUSTER some_cluster"
            " ENGINE = Backup('data', S3('http://localhost:8123/backups/full/', 'test', 'testtest'))",
            "CREATE TABLE remote_disk_table ON CLUSTER some_cluster (x UInt8) ENGINE = MergeTree ORDER BY x"
            " SETTINGS disk = disk(type = web, endpoint = 'http://localhost:8123/ping/')",
            # The database may exist only on the hosts, which would apply the settings with full access.
            "ALTER DATABASE database_only_on_hosts ON CLUSTER some_cluster MODIFY SETTING region = 'us-east-2'",
        ]:
            error = node.query_and_get_error(query, **ALICE)
            assert "ACCESS_DENIED" in error, query
            assert USERS_WITHOUT_PASSWORD in error, query

        # A local disk defined in the query is not a remote source.
        node.query(
            "CREATE TABLE local_disk_table ON CLUSTER some_cluster (x UInt8) ENGINE = MergeTree ORDER BY x"
            " SETTINGS disk = disk(type = local, path = '/var/lib/clickhouse/disks/local_disk/')",
            **ALICE,
        )

        # A source replaced with `null` is not a remote source.
        node.query(
            "CREATE DICTIONARY remote_source_dictionary (id UInt64, value UInt64) PRIMARY KEY id"
            f" SOURCE(HTTP(URL '{PING_URL}' FORMAT 'TSV')) LAYOUT(FLAT()) LIFETIME(0)",
            settings={"restore_replace_external_dictionary_source_to_null": 1},
            **ALICE,
        )
    finally:
        node.query("DROP USER nobody", **DEFAULT)

    cleanup(node)
    node.query("ATTACH DATABASE remote_source_database", **ALICE)
    node.query("DROP DATABASE remote_source_database", **ALICE)
