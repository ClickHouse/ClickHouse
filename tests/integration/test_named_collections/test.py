import logging
import os
import time
import threading
import random
from contextlib import nullcontext as does_not_raise

import pytest
import uuid

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
NAMED_COLLECTIONS_CONFIG = os.path.join(
    SCRIPT_DIR, "./configs/config.d/named_collections.xml"
)

ZK_PATH = "/named_collections_path"


@pytest.fixture(scope="module")
def cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "node",
            main_configs=[
                "configs/config.d/named_collections.xml",
                "configs/config.d/clusters.xml",
                "configs/config.d/async_load_databases.xml",
            ],
            user_configs=[
                "configs/users.d/users.xml",
            ],
            dictionaries=[
                "configs/dictionaries/config_dict_using_collection.xml",
                "configs/dictionaries/config_dict_in_database.xml",
                "configs/dictionaries/config_dict_lazy_using_collection.xml",
            ],
            stay_alive=True,
        )
        cluster.add_instance(
            "node_with_keeper",
            main_configs=[
                "configs/config.d/named_collections_with_zookeeper.xml",
            ],
            user_configs=[
                "configs/users.d/users.xml",
            ],
            stay_alive=True,
            with_zookeeper=True,
        )
        cluster.add_instance(
            "node_with_keeper_2",
            main_configs=[
                "configs/config.d/named_collections_with_zookeeper.xml",
            ],
            user_configs=[
                "configs/users.d/users.xml",
            ],
            stay_alive=True,
            with_zookeeper=True,
        )
        cluster.add_instance(
            "node_only_named_collection_control",
            main_configs=[
                "configs/config.d/named_collections.xml",
            ],
            user_configs=[
                "configs/users.d/users_only_named_collection_control.xml",
            ],
            stay_alive=True,
        )
        cluster.add_instance(
            "node_no_default_access",
            main_configs=[
                "configs/config.d/named_collections.xml",
            ],
            user_configs=[
                "configs/users.d/users_no_default_access.xml",
            ],
            stay_alive=True,
        )

        logging.info("Starting cluster...")
        cluster.start()
        logging.info("Cluster started")

        yield cluster
    finally:
        cluster.shutdown()


def replace_in_server_config(node, old, new):
    node.replace_in_config(
        "/etc/clickhouse-server/config.d/named_collections.xml",
        old,
        new,
    )


def replace_in_users_config(node, old, new):
    node.replace_in_config(
        "/etc/clickhouse-server/users.d/users.xml",
        old,
        new,
    )


def test_default_access(cluster):
    node = cluster.instances["node_no_default_access"]
    assert 0 == int(node.query("select count() from system.named_collections"))
    node = cluster.instances["node_only_named_collection_control"]
    assert 1 == int(node.query("select count() from system.named_collections"))
    assert (
        node.query("select collection['key1'] from system.named_collections").strip()
        == "[HIDDEN]"
    )

    node = cluster.instances["node"]
    assert int(node.query("select count() from system.named_collections")) > 0

    replace_in_users_config(
        node, "named_collection_control>1", "named_collection_control>0"
    )
    assert "named_collection_control>0" in node.exec_in_container(
        ["bash", "-c", "cat /etc/clickhouse-server/users.d/users.xml"]
    )
    node.restart_clickhouse()
    assert 0 == int(node.query("select count() from system.named_collections"))

    replace_in_users_config(
        node, "named_collection_control>0", "named_collection_control>1"
    )
    assert "named_collection_control>1" in node.exec_in_container(
        ["bash", "-c", "cat /etc/clickhouse-server/users.d/users.xml"]
    )
    node.restart_clickhouse()
    assert (
        node.query(
            "select collection['key1'] from system.named_collections where name = 'collection1'"
        ).strip()
        == "value1"
    )

    assert (
        node.query(
            "select collection['key1'] from system.named_collections where name = 'collection1'",
            settings={"format_display_secrets_in_show_and_select": 0}
        ).strip()
        == "[HIDDEN]"
    )

    replace_in_server_config(
        node, "display_secrets_in_show_and_select>1", "display_secrets_in_show_and_select>0"
    )
    assert "display_secrets_in_show_and_select>0" in node.exec_in_container(
        ["bash", "-c", "cat /etc/clickhouse-server/config.d/named_collections.xml"]
    )
    node.restart_clickhouse()
    assert (
        node.query(
            "select collection['key1'] from system.named_collections where name = 'collection1'"
        ).strip()
        == "[HIDDEN]"
    )

    replace_in_server_config(
        node, "display_secrets_in_show_and_select>0", "display_secrets_in_show_and_select>1"
    )
    assert "display_secrets_in_show_and_select>1" in node.exec_in_container(
        ["bash", "-c", "cat /etc/clickhouse-server/config.d/named_collections.xml"]
    )

    replace_in_users_config(
        node, "show_named_collections_secrets>1", "show_named_collections_secrets>0"
    )
    assert "show_named_collections_secrets>0" in node.exec_in_container(
        ["bash", "-c", "cat /etc/clickhouse-server/users.d/users.xml"]
    )
    node.restart_clickhouse()
    assert (
        node.query(
            "select collection['key1'] from system.named_collections where name = 'collection1'"
        ).strip()
        == "[HIDDEN]"
    )
    replace_in_users_config(
        node, "show_named_collections_secrets>0", "show_named_collections_secrets>1"
    )
    assert "show_named_collections_secrets>1" in node.exec_in_container(
        ["bash", "-c", "cat /etc/clickhouse-server/users.d/users.xml"]
    )
    node.restart_clickhouse()
    assert (
        node.query(
            "select collection['key1'] from system.named_collections where name = 'collection1'"
        ).strip()
        == "value1"
    )


def test_granular_access_show_query(cluster):
    node = cluster.instances["node"]
    assert (
        "GRANT ALL ON *.* TO default WITH GRANT OPTION"
        == node.query("SHOW GRANTS FOR default").strip()
    )  # includes named collections control
    assert 1 == int(node.query("SELECT count() FROM system.named_collections"))
    assert (
        "collection1" == node.query("SELECT name FROM system.named_collections").strip()
    )

    node.query("DROP USER IF EXISTS kek")
    node.query("CREATE USER kek")
    node.query("GRANT select ON *.* TO kek")
    assert 0 == int(
        node.query("SELECT count() FROM system.named_collections", user="kek")
    )

    node.query("GRANT show named collections ON collection1 TO kek")
    assert 1 == int(
        node.query("SELECT count() FROM system.named_collections", user="kek")
    )
    assert (
        "collection1"
        == node.query("SELECT name FROM system.named_collections", user="kek").strip()
    )

    node.query("CREATE NAMED COLLECTION collection2 AS key1=1, key2='value2'")
    assert 2 == int(node.query("SELECT count() FROM system.named_collections"))
    assert (
        "collection1\ncollection2"
        == node.query("select name from system.named_collections").strip()
    )

    assert 1 == int(
        node.query("SELECT count() FROM system.named_collections", user="kek")
    )
    assert (
        "collection1"
        == node.query("select name from system.named_collections", user="kek").strip()
    )

    node.query("GRANT show named collections ON collection2 TO kek")
    assert 2 == int(
        node.query("SELECT count() FROM system.named_collections", user="kek")
    )
    assert (
        "collection1\ncollection2"
        == node.query("select name from system.named_collections", user="kek").strip()
    )
    node.restart_clickhouse()
    assert (
        "collection1\ncollection2"
        == node.query("select name from system.named_collections", user="kek").strip()
    )

    # check:
    # GRANT show named collections ON *
    # REVOKE show named collections ON collection

    node.query("DROP USER IF EXISTS koko")
    node.query("CREATE USER koko")
    node.query("GRANT select ON *.* TO koko")
    assert 0 == int(
        node.query("SELECT count() FROM system.named_collections", user="koko")
    )
    assert "GRANT SELECT ON *.* TO koko" == node.query("SHOW GRANTS FOR koko;").strip()
    node.query("GRANT show named collections ON * TO koko")
    assert (
        "GRANT SELECT ON *.* TO koko\nGRANT SHOW NAMED COLLECTIONS ON * TO koko"
        == node.query("SHOW GRANTS FOR koko;").strip()
    )
    assert (
        "collection1\ncollection2"
        == node.query("select name from system.named_collections", user="koko").strip()
    )
    node.restart_clickhouse()
    assert (
        "GRANT SELECT ON *.* TO koko\nGRANT SHOW NAMED COLLECTIONS ON * TO koko"
        == node.query("SHOW GRANTS FOR koko;").strip()
    )
    assert (
        "collection1\ncollection2"
        == node.query("select name from system.named_collections", user="koko").strip()
    )

    node.query("REVOKE show named collections ON collection1 FROM koko;")
    assert (
        "GRANT SELECT ON *.* TO koko\nGRANT SHOW NAMED COLLECTIONS ON * TO koko\nREVOKE SHOW NAMED COLLECTIONS ON collection1 FROM koko"
        == node.query("SHOW GRANTS FOR koko;").strip()
    )
    assert (
        "collection2"
        == node.query("select name from system.named_collections", user="koko").strip()
    )
    node.restart_clickhouse()
    assert (
        "GRANT SELECT ON *.* TO koko\nGRANT SHOW NAMED COLLECTIONS ON * TO koko\nREVOKE SHOW NAMED COLLECTIONS ON collection1 FROM koko"
        == node.query("SHOW GRANTS FOR koko;").strip()
    )
    assert (
        "collection2"
        == node.query("select name from system.named_collections", user="koko").strip()
    )
    node.query("REVOKE show named collections ON collection2 FROM koko;")
    assert (
        "" == node.query("select * from system.named_collections", user="koko").strip()
    )
    assert (
        "GRANT SELECT ON *.* TO koko\nGRANT SHOW NAMED COLLECTIONS ON * TO koko\nREVOKE SHOW NAMED COLLECTIONS ON collection1 FROM koko\nREVOKE SHOW NAMED COLLECTIONS ON collection2 FROM koko"
        == node.query("SHOW GRANTS FOR koko;").strip()
    )

    # check:
    # GRANT show named collections ON collection
    # REVOKE show named collections ON *

    node.query("GRANT show named collections ON collection2 TO koko")
    assert (
        "GRANT SELECT ON *.* TO koko\nGRANT SHOW NAMED COLLECTIONS ON * TO koko\nREVOKE SHOW NAMED COLLECTIONS ON collection1 FROM koko"
        == node.query("SHOW GRANTS FOR koko;").strip()
    )
    assert (
        "collection2"
        == node.query("select name from system.named_collections", user="koko").strip()
    )
    node.query("REVOKE show named collections ON * FROM koko;")
    assert "GRANT SELECT ON *.* TO koko" == node.query("SHOW GRANTS FOR koko;").strip()
    assert (
        "" == node.query("select * from system.named_collections", user="koko").strip()
    )

    node.query("DROP NAMED COLLECTION collection2")


def test_show_grants(cluster):
    node = cluster.instances["node"]
    node.query("DROP USER IF EXISTS koko")
    node.query("CREATE USER koko")
    node.query("GRANT CREATE NAMED COLLECTION ON name1 TO koko")
    node.query("GRANT select ON name1.* TO koko")
    assert (
        "GRANT SELECT ON name1.* TO koko\nGRANT CREATE NAMED COLLECTION ON name1 TO koko"
        == node.query("SHOW GRANTS FOR koko;").strip()
    )

    node.query("DROP USER IF EXISTS koko")
    node.query("CREATE USER koko")
    node.query("GRANT CREATE NAMED COLLECTION ON name1 TO koko")
    node.query("GRANT select ON name1 TO koko")
    assert (
        "GRANT SELECT ON default.name1 TO koko\nGRANT CREATE NAMED COLLECTION ON name1 TO koko"
        == node.query("SHOW GRANTS FOR koko;").strip()
    )

    node.query("DROP USER IF EXISTS koko")
    node.query("CREATE USER koko")
    node.query("GRANT select ON name1 TO koko")
    node.query("GRANT CREATE NAMED COLLECTION ON name1 TO koko")
    assert (
        "GRANT SELECT ON default.name1 TO koko\nGRANT CREATE NAMED COLLECTION ON name1 TO koko"
        == node.query("SHOW GRANTS FOR koko;").strip()
    )

    node.query("DROP USER IF EXISTS koko")
    node.query("CREATE USER koko")
    node.query("GRANT select ON *.* TO koko")
    node.query("GRANT CREATE NAMED COLLECTION ON * TO koko")
    assert (
        "GRANT SELECT ON *.* TO koko\nGRANT CREATE NAMED COLLECTION ON * TO koko"
        == node.query("SHOW GRANTS FOR koko;").strip()
    )

    node.query("DROP USER IF EXISTS koko")
    node.query("CREATE USER koko")
    node.query("GRANT CREATE NAMED COLLECTION ON * TO koko")
    node.query("GRANT select ON *.* TO koko")
    assert (
        "GRANT SELECT ON *.* TO koko\nGRANT CREATE NAMED COLLECTION ON * TO koko"
        == node.query("SHOW GRANTS FOR koko;").strip()
    )

    node.query("DROP USER IF EXISTS koko")
    node.query("CREATE USER koko")
    node.query("GRANT CREATE NAMED COLLECTION ON * TO koko")
    node.query("GRANT select ON * TO koko")
    assert (
        "GRANT CREATE NAMED COLLECTION ON * TO koko\nGRANT SELECT ON default.* TO koko"
        == node.query("SHOW GRANTS FOR koko;").strip()
    )

    node.query("DROP USER IF EXISTS koko")
    node.query("CREATE USER koko")
    node.query("GRANT select ON * TO koko")
    node.query("GRANT CREATE NAMED COLLECTION ON * TO koko")
    assert (
        "GRANT CREATE NAMED COLLECTION ON * TO koko\nGRANT SELECT ON default.* TO koko"
        == node.query("SHOW GRANTS FOR koko;").strip()
    )


def test_granular_access_create_alter_drop_query(cluster):
    node = cluster.instances["node"]
    node.query("DROP USER IF EXISTS kek")
    node.query("CREATE USER kek")
    node.query("GRANT select ON *.* TO kek")
    assert 0 == int(
        node.query("SELECT count() FROM system.named_collections", user="kek")
    )

    assert (
        "DB::Exception: kek: Not enough privileges. To execute this query, it's necessary to have the grant CREATE NAMED COLLECTION"
        in node.query_and_get_error(
            "CREATE NAMED COLLECTION collection2 AS key1=1, key2='value2'", user="kek"
        )
    )
    node.query("GRANT create named collection ON collection2 TO kek")
    node.query(
        "CREATE NAMED COLLECTION collection2 AS key1=1, key2='value2'", user="kek"
    )
    assert 0 == int(
        node.query("select count() from system.named_collections", user="kek")
    )

    node.query("GRANT show named collections ON collection2 TO kek")
    assert (
        "collection2"
        == node.query("select name from system.named_collections", user="kek").strip()
    )
    assert (
        "1"
        == node.query(
            "select collection['key1'] from system.named_collections where name = 'collection2'"
        ).strip()
    )

    assert (
        "DB::Exception: kek: Not enough privileges. To execute this query, it's necessary to have the grant ALTER NAMED COLLECTION"
        in node.query_and_get_error(
            "ALTER NAMED COLLECTION collection2 SET key1=2", user="kek"
        )
    )
    node.query("GRANT alter named collection ON collection2 TO kek")
    node.query("ALTER NAMED COLLECTION collection2 SET key1=2", user="kek")
    assert (
        "2"
        == node.query(
            "select collection['key1'] from system.named_collections where name = 'collection2'"
        ).strip()
    )
    node.query("REVOKE alter named collection ON collection2 FROM kek")
    assert (
        "DB::Exception: kek: Not enough privileges. To execute this query, it's necessary to have the grant ALTER NAMED COLLECTION"
        in node.query_and_get_error(
            "ALTER NAMED COLLECTION collection2 SET key1=3", user="kek"
        )
    )

    assert (
        "DB::Exception: kek: Not enough privileges. To execute this query, it's necessary to have the grant DROP NAMED COLLECTION"
        in node.query_and_get_error("DROP NAMED COLLECTION collection2", user="kek")
    )
    node.query("GRANT drop named collection ON collection2 TO kek")
    node.query("DROP NAMED COLLECTION collection2", user="kek")
    assert 0 == int(
        node.query("select count() from system.named_collections", user="kek")
    )


def test_config_reload(cluster):
    node = cluster.instances["node"]
    assert (
        "collection1" == node.query("select name from system.named_collections").strip()
    )
    assert (
        "['key1']"
        == node.query(
            "select mapKeys(collection) from system.named_collections where name = 'collection1'"
        ).strip()
    )
    assert (
        "value1"
        == node.query(
            "select collection['key1'] from system.named_collections where name = 'collection1'"
        ).strip()
    )

    replace_in_server_config(node, "value1", "value2")
    node.query("SYSTEM RELOAD CONFIG")

    assert (
        "['key1']"
        == node.query(
            "select mapKeys(collection) from system.named_collections where name = 'collection1'"
        ).strip()
    )
    assert (
        "value2"
        == node.query(
            "select collection['key1'] from system.named_collections where name = 'collection1'"
        ).strip()
    )

    replace_in_server_config(node, "value2", "value1")
    node.query("SYSTEM RELOAD CONFIG")

    assert (
        "value1"
        == node.query(
            "select collection['key1'] from system.named_collections where name = 'collection1'"
        ).strip()
    )


def test_storage_type_does_not_change_on_config_reload(cluster):
    node = cluster.instances["node"]

    def get_storage_type_state(instance):
        return instance.query(
            """
            SELECT name, value, default, changed, type, changeable_without_restart,
                getServerSetting('named_collections_storage_type')
            FROM system.server_settings
            WHERE name = 'named_collections_storage.type'
            """
        ).strip()

    assert (
        "named_collections_storage.type\tlocal\tlocal\t0\tString\tNo\tlocal"
        == get_storage_type_state(node)
    )
    assert (
        "named_collections_storage.type\tzookeeper\tlocal\t1\tString\tNo\tzookeeper"
        == get_storage_type_state(cluster.instances["node_with_keeper"])
    )

    config = """
<clickhouse>
  <named_collections_storage>
    <type>keeper</type>
    <path>/named_collections_reload_test</path>
  </named_collections_storage>
</clickhouse>
"""

    with node.with_replace_config(
        "/etc/clickhouse-server/config.d/named_collections.xml",
        config,
        reload_before=True,
        reload_after=True,
    ):
        assert (
            "named_collections_storage.type\tlocal\tlocal\t1\tString\tNo\tlocal"
            == get_storage_type_state(node)
        )

        node.query("CREATE NAMED COLLECTION storage_type_reload_test AS value = 1")
        assert "1" == node.query(
            """
            SELECT collection['value']
            FROM system.named_collections
            WHERE name = 'storage_type_reload_test'
            """
        ).strip()
        node.query("DROP NAMED COLLECTION storage_type_reload_test")


@pytest.mark.parametrize("with_keeper", [False, True])
def test_sql_commands(cluster, with_keeper):
    zk = None
    node = None
    if with_keeper:
        node = cluster.instances["node_with_keeper"]
        zk = cluster.get_kazoo_client("zoo1")
    else:
        node = cluster.instances["node"]

    assert "1" == node.query("select count() from system.named_collections").strip()

    query_id = f"query_{uuid.uuid4()}"
    node.query(
        "CREATE NAMED COLLECTION collection2 AS key1=1, key2='value2'",
        query_id=query_id,
    )

    node.query("SYSTEM FLUSH LOGS")
    assert 0 == int(
        node.query(
            f"SELECT count() FROM system.text_log WHERE message ILIKE '%value2%' and query_id = '{query_id}'"
        )
    )
    assert 1 == int(
        node.query(
            f"SELECT count() FROM system.text_log WHERE message ILIKE '%CREATE NAMED COLLECTION collection2 AS key1 = \\'[HIDDEN]\\', key2 = \\'[HIDDEN]\\' (stage: Complete)%' and query_id = '{query_id}'"
        )
    )
    assert "key1 = \\'[HIDDEN]\\', key2 = \\'[HIDDEN]\\'" in node.query(f"SELECT query FROM system.query_log WHERE query_id = '{query_id}'")

    def check_created():
        assert (
            "collection1\ncollection2"
            == node.query("select name from system.named_collections").strip()
        )

        assert (
            "['key1','key2']"
            == node.query(
                "select mapKeys(collection) from system.named_collections where name = 'collection2'"
            ).strip()
        )

        assert (
            "1"
            == node.query(
                "select collection['key1'] from system.named_collections where name = 'collection2'"
            ).strip()
        )

        assert (
            "value2"
            == node.query(
                "select collection['key2'] from system.named_collections where name = 'collection2'"
            ).strip()
        )
        if zk is not None:
            zk.sync(ZK_PATH)
            children = zk.get_children(ZK_PATH)
            assert 1 == len(children)
            assert "collection2.sql" in children
            assert (
                b"CREATE NAMED COLLECTION collection2 AS key1 = 1, key2 = 'value2'"
                in zk.get(ZK_PATH + "/collection2.sql")[0]
            )

    check_created()
    node.restart_clickhouse()
    check_created()

    query_id = f"query_{uuid.uuid4()}"
    node.query(
        "ALTER NAMED COLLECTION collection2 SET key1=4, key3='value3'",
        query_id=query_id,
    )

    node.query("SYSTEM FLUSH LOGS")
    assert 0 == int(
        node.query(
            f"SELECT count() FROM system.text_log WHERE message ILIKE '%value3%' and query_id = '{query_id}'"
        )
    )
    assert 1 == int(
        node.query(
            f"SELECT count() FROM system.text_log WHERE message ILIKE '%ALTER NAMED COLLECTION collection2 SET key1 = \\'[HIDDEN]\\', key3 = \\'[HIDDEN]\\' (stage: Complete)%' and query_id = '{query_id}'"
        )
    )

    def check_altered():
        assert (
            "['key1','key2','key3']"
            == node.query(
                "select mapKeys(collection) from system.named_collections where name = 'collection2'"
            ).strip()
        )

        assert (
            "4"
            == node.query(
                "select collection['key1'] from system.named_collections where name = 'collection2'"
            ).strip()
        )

        assert (
            "value3"
            == node.query(
                "select collection['key3'] from system.named_collections where name = 'collection2'"
            ).strip()
        )

        if zk is not None:
            zk.sync(ZK_PATH)
            children = zk.get_children(ZK_PATH)
            assert 1 == len(children)
            assert "collection2.sql" in children
            assert (
                b"CREATE NAMED COLLECTION collection2 AS key1 = 4, key2 = 'value2', key3 = 'value3'"
                in zk.get(ZK_PATH + "/collection2.sql")[0]
            )

    check_altered()
    node.restart_clickhouse()
    check_altered()

    node.query("ALTER NAMED COLLECTION collection2 DELETE key2")

    def check_deleted():
        assert (
            "['key1','key3']"
            == node.query(
                "select mapKeys(collection) from system.named_collections where name = 'collection2'"
            ).strip()
        )

        if zk is not None:
            zk.sync(ZK_PATH)
            children = zk.get_children(ZK_PATH)
            assert 1 == len(children)
            assert "collection2.sql" in children
            assert (
                b"CREATE NAMED COLLECTION collection2 AS key1 = 4, key3 = 'value3'"
                in zk.get(ZK_PATH + "/collection2.sql")[0]
            )

    check_deleted()
    node.restart_clickhouse()
    check_deleted()

    query_id = f"query_{uuid.uuid4()}"
    node.query(
        "ALTER NAMED COLLECTION collection2 SET key3=3, key4='value4' DELETE key1",
        query_id=query_id,
    )
    time.sleep(2)

    node.query("SYSTEM FLUSH LOGS")
    assert 0 == int(
        node.query(
            f"SELECT count() FROM system.text_log WHERE message ILIKE '%value3%' and query_id = '{query_id}'"
        )
    )
    assert 1 == int(
        node.query(
            f"SELECT count() FROM system.text_log WHERE message ILIKE '%ALTER NAMED COLLECTION collection2 SET key3 = \\'[HIDDEN]\\', key4 = \\'[HIDDEN]\\' DELETE key1 (stage: Complete)%' and query_id = '{query_id}'"
        )
    )
    assert "key3 = \\'[HIDDEN]\\', key4 = \\'[HIDDEN]\\'" in node.query(f"SELECT query FROM system.query_log WHERE query_id = '{query_id}'")

    def check_altered_and_deleted():
        assert (
            "['key3','key4']"
            == node.query(
                "select mapKeys(collection) from system.named_collections where name = 'collection2'"
            ).strip()
        )

        assert (
            "3"
            == node.query(
                "select collection['key3'] from system.named_collections where name = 'collection2'"
            ).strip()
        )

        assert (
            "value4"
            == node.query(
                "select collection['key4'] from system.named_collections where name = 'collection2'"
            ).strip()
        )

        if zk is not None:
            zk.sync(ZK_PATH)
            children = zk.get_children(ZK_PATH)
            assert 1 == len(children)
            assert "collection2.sql" in children
            assert (
                b"CREATE NAMED COLLECTION collection2 AS key3 = 3, key4 = 'value4'"
                in zk.get(ZK_PATH + "/collection2.sql")[0]
            )

    check_altered_and_deleted()
    node.restart_clickhouse()
    check_altered_and_deleted()

    node.query("DROP NAMED COLLECTION collection2")

    def check_dropped():
        assert "1" == node.query("select count() from system.named_collections").strip()
        assert (
            "collection1"
            == node.query("select name from system.named_collections").strip()
        )
        if zk is not None:
            zk.sync(ZK_PATH)
            children = zk.get_children(ZK_PATH)
            assert 0 == len(children)

    check_dropped()
    node.restart_clickhouse()
    check_dropped()


@pytest.mark.parametrize("with_keeper", [False, True])
def test_create_or_replace(cluster, with_keeper):
    zk = None
    if with_keeper:
        node = cluster.instances["node_with_keeper"]
        zk = cluster.get_kazoo_client("zoo1")
    else:
        node = cluster.instances["node"]

    def get_create_query():
        return node.query("select create_query from system.named_collections where name = 'col'").strip()

    def get_zk_payload():
        zk.sync(ZK_PATH)
        return zk.get(ZK_PATH + "/col.sql")[0]

    node.query("CREATE OR REPLACE NAMED COLLECTION col AS key1=1, key2='value2' OVERRIDABLE")

    assert "CREATE NAMED COLLECTION col AS key1 = 1, key2 = \\'value2\\' OVERRIDABLE" == get_create_query()
    if with_keeper:
        assert b"CREATE NAMED COLLECTION col AS key1 = 1, key2 = 'value2' OVERRIDABLE" in get_zk_payload()

    assert "already exists" in node.query_and_get_error("CREATE NAMED COLLECTION col AS key1=1")

    node.query("CREATE OR REPLACE NAMED COLLECTION col AS key1=4, key3='value3' NOT OVERRIDABLE")

    def check_replaced():
        assert (
            "['key1','key3']"
            == node.query(
                "select mapKeys(collection) from system.named_collections where name = 'col'"
            ).strip()
        )
        assert (
            "4"
            == node.query(
                "select collection['key1'] from system.named_collections where name = 'col'"
            ).strip()
        )
        assert (
            "CREATE NAMED COLLECTION col AS key1 = 4, key3 = \\'value3\\' NOT OVERRIDABLE"
            == get_create_query()
        )
        if zk is not None:
            assert (
                b"CREATE NAMED COLLECTION col AS key1 = 4, key3 = 'value3' NOT OVERRIDABLE"
                in get_zk_payload()
            )

    check_replaced()
    node.restart_clickhouse()
    check_replaced()

    node.query("CREATE OR REPLACE NAMED COLLECTION col AS key3='value3'")
    assert "CREATE NAMED COLLECTION col AS key3 = \\'value3\\'" == get_create_query()

    assert "immutable" in node.query_and_get_error("CREATE OR REPLACE NAMED COLLECTION collection1 AS key1=1")
    if zk is not None:
        zk.sync(ZK_PATH)
        assert "collection1.sql" not in zk.get_children(ZK_PATH)

    if not with_keeper:
        node.query("DROP USER IF EXISTS user_or_replace")
        node.query("CREATE USER user_or_replace")
        node.query("GRANT create named collection ON col TO user_or_replace")
        assert (
            "necessary to have the grant DROP NAMED COLLECTION"
            in node.query_and_get_error(
                "CREATE OR REPLACE NAMED COLLECTION col AS key1=1", user="user_or_replace"
            )
        )
        node.query("GRANT drop named collection ON col TO user_or_replace")
        node.query(
            "CREATE OR REPLACE NAMED COLLECTION col AS key1=1", user="user_or_replace"
        )
        node.query("DROP USER user_or_replace")

    node.query("DROP NAMED COLLECTION col")
    assert "0" == node.query("select count() from system.named_collections where name = 'col'").strip()

    if with_keeper:
        node2 = cluster.instances["node_with_keeper_2"]
        while node2.query("select count() from system.named_collections where name = 'col'").strip() != "0":
            time.sleep(0.5)


def test_keeper_storage(cluster):
    node1 = cluster.instances["node_with_keeper"]
    node2 = cluster.instances["node_with_keeper_2"]
    zk = cluster.get_kazoo_client("zoo1")

    assert "1" == node1.query("select count() from system.named_collections").strip()
    assert "1" == node2.query("select count() from system.named_collections").strip()

    node1.query("CREATE NAMED COLLECTION collection2 AS key1=1, key2='value2'")

    def check_created(node):
        assert (
            "collection1\ncollection2"
            == node.query("select name from system.named_collections").strip()
        )

        assert (
            "['key1','key2']"
            == node.query(
                "select mapKeys(collection) from system.named_collections where name = 'collection2'"
            ).strip()
        )

        assert (
            "1"
            == node.query(
                "select collection['key1'] from system.named_collections where name = 'collection2'"
            ).strip()
        )

        assert (
            "value2"
            == node.query(
                "select collection['key2'] from system.named_collections where name = 'collection2'"
            ).strip()
        )

        zk.sync(ZK_PATH)
        children = zk.get_children(ZK_PATH)
        assert 1 == len(children)
        assert "collection2.sql" in children
        assert (
            b"CREATE NAMED COLLECTION collection2 AS key1 = 1, key2 = 'value2'"
            in zk.get(ZK_PATH + "/collection2.sql")[0]
        )

    check_created(node1)
    check_created(node2)

    node1.restart_clickhouse()
    node2.restart_clickhouse()

    check_created(node1)
    check_created(node2)

    node2.query("ALTER NAMED COLLECTION collection2 SET key1=4, key3='value3'")

    time.sleep(5)

    def check_altered(node):
        assert (
            "['key1','key2','key3']"
            == node.query(
                "select mapKeys(collection) from system.named_collections where name = 'collection2'"
            ).strip()
        )

        assert (
            "4"
            == node.query(
                "select collection['key1'] from system.named_collections where name = 'collection2'"
            ).strip()
        )

        assert (
            "value3"
            == node.query(
                "select collection['key3'] from system.named_collections where name = 'collection2'"
            ).strip()
        )

        if zk is not None:
            zk.sync(ZK_PATH)
            children = zk.get_children(ZK_PATH)
            assert 1 == len(children)
            assert "collection2.sql" in children
            assert (
                b"CREATE NAMED COLLECTION collection2 AS key1 = 4, key2 = 'value2', key3 = 'value3'"
                in zk.get(ZK_PATH + "/collection2.sql")[0]
            )

    check_altered(node2)
    check_altered(node1)

    node1.restart_clickhouse()
    node2.restart_clickhouse()

    check_altered(node1)
    check_altered(node2)

    node1.query("DROP NAMED COLLECTION collection2")

    time.sleep(5)

    def check_dropped(node):
        assert "1" == node.query("select count() from system.named_collections").strip()
        assert (
            "collection1"
            == node.query("select name from system.named_collections").strip()
        )
        if zk is not None:
            zk.sync(ZK_PATH)
            children = zk.get_children(ZK_PATH)
            assert 0 == len(children)

    check_dropped(node1)
    check_dropped(node2)

    node1.restart_clickhouse()
    node2.restart_clickhouse()

    check_dropped(node1)
    check_dropped(node2)


@pytest.mark.parametrize(
    "ignore, expected_raise",
    [(True, does_not_raise()), (False, pytest.raises(QueryRuntimeException))],
)
def test_keeper_storage_remove_on_cluster(cluster, ignore, expected_raise):
    node = cluster.instances["node_with_keeper"]

    replace_in_users_config(
        node,
        "ignore_on_cluster_for_replicated_named_collections_queries>.",
        f"ignore_on_cluster_for_replicated_named_collections_queries>{int(ignore)}",
    )
    node.query("SYSTEM RELOAD CONFIG")

    with expected_raise:
        node.query(
            "DROP NAMED COLLECTION IF EXISTS test_nc ON CLUSTER `replicated_nc_nodes_cluster`"
        )
        node.query(
            "CREATE NAMED COLLECTION test_nc ON CLUSTER `replicated_nc_nodes_cluster` AS key1=1, key2=2 OVERRIDABLE"
        )
        node.query(
            "ALTER NAMED COLLECTION  test_nc ON CLUSTER `replicated_nc_nodes_cluster` SET key2=3"
        )
        node.query(
            "DROP NAMED COLLECTION test_nc ON CLUSTER `replicated_nc_nodes_cluster`"
        )
    node.query("DROP NAMED COLLECTION IF EXISTS test_nc")


@pytest.mark.parametrize(
    "instance_name",
    [("node"), ("node_with_keeper")],
)
def test_name_escaping(cluster, instance_name):
    node = cluster.instances[instance_name]

    node.query("DROP NAMED COLLECTION IF EXISTS `test_!strange/symbols!`;")
    node.query("CREATE NAMED COLLECTION `test_!strange/symbols!` AS key1=1, key2=2")
    node.restart_clickhouse()

    node.query("DROP NAMED COLLECTION `test_!strange/symbols!`")


@pytest.mark.parametrize(
    "instance_name, show_secrets",
    [("node", True), ("node_only_named_collection_control", False)],
)
def test_system_named_collection(cluster, instance_name, show_secrets):
    node = cluster.instances[instance_name]

    def validate_named_collection(collection_name, source, key_value):
        assert (
            node.query(
                f"SELECT name FROM system.named_collections WHERE name='{collection_name}'"
            )
            == f"{collection_name}\n"
        )
        assert (
            node.query(
                f"SELECT collection['key1'] FROM system.named_collections WHERE name='{collection_name}'"
            )
            == f"{f'{key_value}' if show_secrets else '[HIDDEN]'}\n"
        )
        assert (
            node.query(
                f"SELECT source FROM system.named_collections WHERE name='{collection_name}'"
            )
            == f"{source}\n"
        )
        if source == "CONFIG":
            assert (
                node.query(
                    f"SELECT create_query FROM system.named_collections WHERE name='{collection_name}'"
                )
                == "\n"
            )
        else:
            hidden_str = "\\'[HIDDEN]\\'"
            assert (
                node.query(
                    f"SELECT create_query FROM system.named_collections WHERE name='{collection_name}'"
                )
                == f"CREATE NAMED COLLECTION collection2 AS key1 = {f'{key_value}' if show_secrets else hidden_str} OVERRIDABLE\n"
            )

    validate_named_collection("collection1", "CONFIG", "value1")

    node.query("CREATE NAMED COLLECTION collection2 AS key1=1 OVERRIDABLE")
    validate_named_collection("collection2", "SQL", "1")
    node.query("ALTER NAMED COLLECTION collection2 SET key1 = 30")
    validate_named_collection("collection2", "SQL", "30")

    node.query("DROP NAMED COLLECTION collection2")


def test_concurrent_create_drop_race_condition(cluster):
    """
    Test for race condition when collections are deleted between list and read operations.

    The background update thread in NamedCollectionFactory calls `getAll` which first
    lists all collections, then reads each one. If a collection is deleted between
    these operations (by another node or concurrent query), it should not cause an
    exception.

    This test rapidly creates and drops collections concurrently to trigger this race.
    The test passes if no "Logical error" occurs (which would indicate chassert failure).
    """
    node1 = cluster.instances["node_with_keeper"]
    node2 = cluster.instances["node_with_keeper_2"]

    num_iterations = 15
    stop_flag = threading.Event()

    def create_collections(node, prefix, count):
        for i in range(count):
            if stop_flag.is_set():
                break
            try:
                coll_name = f"{prefix}_{i}_{random.randint(0, 10000)}"
                node.query(f"CREATE NAMED COLLECTION IF NOT EXISTS {coll_name} AS key='value'")
            except Exception:
                pass  # Ignore errors during concurrent operations

    def drop_collections(node, prefix, count):
        for i in range(count):
            if stop_flag.is_set():
                break
            try:
                # Try to drop collections that might or might not exist
                collections = node.query(
                    f"SELECT name FROM system.named_collections WHERE name LIKE '{prefix}%'"
                ).strip().split('\n')
                for coll in collections:
                    if coll:
                        node.query(f"DROP NAMED COLLECTION IF EXISTS {coll}")
            except Exception:
                pass  # Ignore errors during concurrent operations

    try:
        # Run multiple iterations to increase chance of hitting the race
        for iteration in range(3):
            prefix = f"race_test_{iteration}"
            threads = []

            # Create threads that create collections on both nodes
            for node in [node1, node2]:
                t = threading.Thread(target=create_collections, args=(node, prefix, num_iterations))
                threads.append(t)

            # Create threads that drop collections on both nodes
            for node in [node1, node2]:
                t = threading.Thread(target=drop_collections, args=(node, prefix, num_iterations))
                threads.append(t)

            # Start all threads
            for t in threads:
                t.start()

            # Wait for all threads to complete
            for t in threads:
                t.join(timeout=60)

            # Small delay between iterations
            time.sleep(0.1)

        # Verify both nodes are still healthy by running a simple query
        for node in [node1, node2]:
            result = node.query("SELECT 1").strip()
            assert result == "1", "Node health check failed"

        # Check for logical errors in server logs - this is the key assertion
        # A logical error would indicate the race condition caused an exception (chassert failure)
        for node, name in [(node1, "node_with_keeper"), (node2, "node_with_keeper_2")]:
            logs = node.grep_in_log("Logical error")
            assert not logs, f"{name}: Found logical error in logs: {logs[:500]}"

    finally:
        stop_flag.set()
        # Cleanup any remaining collections from this test
        for node in [node1, node2]:
            try:
                collections = node.query(
                    "SELECT name FROM system.named_collections WHERE name LIKE 'race_test_%'"
                ).strip().split('\n')
                for coll in collections:
                    if coll:
                        node.query(f"DROP NAMED COLLECTION IF EXISTS {coll}")
            except Exception:
                pass


def test_drop_while_used_by_lazily_loaded_table(cluster):
    """A table of a database with `lazy_load_tables = 1` is attached as a `StorageTableProxy` and its
    real storage is built only on the first access, so the engine arguments are not resolved at
    startup. The dependency on the named collection they name must be registered from the metadata
    anyway, otherwise `DROP NAMED COLLECTION` is allowed while the table still references it: the
    first access to the table then fails, and if the table is detached, the `ATTACH` replayed at the
    next start fails and the server does not start."""
    node = cluster.instances["node"]

    node.query("DROP DATABASE IF EXISTS lazy_db")
    node.query("DROP NAMED COLLECTION IF EXISTS lazy_collection")

    node.query("CREATE DATABASE lazy_db ENGINE = Atomic SETTINGS lazy_load_tables = 1")
    node.query(
        "CREATE NAMED COLLECTION lazy_collection AS url = 'http://localhost:8123', format = 'CSV'"
    )
    node.query("CREATE TABLE lazy_db.t (x UInt32) ENGINE = URL(lazy_collection)")
    # `Elasticsearch` resolves its arguments through named collections too, so its lazily loaded
    # table must hold the collection as well.
    node.query("DROP NAMED COLLECTION IF EXISTS lazy_es_collection")
    node.query(
        "CREATE NAMED COLLECTION lazy_es_collection AS url = 'http://localhost:9200', index = 'i'"
    )
    node.query(
        "CREATE TABLE lazy_db.es (doc JSON) ENGINE = Elasticsearch(lazy_es_collection)",
        settings={"enable_elasticsearch": 1},
    )

    # The restart forgets everything that was registered while the table was created, and brings the
    # table back as a proxy that was never accessed.
    node.restart_clickhouse()

    assert (
        node.query(
            "SELECT engine FROM system.tables WHERE database = 'lazy_db' AND name = 't'"
        ).strip()
        == "TableProxy"
    )

    assert "NAMED_COLLECTION_IS_USED" in node.query_and_get_error(
        "DROP NAMED COLLECTION lazy_collection"
    )
    assert (
        node.query(
            "SELECT engine FROM system.tables WHERE database = 'lazy_db' AND name = 'es'"
        ).strip()
        == "TableProxy"
    )
    assert "NAMED_COLLECTION_IS_USED" in node.query_and_get_error(
        "DROP NAMED COLLECTION lazy_es_collection"
    )
    node.query("DROP TABLE lazy_db.es")
    node.query("DROP NAMED COLLECTION lazy_es_collection")

    node.query("DETACH TABLE lazy_db.t")
    assert "NAMED_COLLECTION_IS_USED" in node.query_and_get_error(
        "DROP NAMED COLLECTION lazy_collection"
    )
    assert (
        node.query(
            "SELECT count() FROM system.named_collections WHERE name = 'lazy_collection'"
        ).strip()
        == "1"
    )

    # The collection is released once the metadata that references it is gone.
    node.query("ATTACH TABLE lazy_db.t")
    node.query("DROP TABLE lazy_db.t")
    node.query("DROP NAMED COLLECTION lazy_collection")
    assert (
        node.query(
            "SELECT count() FROM system.named_collections WHERE name = 'lazy_collection'"
        ).strip()
        == "0"
    )
    node.query("DROP DATABASE lazy_db")


def test_drop_not_used_by_lazily_loaded_distributed_table(cluster):
    """An identifier as the first engine argument references a named collection only for engines that
    resolve their arguments through named collections. For `Distributed` it is a cluster name, so a
    collection that happens to have the same name as the cluster must not be considered used by the
    table. A `Distributed` table is loaded eagerly even with `lazy_load_tables = 1`; the lazy path
    for the same cluster-name argument is covered by the `Remote` test below."""
    node = cluster.instances["node"]

    node.query("DROP DATABASE IF EXISTS lazy_dist_db")
    node.query("DROP NAMED COLLECTION IF EXISTS lazy_dist_cluster")

    node.query("CREATE DATABASE lazy_dist_db ENGINE = Atomic SETTINGS lazy_load_tables = 1")
    node.query(
        "CREATE TABLE lazy_dist_db.dist (dummy UInt8) ENGINE = Distributed(lazy_dist_cluster, system, one)"
    )
    node.query(
        "CREATE NAMED COLLECTION lazy_dist_cluster AS url = 'http://localhost:8123', format = 'CSV'"
    )

    node.restart_clickhouse()

    assert (
        node.query(
            "SELECT engine FROM system.tables WHERE database = 'lazy_dist_db' AND name = 'dist'"
        ).strip()
        == "Distributed"
    )

    # The table references the cluster `lazy_dist_cluster`, not the collection of the same name.
    node.query("DROP NAMED COLLECTION lazy_dist_cluster")
    node.query("DROP DATABASE lazy_dist_db")


def test_drop_collection_recreated_under_lazily_loaded_table(cluster):
    """The dependency of a lazily loaded table must be registered even if the collection its
    definition references does not exist at load time (for example, after a drop with
    `check_named_collection_dependencies = 0`): if the collection is recreated later, dropping it
    would break the table at its first access."""
    node = cluster.instances["node"]

    node.query("DROP DATABASE IF EXISTS lazy_recreate_db")
    node.query("DROP NAMED COLLECTION IF EXISTS lazy_recreated_collection")

    node.query(
        "CREATE DATABASE lazy_recreate_db ENGINE = Atomic SETTINGS lazy_load_tables = 1"
    )
    node.query(
        "CREATE NAMED COLLECTION lazy_recreated_collection AS url = 'http://localhost:8123', format = 'CSV'"
    )
    node.query(
        "CREATE TABLE lazy_recreate_db.t (x UInt32) ENGINE = URL(lazy_recreated_collection)"
    )

    # An unchecked drop removes the collection while the table still references it.
    node.query(
        "DROP NAMED COLLECTION lazy_recreated_collection",
        settings={"check_named_collection_dependencies": 0},
    )

    # The table is brought back as a proxy while the collection does not exist.
    node.restart_clickhouse()

    assert (
        node.query(
            "SELECT engine FROM system.tables WHERE database = 'lazy_recreate_db' AND name = 't'"
        ).strip()
        == "TableProxy"
    )

    node.query(
        "CREATE NAMED COLLECTION lazy_recreated_collection AS url = 'http://localhost:8123', format = 'CSV'"
    )
    assert "NAMED_COLLECTION_IS_USED" in node.query_and_get_error(
        "DROP NAMED COLLECTION lazy_recreated_collection"
    )

    # The collection is released once the table is gone.
    node.query("DROP TABLE lazy_recreate_db.t")
    node.query("DROP NAMED COLLECTION lazy_recreated_collection")
    node.query("DROP DATABASE lazy_recreate_db")


def test_drop_collection_recreated_under_table_failed_to_load(cluster):
    """The eager counterpart of `test_drop_collection_recreated_under_lazily_loaded_table`: a table
    whose load at startup fails because the collection it references does not exist is left out of
    the catalog without registering any dependency, while its metadata is loaded again at the next
    start. If the collection is recreated, dropping it must still be refused. The same holds for a
    table whose load job never runs because it is cancelled after the failure of a table it depends on."""
    node = cluster.instances["node"]

    node.query("DROP DATABASE IF EXISTS eager_recreate_db")
    node.query("DROP NAMED COLLECTION IF EXISTS eager_recreated_collection")
    node.query("DROP NAMED COLLECTION IF EXISTS eager_holder_collection")

    node.query(
        "CREATE DATABASE eager_recreate_db ENGINE = Atomic SETTINGS lazy_load_tables = 0"
    )
    node.query(
        "CREATE NAMED COLLECTION eager_recreated_collection AS url = 'http://localhost:8123', format = 'CSV'"
    )
    node.query(
        "CREATE NAMED COLLECTION eager_holder_collection AS url = 'http://localhost:8123', format = 'CSV'"
    )
    node.query(
        "CREATE TABLE eager_recreate_db.t (x UInt64, y UInt32) ENGINE = URL(eager_recreated_collection)"
    )
    # The dictionary reads from `t`, and the default expression of `holder` reads from the dictionary, so
    # `holder` is a loading dependent of `t` (through `d`). Subqueries are not allowed in `CHECK` constraints,
    # and an `IN (subquery)` does not create a loading dependency.
    node.query(
        "CREATE DICTIONARY eager_recreate_db.d (x UInt64, y UInt32) PRIMARY KEY x "
        "SOURCE(CLICKHOUSE(TABLE 't' DB 'eager_recreate_db')) LAYOUT(FLAT()) LIFETIME(0)"
    )
    node.query(
        "CREATE TABLE eager_recreate_db.holder (x UInt32, y UInt32 DEFAULT dictGetOrDefault('eager_recreate_db.d', 'y', toUInt64(x), 0)) "
        "ENGINE = URL(eager_holder_collection)"
    )

    # An unchecked drop removes the collection while the table still references it.
    node.query(
        "DROP NAMED COLLECTION eager_recreated_collection",
        settings={"check_named_collection_dependencies": 0},
    )

    # With `async_load_databases` (enabled in the config of `node`), the server starts, but the table fails to load, and the
    # load job of `holder` is cancelled.
    node.restart_clickhouse()

    assert "NAMED_COLLECTION_DOESNT_EXIST" in node.query_and_get_error(
        "SELECT count() FROM eager_recreate_db.t"
    )
    # Refused through the entry recorded from the metadata of `holder`, not through an active dependency:
    # an attached `holder` would have registered one, and the error would name it among the tables using
    # the collection.
    error = node.query_and_get_error("DROP NAMED COLLECTION eager_holder_collection")
    assert "NAMED_COLLECTION_IS_USED" in error
    assert "may still be used by detached tables" in error, error
    assert "holder" in error, error

    node.query(
        "CREATE NAMED COLLECTION eager_recreated_collection AS url = 'http://localhost:8123', format = 'CSV'"
    )
    assert "NAMED_COLLECTION_IS_USED" in node.query_and_get_error(
        "DROP NAMED COLLECTION eager_recreated_collection"
    )

    # The failed load is not retried before the next start, where the tables are loaded with the
    # recreated collection and keep holding the collections until they are dropped.
    node.restart_clickhouse()
    assert (
        node.query(
            "SELECT name, engine FROM system.tables WHERE database = 'eager_recreate_db' ORDER BY name"
        )
        == "d\tDictionary\nholder\tURL\nt\tURL\n"
    )
    assert "NAMED_COLLECTION_IS_USED" in node.query_and_get_error(
        "DROP NAMED COLLECTION eager_recreated_collection"
    )
    assert "NAMED_COLLECTION_IS_USED" in node.query_and_get_error(
        "DROP NAMED COLLECTION eager_holder_collection"
    )

    node.query("DROP DATABASE eager_recreate_db SYNC")
    node.query("DROP NAMED COLLECTION eager_recreated_collection")
    node.query("DROP NAMED COLLECTION eager_holder_collection")


def test_drop_not_used_by_lazily_loaded_remote_table(cluster):
    """Unlike `Distributed`, the `Remote` engine resolves its arguments through named collections, but
    an identifier first argument is still a valid positional argument for it — a cluster name — when
    no collection with that name exists. A collection created later with the same name as the cluster
    must not be considered used by the table when the dependency is reconstructed from the metadata at
    lazy load: for such engines the decision replicates the engine's own argument parsing, which takes
    the named-collection branch only for a `(collection, key = value, ...)` argument list."""
    node = cluster.instances["node"]

    node.query("DROP DATABASE IF EXISTS lazy_remote_db")
    node.query("DROP NAMED COLLECTION IF EXISTS lazy_dist_cluster")

    node.query(
        "CREATE DATABASE lazy_remote_db ENGINE = Atomic SETTINGS lazy_load_tables = 1"
    )
    node.query(
        "CREATE TABLE lazy_remote_db.r (dummy UInt8) ENGINE = Remote(lazy_dist_cluster, system, one)"
    )
    node.query(
        "CREATE NAMED COLLECTION lazy_dist_cluster AS url = 'http://localhost:8123', format = 'CSV'"
    )

    node.restart_clickhouse()

    assert (
        node.query(
            "SELECT engine FROM system.tables WHERE database = 'lazy_remote_db' AND name = 'r'"
        ).strip()
        == "TableProxy"
    )

    # The table references the cluster `lazy_dist_cluster`, not the collection of the same name.
    node.query("DROP NAMED COLLECTION lazy_dist_cluster")
    node.query("DROP DATABASE lazy_remote_db")


def test_drop_collection_recreated_under_lazily_loaded_remote_table(cluster):
    """A `key = value` second argument occurs only in the named-collection form of `Remote`: no
    positional signature accepts one there, so this shape is unambiguous even though the engine's
    first identifier generally is not. The dependency must therefore be registered from the shape
    alone, without looking at the collection namespace - otherwise a collection that is missing at
    load time (here, after a drop with `check_named_collection_dependencies = 0`) is never
    re-registered and can be dropped again once it is recreated."""
    node = cluster.instances["node"]

    node.query("DROP DATABASE IF EXISTS lazy_remote_recreate_db")
    node.query("DROP NAMED COLLECTION IF EXISTS lazy_remote_collection")

    node.query(
        "CREATE DATABASE lazy_remote_recreate_db ENGINE = Atomic SETTINGS lazy_load_tables = 1"
    )
    node.query(
        "CREATE NAMED COLLECTION lazy_remote_collection AS "
        "host = 'localhost', database = 'system', table = 'one'"
    )
    node.query(
        "CREATE TABLE lazy_remote_recreate_db.r (dummy UInt8) "
        "ENGINE = Remote(lazy_remote_collection, database = 'system')"
    )

    # An unchecked drop removes the collection while the table still references it.
    node.query(
        "DROP NAMED COLLECTION lazy_remote_collection",
        settings={"check_named_collection_dependencies": 0},
    )

    # The table is brought back as a proxy while the collection does not exist.
    node.restart_clickhouse()

    assert (
        node.query(
            "SELECT engine FROM system.tables WHERE database = 'lazy_remote_recreate_db' AND name = 'r'"
        ).strip()
        == "TableProxy"
    )

    node.query(
        "CREATE NAMED COLLECTION lazy_remote_collection AS "
        "host = 'localhost', database = 'system', table = 'one'"
    )
    assert "NAMED_COLLECTION_IS_USED" in node.query_and_get_error(
        "DROP NAMED COLLECTION lazy_remote_collection"
    )

    # The collection is released once the table is gone.
    node.query("DROP TABLE lazy_remote_recreate_db.r")
    node.query("DROP NAMED COLLECTION lazy_remote_collection")
    node.query("DROP DATABASE lazy_remote_recreate_db")


def test_drop_collection_recreated_under_lazily_loaded_bare_remote_table(cluster):
    """A single identifier (`Remote(x)`) is a collection reference exactly when a collection with that
    name exists at the moment the engine resolves the arguments. A lazy proxy resolves them only at
    its first access, so a collection that is missing at load time (here, after a drop with
    `check_named_collection_dependencies = 0`) and recreated before the first read is what the table
    will use. The dependency must therefore be registered regardless of whether the collection exists
    at load time. The same holds when the identifier is followed by functions, including a table
    function (`Remote(x, numbers(1))`): the resolver of a collection accepts them as ignored
    overrides, and it runs before the positional signatures are considered."""
    node = cluster.instances["node"]

    collections = {
        "r": "lazy_bare_remote_collection",
        "r_tf": "lazy_tf_remote_collection",
    }
    engines = {
        "r": "Remote(lazy_bare_remote_collection)",
        "r_tf": "Remote(lazy_tf_remote_collection, numbers(1))",
    }

    node.query("DROP DATABASE IF EXISTS lazy_bare_remote_db")
    for collection in collections.values():
        node.query(f"DROP NAMED COLLECTION IF EXISTS {collection}")

    node.query(
        "CREATE DATABASE lazy_bare_remote_db ENGINE = Atomic SETTINGS lazy_load_tables = 1"
    )
    for table, collection in collections.items():
        node.query(
            f"CREATE NAMED COLLECTION {collection} AS "
            "host = 'localhost', database = 'system', table = 'one'"
        )
        node.query(
            f"CREATE TABLE lazy_bare_remote_db.{table} (dummy UInt8) ENGINE = {engines[table]}"
        )

        # An unchecked drop removes the collection while the table still references it.
        node.query(
            f"DROP NAMED COLLECTION {collection}",
            settings={"check_named_collection_dependencies": 0},
        )

    # The tables are brought back as proxies while the collections do not exist.
    node.restart_clickhouse()

    for table, collection in collections.items():
        assert (
            node.query(
                f"SELECT engine FROM system.tables WHERE database = 'lazy_bare_remote_db' AND name = '{table}'"
            ).strip()
            == "TableProxy"
        )

        node.query(
            f"CREATE NAMED COLLECTION {collection} AS "
            "host = 'localhost', database = 'system', table = 'one'"
        )
        assert "NAMED_COLLECTION_IS_USED" in node.query_and_get_error(
            f"DROP NAMED COLLECTION {collection}"
        )

        # The first access resolves the definition through the recreated collection.
        assert node.query(f"SELECT dummy FROM lazy_bare_remote_db.{table}").strip() == "0"

        # The collection is released once the table is gone.
        node.query(f"DROP TABLE lazy_bare_remote_db.{table}")
        node.query(f"DROP NAMED COLLECTION {collection}")

    node.query("DROP DATABASE lazy_bare_remote_db")


def test_drop_while_used_by_lazily_loaded_table_function(cluster):
    """A table created with `CREATE TABLE ... AS f(...)` carries a table function instead of an engine
    in its stored definition, and a database with `lazy_load_tables = 1` deliberately does not attach
    it as a lazy proxy (`DatabaseOrdinary::shouldLazyLoad`): it is loaded eagerly as a
    `StorageTableFunctionProxy`, and that load registers the dependency on the named collection the
    function used via `ITableFunction::getUsedNamedCollectionName`. This pins that contract: the
    dependency survives a restart of such a database, `DROP NAMED COLLECTION` stays refused before the
    first access, and a detach after the restart moves the dependency to the detached list."""
    node = cluster.instances["node"]

    node.query("DROP DATABASE IF EXISTS lazy_tf_db")
    node.query("DROP NAMED COLLECTION IF EXISTS lazy_bigquery_collection")

    node.query(
        "CREATE DATABASE lazy_tf_db ENGINE = Atomic SETTINGS lazy_load_tables = 1"
    )
    node.query(
        "CREATE NAMED COLLECTION lazy_bigquery_collection AS "
        "project = 'p', dataset = 'd', table = 't', access_token = 'secret'"
    )
    # The explicit column list keeps the create local: the structure is not inferred, so no request
    # to the (nonexistent) BigQuery endpoint is made.
    node.query(
        "CREATE TABLE lazy_tf_db.t (x Int64) AS bigquery(lazy_bigquery_collection)"
    )

    # The restart forgets everything that was registered while the table was created. The table comes
    # back as a table-function proxy (not a lazy `TableProxy`), whose load re-registers the dependency.
    node.restart_clickhouse()

    assert (
        node.query(
            "SELECT engine FROM system.tables WHERE database = 'lazy_tf_db' AND name = 't'"
        ).strip()
        == "Proxy"
    )

    assert "NAMED_COLLECTION_IS_USED" in node.query_and_get_error(
        "DROP NAMED COLLECTION lazy_bigquery_collection"
    )

    # A detach after that restart moves the reconstructed dependency to the detached list.
    node.query("DETACH TABLE lazy_tf_db.t")
    assert "NAMED_COLLECTION_IS_USED" in node.query_and_get_error(
        "DROP NAMED COLLECTION lazy_bigquery_collection"
    )

    # The collection is released once the metadata that references it is gone.
    node.query("ATTACH TABLE lazy_tf_db.t")
    node.query("DROP TABLE lazy_tf_db.t")
    node.query("DROP NAMED COLLECTION lazy_bigquery_collection")
    node.query("DROP DATABASE lazy_tf_db")


def test_drop_while_used_by_url_table_function(cluster):
    """Every named-collection-backed table function records the resolved collection when creating a
    permanent table. This includes `url`, which does not share the `BigQueryConfiguration` path used
    by the table-function regression above."""
    node = cluster.instances["node"]

    node.query("DROP DATABASE IF EXISTS url_tf_db")
    node.query("DROP NAMED COLLECTION IF EXISTS url_tf_collection")

    node.query("CREATE DATABASE url_tf_db ENGINE = Atomic SETTINGS lazy_load_tables = 1")
    node.query(
        "CREATE NAMED COLLECTION url_tf_collection AS "
        "url = 'http://localhost:8123', format = 'CSV', structure = 'x Int64'"
    )
    node.query("CREATE TABLE url_tf_db.t (x Int64) AS url(url_tf_collection)")

    # A restart reconstructs the table from its table-function definition, so this also verifies
    # that the function reports the collection name while loading stored metadata.
    node.restart_clickhouse()

    assert "NAMED_COLLECTION_IS_USED" in node.query_and_get_error(
        "DROP NAMED COLLECTION url_tf_collection"
    )

    node.query("DROP TABLE url_tf_db.t")
    node.query("DROP NAMED COLLECTION url_tf_collection")
    node.query("DROP DATABASE url_tf_db")


def assert_used_by_registered_dictionary(node, collection, dictionary):
    """The drop is refused because of the dependency the load of the dictionary registered, not only
    because the definition the loader holds references the collection: the two are reported differently."""
    error = node.query_and_get_error(f"DROP NAMED COLLECTION {collection}")
    assert "NAMED_COLLECTION_IS_USED" in error, error
    assert "is used by tables:" in error, error
    assert f"dictionary `{dictionary}`" in error, error


def test_drop_while_used_by_config_defined_dictionary(cluster):
    """A dictionary defined in the configuration files records its dependency with an empty
    database name (`StorageID::fromDictionaryConfig`) and never appears in `DatabaseCatalog`:
    the stale-dependency cleanup of `DROP NAMED COLLECTION` must consult
    `ExternalDictionariesLoader` for such an entry instead of pruning it as a leftover of a
    failed `CREATE`, otherwise the drop is allowed while the dictionary still uses the
    collection. The dictionary `config_dict_using_collection` is defined in
    `configs/dictionaries/config_dict_using_collection.xml`; the MongoDB source resolves named
    collections for configuration-defined dictionaries too, and it registers the dependency
    while the source is created, before anything connects to the (non-existent) server."""
    node = cluster.instances["node"]

    node.query(
        "DROP NAMED COLLECTION IF EXISTS config_dict_collection",
        settings={"check_named_collection_dependencies": 0},
    )
    node.query(
        "CREATE NAMED COLLECTION config_dict_collection AS "
        "uri = 'mongodb://mongo-is-not-running:27017/db?serverSelectionTimeoutMS=1000&connectTimeoutMS=1000', "
        "collection = 'c'"
    )

    # The load registers the dependency and then fails to connect, which does not matter here.
    node.query_and_get_error("SYSTEM RELOAD DICTIONARY config_dict_using_collection")

    # Two attempts: the first one must not prune the dependency and let the second one through.
    for _ in range(2):
        assert_used_by_registered_dictionary(node, "config_dict_collection", "config_dict_using_collection")
        assert (
            node.query(
                "SELECT count() FROM system.named_collections WHERE name = 'config_dict_collection'"
            ).strip()
            == "1"
        )

    # The dictionary definition stays in the configuration files, so only a drop that skips the
    # dependency check removes the collection.
    node.query(
        "DROP NAMED COLLECTION config_dict_collection",
        settings={"check_named_collection_dependencies": 0},
    )


def test_drop_collection_replaced_in_config_dictionary_source(cluster):
    """When the source of a dictionary defined in the configuration files is changed to another
    collection, the reload registers the new dependency, but the entry of the old collection stays.
    `DROP NAMED COLLECTION` must check the entry against the current definition: the old collection
    can be dropped, while the new one stays protected."""
    node = cluster.instances["node"]
    dictionary_config = "/etc/clickhouse-server/dictionaries/config_dict_using_collection.xml"
    uri = "uri = 'mongodb://mongo-is-not-running:27017/db?serverSelectionTimeoutMS=1000&connectTimeoutMS=1000', collection = 'c'"

    node.query(
        "DROP NAMED COLLECTION IF EXISTS config_dict_collection",
        settings={"check_named_collection_dependencies": 0},
    )
    node.query(
        "DROP NAMED COLLECTION IF EXISTS config_dict_collection_new",
        settings={"check_named_collection_dependencies": 0},
    )
    node.query(f"CREATE NAMED COLLECTION config_dict_collection AS {uri}")
    node.query(f"CREATE NAMED COLLECTION config_dict_collection_new AS {uri}")

    # The load registers the dependency and then fails to connect, which does not matter here.
    node.query_and_get_error("SYSTEM RELOAD DICTIONARY config_dict_using_collection")
    assert_used_by_registered_dictionary(node, "config_dict_collection", "config_dict_using_collection")

    def replace_in_dictionary_config(old, new):
        # The loader re-reads a definition only when the modification time of its file changes, which
        # has a resolution of a second: two edits within the same second would go unnoticed. Set the
        # modification time explicitly to one that differs from the one the loader has seen.
        previous_mtime = int(
            node.exec_in_container(["stat", "-c", "%Y", dictionary_config]).strip()
        )
        node.replace_in_config(dictionary_config, old, new)
        node.exec_in_container(
            ["touch", "-d", f"@{previous_mtime + 1}", dictionary_config]
        )

    try:
        replace_in_dictionary_config(
            "<name>config_dict_collection</name>",
            "<name>config_dict_collection_new</name>",
        )
        # The reload reads the changed definition and registers the dependency on the new collection.
        node.query_and_get_error("SYSTEM RELOAD DICTIONARY config_dict_using_collection")

        node.query("DROP NAMED COLLECTION config_dict_collection")
        assert_used_by_registered_dictionary(node, "config_dict_collection_new", "config_dict_using_collection")
    finally:
        replace_in_dictionary_config(
            "<name>config_dict_collection_new</name>",
            "<name>config_dict_collection</name>",
        )
        node.query_and_get_error("SYSTEM RELOAD DICTIONARY config_dict_using_collection")

    # The definition references the old collection again, so the new one is no longer used.
    node.query("DROP NAMED COLLECTION config_dict_collection_new")



@pytest.mark.parametrize(
    "database_engine, rename_to",
    [
        ("Atomic", None),
        ("Atomic", "config_dict_db.unrelated"),
        ("Ordinary", "config_dict_db.unrelated"),
        # A move into an `Atomic` database re-keys the entries of the table to its new UUID.
        ("Ordinary", "config_dict_atomic_db.unrelated"),
    ],
)
def test_drop_collection_replaced_in_database_qualified_config_dictionary_source(cluster, database_engine, rename_to):
    """Like `test_drop_collection_replaced_in_config_dictionary_source`, but for the dictionary
    `config_dict_db.config_dict_in_database`, whose definition sets a `<database>`, while an unrelated
    table has the same qualified name. The table neither registered the entry of the old collection
    nor references it, so it must not keep the collection from being dropped - also after the table is
    renamed: the entry of the dictionary must not follow the rename, because the loader keeps
    identifying the dictionary by the name from its definition. A table of an `Ordinary` database
    records its entries without a UUID, exactly like the dictionary, so while it keeps the name the
    two cannot be told apart and only the renamed case is checked for it."""
    node = cluster.instances["node"]
    dictionary_config = "/etc/clickhouse-server/dictionaries/config_dict_in_database.xml"
    uri = "uri = 'mongodb://mongo-is-not-running:27017/db?serverSelectionTimeoutMS=1000&connectTimeoutMS=1000', collection = 'c'"

    node.query(
        "DROP NAMED COLLECTION IF EXISTS config_dict_db_collection",
        settings={"check_named_collection_dependencies": 0},
    )
    node.query(
        "DROP NAMED COLLECTION IF EXISTS config_dict_db_collection_new",
        settings={"check_named_collection_dependencies": 0},
    )
    node.query(f"CREATE NAMED COLLECTION config_dict_db_collection AS {uri}")
    node.query(f"CREATE NAMED COLLECTION config_dict_db_collection_new AS {uri}")

    node.query("DROP DATABASE IF EXISTS config_dict_db")
    node.query(
        f"CREATE DATABASE config_dict_db ENGINE = {database_engine}",
        settings={"allow_deprecated_database_ordinary": 1},
    )
    node.query("CREATE TABLE config_dict_db.config_dict_in_database (key UInt64) ENGINE = Memory")
    node.query("DROP DATABASE IF EXISTS config_dict_atomic_db")
    node.query("CREATE DATABASE config_dict_atomic_db ENGINE = Atomic")

    # The load registers the dependency and then fails to connect, which does not matter here.
    node.query_and_get_error(
        "SYSTEM RELOAD DICTIONARY 'config_dict_db.config_dict_in_database'"
    )
    assert "NAMED_COLLECTION_IS_USED" in node.query_and_get_error(
        "DROP NAMED COLLECTION config_dict_db_collection"
    )

    if rename_to:
        node.query(
            f"RENAME TABLE config_dict_db.config_dict_in_database TO {rename_to}"
        )
        # The dictionary still uses the collection, and the dependency its load registered survives
        # the rename: the unchanged definition alone would refuse the drop too.
        assert_used_by_registered_dictionary(
            node, "config_dict_db_collection", "config_dict_db.config_dict_in_database"
        )

    def replace_in_dictionary_config(old, new):
        # See `test_drop_collection_replaced_in_config_dictionary_source` for the modification time.
        previous_mtime = int(
            node.exec_in_container(["stat", "-c", "%Y", dictionary_config]).strip()
        )
        node.replace_in_config(dictionary_config, old, new)
        node.exec_in_container(
            ["touch", "-d", f"@{previous_mtime + 1}", dictionary_config]
        )

    try:
        replace_in_dictionary_config(
            "<name>config_dict_db_collection</name>",
            "<name>config_dict_db_collection_new</name>",
        )
        node.query_and_get_error(
            "SYSTEM RELOAD DICTIONARY 'config_dict_db.config_dict_in_database'"
        )

        node.query("DROP NAMED COLLECTION config_dict_db_collection")
        assert_used_by_registered_dictionary(
            node, "config_dict_db_collection_new", "config_dict_db.config_dict_in_database"
        )
    finally:
        replace_in_dictionary_config(
            "<name>config_dict_db_collection_new</name>",
            "<name>config_dict_db_collection</name>",
        )
        node.query_and_get_error(
            "SYSTEM RELOAD DICTIONARY 'config_dict_db.config_dict_in_database'"
        )
        node.query("DROP DATABASE IF EXISTS config_dict_db")
        node.query("DROP DATABASE IF EXISTS config_dict_atomic_db")

    # The definition references the old collection again, so the new one is no longer used.
    node.query("DROP NAMED COLLECTION config_dict_db_collection_new")

def test_drop_while_used_by_never_loaded_config_dictionary(cluster):
    """A dictionary defined in the configuration files registers its dependency only when it is
    loaded. The dictionary `config_dict_lazy_using_collection` (defined in
    `configs/dictionaries/config_dict_lazy_using_collection.xml`) is loaded lazily and is never
    accessed here, so no dependency is registered for it, yet its first load will resolve the
    collection: `DROP NAMED COLLECTION` must find the reference from the definition the loader
    holds."""
    node = cluster.instances["node"]

    node.query(
        "DROP NAMED COLLECTION IF EXISTS config_dict_lazy_collection",
        settings={"check_named_collection_dependencies": 0},
    )
    node.query(
        "CREATE NAMED COLLECTION config_dict_lazy_collection AS "
        "uri = 'mongodb://mongo-is-not-running:27017/db?serverSelectionTimeoutMS=1000&connectTimeoutMS=1000', "
        "collection = 'c'"
    )

    assert (
        node.query(
            "SELECT status FROM system.dictionaries WHERE name = 'config_dict_lazy_using_collection'"
        ).strip()
        == "NOT_LOADED"
    )

    error = node.query_and_get_error("DROP NAMED COLLECTION config_dict_lazy_collection")
    assert "NAMED_COLLECTION_IS_USED" in error
    assert "config_dict_lazy_using_collection" in error

    node.query(
        "DROP NAMED COLLECTION config_dict_lazy_collection",
        settings={"check_named_collection_dependencies": 0},
    )


def test_drop_while_used_by_database_qualified_config_dictionary(cluster):
    """A dictionary defined in the configuration files can set a root `<database>`, which
    `StorageID::fromDictionaryConfig` copies into the dependency, and `ExternalDictionariesLoader`
    keys the dictionary by the qualified `db.name`. Such a dictionary still never appears in
    `DatabaseCatalog`, so the stale-dependency cleanup of `DROP NAMED COLLECTION` must consult the
    loader by the qualified name instead of pruning the entry as a leftover of a failed `CREATE`.
    The dictionary `config_dict_db.config_dict_in_database` is defined in
    `configs/dictionaries/config_dict_in_database.xml`."""
    node = cluster.instances["node"]

    node.query(
        "DROP NAMED COLLECTION IF EXISTS config_dict_db_collection",
        settings={"check_named_collection_dependencies": 0},
    )
    node.query(
        "CREATE NAMED COLLECTION config_dict_db_collection AS "
        "uri = 'mongodb://mongo-is-not-running:27017/db?serverSelectionTimeoutMS=1000&connectTimeoutMS=1000', "
        "collection = 'c'"
    )

    # The load registers the dependency and then fails to connect, which does not matter here.
    node.query_and_get_error(
        "SYSTEM RELOAD DICTIONARY 'config_dict_db.config_dict_in_database'"
    )

    # A database that happens to have the name from the `<database>` of the definition does not own
    # the dictionary: renaming it must not move the dependency of the dictionary along with it.
    node.query("DROP DATABASE IF EXISTS config_dict_db")
    node.query("DROP DATABASE IF EXISTS config_dict_db_renamed")
    node.query("CREATE DATABASE config_dict_db ENGINE = Atomic")
    node.query("RENAME DATABASE config_dict_db TO config_dict_db_renamed")
    node.query("DROP DATABASE config_dict_db_renamed")

    # Two attempts: the first one must not prune the dependency and let the second one through.
    for _ in range(2):
        assert_used_by_registered_dictionary(
            node, "config_dict_db_collection", "config_dict_db.config_dict_in_database"
        )
        assert (
            node.query(
                "SELECT count() FROM system.named_collections WHERE name = 'config_dict_db_collection'"
            ).strip()
            == "1"
        )

    # The dictionary definition stays in the configuration files, so only a drop that skips the
    # dependency check removes the collection.
    node.query(
        "DROP NAMED COLLECTION config_dict_db_collection",
        settings={"check_named_collection_dependencies": 0},
    )


def test_drop_waits_for_pending_table_load(cluster):
    """With `async_load_databases`, the server accepts queries while the tables are still being loaded,
    and a table registers its named collection dependencies only in its load job. `DROP NAMED COLLECTION`
    must wait for the pending loads instead of taking the missing dependency for the absence of one:
    otherwise it drops the collection, and the table, loaded right after, cannot be used."""
    node = cluster.instances["node"]
    failpoint = "database_ordinary_load_table_pause"

    node.query("DROP DATABASE IF EXISTS pending_load_db")
    node.query("DROP NAMED COLLECTION IF EXISTS pending_load_collection")

    node.query(
        "CREATE DATABASE pending_load_db ENGINE = Atomic SETTINGS lazy_load_tables = 1"
    )
    node.query(
        "CREATE NAMED COLLECTION pending_load_collection AS url = 'http://localhost:8123', format = 'CSV'"
    )
    node.query(
        "CREATE TABLE pending_load_db.t (x UInt32) ENGINE = URL(pending_load_collection)"
    )

    # The number of threads waiting on the paused load jobs of the database.
    waiters_query = (
        "SELECT sum(waiters) FROM system.asynchronous_loader WHERE job LIKE '%pending_load_db%'"
    )

    replace_in_server_config(
        node, f"<{failpoint}>false</{failpoint}>", f"<{failpoint}>true</{failpoint}>"
    )
    drop_thread = None
    try:
        # The failpoint is enabled at startup and holds the load job of the table, while the server
        # already accepts queries.
        node.restart_clickhouse()
        node.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)
        # Nothing waits for the paused load yet, so a waiter that appears below is the drop.
        assert node.query(waiters_query).strip() == "0"

        result = {}

        def drop():
            try:
                node.query("DROP NAMED COLLECTION pending_load_collection", timeout=120)
                result["error"] = ""
            except Exception as e:
                result["error"] = str(e)

        drop_thread = threading.Thread(target=drop)
        drop_thread.start()

        # Release the load job only once the drop waits for it: if the drop did not wait for the load,
        # it would finish while the load is still paused, and no waiter would ever appear.
        deadline = time.monotonic() + 60
        while node.query(waiters_query).strip() == "0":
            assert drop_thread.is_alive(), f"The drop finished without waiting for the load: {result}"
            assert time.monotonic() < deadline, "The drop did not wait for the load"
            time.sleep(0.1)

        node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        drop_thread.join(timeout=120)
        assert not drop_thread.is_alive()
        assert "NAMED_COLLECTION_IS_USED" in result["error"], result["error"]
    finally:
        # The config is reset even if the server is down and the SQL cleanup fails, so that a later
        # restart does not pause the loads again.
        # The drop worker is joined even if disabling the failpoint fails, so that its client does not
        # outlive the test on the shared node. Its query has a timeout of 120 s, so a longer join is bounded.
        try:
            try:
                node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
            finally:
                if drop_thread is not None:
                    drop_thread.join(timeout=180)
                    assert not drop_thread.is_alive(), "The drop worker did not stop"
        finally:
            replace_in_server_config(
                node, f"<{failpoint}>true</{failpoint}>", f"<{failpoint}>false</{failpoint}>"
            )

    assert (
        node.query(
            "SELECT count() FROM system.named_collections WHERE name = 'pending_load_collection'"
        ).strip()
        == "1"
    )
    node.query("DROP TABLE pending_load_db.t")
    node.query("DROP NAMED COLLECTION pending_load_collection")
    node.query("DROP DATABASE pending_load_db")


def test_keeper_storage_lagging_replica(cluster):
    # A replica loads the collections written through another replica when its Keeper watch is
    # processed; until then they are in the shared storage but not in its memory.
    node1 = cluster.instances["node_with_keeper"]
    node2 = cluster.instances["node_with_keeper_2"]

    node2.query("SYSTEM ENABLE FAILPOINT named_collections_replicated_update_pause")
    try:
        node1.query("CREATE NAMED COLLECTION lagging AS key1=1")
        node1.query("CREATE NAMED COLLECTION lagging_dropped AS key1=1")
        assert (
            node2.query(
                "SELECT count() FROM system.named_collections WHERE name LIKE 'lagging%'"
            )
            == "0\n"
        )

        # The queries of the lagging replica see the stored collections all the same.
        assert "already exists" in node2.query_and_get_error(
            "CREATE NAMED COLLECTION lagging AS key1=2"
        )
        node2.query("CREATE NAMED COLLECTION IF NOT EXISTS lagging AS key1=2")
        node2.query("CREATE OR REPLACE NAMED COLLECTION lagging AS key1=3")
        node2.query("DROP NAMED COLLECTION lagging_dropped")
        assert (
            node2.query(
                "SELECT name, collection['key1'] FROM system.named_collections "
                "WHERE name LIKE 'lagging%' ORDER BY name"
            )
            == "lagging\t3\n"
        )
    finally:
        node2.query("SYSTEM DISABLE FAILPOINT named_collections_replicated_update_pause")

    assert_eq_with_retry(
        node1,
        "SELECT name, collection['key1'] FROM system.named_collections "
        "WHERE name LIKE 'lagging%' ORDER BY name",
        "lagging\t3",
    )
    node1.query("DROP NAMED COLLECTION lagging")
