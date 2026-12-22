import os
from uuid import uuid4

import pytest

from helpers.cluster import ClickHouseCluster, is_arm
from helpers.mock_servers import start_mock_servers

from .yt_helpers import YtsaurusURIHelper, YTsaurusCLI

# The `ytsaurus_backend` docker image is amd64-only.
if is_arm():
    pytestmark = pytest.mark.skip


cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=[
        "configs/display_secrets.xml",
        "configs/fake_yt_proxy_http_handlers.xml",
    ],
    user_configs=["configs/allow_experimental_ytsaurus.xml"],
    with_ytsaurus=True,
    stay_alive=True,
)
yt_uri_helper = YtsaurusURIHelper(cluster.ytsaurus_port)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


@pytest.mark.parametrize(
    "dynamic_table, layout",
    [
        (False, "FLAT"),
        (True, "FLAT"),
        (False, "HASHED"),
        (True, "HASHED"),
        (False, "HASHED_ARRAY"),
        (True, "HASHED_ARRAY"),
    ],
)
def test_yt_dictionary_id(started_cluster, dynamic_table, layout):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"

    yt.create_table(
        path,
        '{"id":1,"value":20}{"id":2,"value":40}{"id":3,"value":30}',
        schema={"id": "uint64", "value": "int32"},
        dynamic=dynamic_table,
    )
    instance.query(
        f"CREATE DICTIONARY yt_dict(id UInt64, value Int32) PRIMARY KEY id SOURCE(YTSAURUS(http_proxy_urls '{yt_uri_helper.uri}' cypress_path '{path}' oauth_token '{yt_uri_helper.token}')) LAYOUT({layout}()) LIFETIME(MIN 0 MAX 1000)"
    )
    assert (
        instance.query("SELECT dictGet('yt_dict', 'value', number + 1) FROM numbers(3)")
        == "20\n40\n30\n"
    )
    assert instance.query("SELECT dictGet('yt_dict', 'value', 2)") == "40\n"

    instance.query("DROP DICTIONARY yt_dict")
    yt.remove_table(path)


@pytest.fixture
def pagination_dictionary(started_cluster):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    name = f"yt_pagination_{uuid4().hex}"
    path = f"//tmp/{name}"

    def create(columns, settings, proxy=yt_uri_helper.uri):
        instance.query(f"""
            CREATE DICTIONARY {name}({columns}) PRIMARY KEY id
            SOURCE(YTSAURUS(http_proxy_urls '{proxy}' cypress_path '{path}'
                            oauth_token '{yt_uri_helper.token}' {settings}))
            LAYOUT(HASHED()) LIFETIME(0)
        """)

    try:
        yield yt, name, path, create
    finally:
        instance.query(f"DROP DICTIONARY IF EXISTS {name}")
        yt.exec(f"yt remove --force {path}", 0, 0)


@pytest.mark.parametrize(
    ("table_kind", "settings"),
    [
        ("sorted", "use_lock '0'"),
        (
            "sorted",
            "ytsaurus_columns_description 'id, bucket, k AS __clickhouse_yt_cursor'",
        ),
        ("ordered", ""),
        ("shadow", "ytsaurus_columns_description 'id, bucket AS bucket'"),
        ("shadow", "ytsaurus_columns_description 'id, k AS bucket'"),
    ],
)
def test_yt_dictionary_pagination_reload(pagination_dictionary, table_kind, settings):
    yt, name, path, create = pagination_dictionary
    yt.create_table(
        path,
        '{"bucket":"a;]","k":1.0,"id":2}{"bucket":"a;]","k":2.0,"id":3}',
        dynamic=True,
        sorted_columns=() if table_kind == "ordered" else ("bucket", "k"),
        schema={"bucket": "string", "k": "double", "id": "uint64"},
    )
    create("id UInt64, bucket String", f"select_page_size '1' {settings}")
    if table_kind == "shadow":
        assert "has been already used" in instance.query_and_get_error(
            f"SYSTEM RELOAD DICTIONARY {name}"
        )
        return
    contents = f"SELECT id, bucket FROM dictionary('{name}') ORDER BY id"
    assert instance.query(contents) == "2\ta;]\n3\ta;]\n"

    # The next representable double below 1.0 must keep id 2 on the following page.
    yt.write_table(path, '{"bucket":"a;]","k":0.9999999999999999,"id":1}', True)
    instance.query(f"SYSTEM RELOAD DICTIONARY {name}")
    assert instance.query(contents) == "1\ta;]\n2\ta;]\n3\ta;]\n"


@pytest.fixture(scope="module")
def pagination_proxy(started_cluster):
    backend = f"{yt_uri_helper.host}:{yt_uri_helper.port}"
    mock = ("pagination_proxy.py", "instance", 18080, [backend])
    start_mock_servers(started_cluster, os.path.dirname(__file__), [mock])
    return "http://127.0.0.1:18080"


@pytest.mark.parametrize(
    ("ordered", "page_size", "row_limit", "message"),
    [
        (False, 5, 3, "excessive output"),
        (True, 5, 3, "Missing 1 rows from YTsaurus tablet 0"),
        (False, 3, 5, "Injected second page failure"),
    ],
    ids=["row_limit", "trim_rows", "second_page"],
)
def test_yt_dictionary_pagination_incomplete_page(
    pagination_dictionary, pagination_proxy, ordered, page_size, row_limit, message
):
    yt, name, path, create = pagination_dictionary
    yt.create_table(
        path,
        '{"id":1,"v":10}{"id":2,"v":20}',
        dynamic=True,
        sorted_columns=() if ordered else ("id",),
        schema={"id": "uint64", "v": "int32"},
    )
    settings = (
        "use_lock '0' enable_heavy_proxy_redirection '0' "
        f"select_page_size '{page_size}' output_row_limit '{row_limit}'"
    )
    create("id UInt64, v Int32", settings, pagination_proxy)
    contents = f"SELECT id, v FROM dictionary('{name}') ORDER BY id"
    assert instance.query(contents) == "1\t10\n2\t20\n"

    if ordered:
        yt.exec(f"yt trim-rows {path} 0 1")
    else:
        yt.write_table(path, '{"id":1,"v":11}{"id":3,"v":30}{"id":4,"v":40}', True)

    error = instance.query_and_get_error(f"SYSTEM RELOAD DICTIONARY {name}")
    assert message in error
    assert instance.query(contents) == "1\t10\n2\t20\n"


@pytest.mark.parametrize(
    ("key_type", "expected_type"),
    [
        ("type=any", "yson"),
        ("type_v3={type_name=list;item=int64}", "list"),
        ("type_v3={type_name=tuple;elements=[{type=int64}]}", "tuple"),
    ],
    ids=["yson", "list", "tuple"],
)
def test_yt_dictionary_pagination_unsupported_key(
    pagination_dictionary, key_type, expected_type
):
    yt, name, path, create = pagination_dictionary
    yt.exec(
        f"yt create table {path} --attributes "
        f"'{{dynamic=%true;schema=[{{name=k;sort_order=ascending;{key_type}}};{{name=id;type=uint64;required=%true}}]}}'"
    )
    yt.exec(f"yt mount-table {path} --sync")
    create("id UInt64", "check_table_schema '0' select_page_size '1'")
    error = instance.query_and_get_error(f"SYSTEM RELOAD DICTIONARY {name}")
    assert "requires scalar key columns, but column k has type" in error
    assert f'"{expected_type}"' in error


@pytest.mark.parametrize(
    ("setting", "expected_error"),
    [("input_row_limit", "excessive input"), ("output_row_limit", "excessive output")],
)
def test_yt_dictionary_select_row_limits(started_cluster, setting, expected_error):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    name = f"yt_dict_{setting}"
    path = f"//tmp/{name}"
    yt.create_table(
        path,
        '{"id":1,"value":10}',
        dynamic=True,
        sorted_columns=("id",),
        schema={"id": "uint64", "value": "int32"},
    )
    try:
        instance.query(f"""
            CREATE DICTIONARY {name}(id UInt64, value Int32) PRIMARY KEY id
            SOURCE(YTSAURUS(
                http_proxy_urls '{yt_uri_helper.uri}' cypress_path '{path}'
                oauth_token '{yt_uri_helper.token}' {setting} '2'
            ))
            LAYOUT(HASHED()) LIFETIME(0)
        """)
        contents = f"SELECT id, value FROM dictionary('{name}') ORDER BY id"
        assert instance.query(contents) == "1\t10\n"

        yt.write_table(
            path,
            '{"id":1,"value":11}{"id":2,"value":20}{"id":3,"value":30}',
            dynamic=True,
        )
        error = instance.query_and_get_error(f"SYSTEM RELOAD DICTIONARY {name}")
        assert expected_error in error
        assert instance.query(contents) == "1\t10\n"
    finally:
        instance.query(f"DROP DICTIONARY IF EXISTS {name}")
        yt.remove_table(path)


@pytest.mark.parametrize(
    "dynamic_table, layout",
    [
        (True, "COMPLEX_KEY_HASHED"),
        (False, "COMPLEX_KEY_HASHED"),
        (True, "COMPLEX_KEY_HASHED_ARRAY"),
        (False, "COMPLEX_KEY_HASHED_ARRAY"),
    ],
)
def test_yt_dictionary_complex_key(started_cluster, dynamic_table, layout):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"
    yt.create_table(
        path,
        '{"id1":1, "id2":1, "value":20}{"id1":2, "id2":2, "value":40}{"id1":3, "id2":3, "value":30}',
        schema={"id1": "int32", "id2": "int32", "value": "int32"},
        dynamic=dynamic_table,
    )

    instance.query(
        f"CREATE DICTIONARY yt_dict(id1 Int32, id2 Int32, value Int32) PRIMARY KEY id1, id2 SOURCE(YTSAURUS(http_proxy_urls '{yt_uri_helper.uri}' cypress_path '{path}' oauth_token '{yt_uri_helper.token}')) LAYOUT({layout}()) LIFETIME(MIN 0 MAX 1000)"
    )
    assert (
        instance.query(
            "SELECT dictGet('yt_dict', 'value', (number + 1, number + 1)) FROM numbers(3)"
        )
        == "20\n40\n30\n"
    )
    assert instance.query("SELECT dictGet('yt_dict', 'value', (2, 2))") == "40\n"

    instance.query("DROP DICTIONARY yt_dict")
    yt.remove_table(path)


@pytest.mark.parametrize(
    "dynamic_table, replicated_table",
    [
        (True, True),
        (True, False),
        (False, False),
    ],
)
def test_yt_dictionary_cache_id(started_cluster, dynamic_table, replicated_table):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"

    if not replicated_table:
        yt.create_table(
            path,
            '{"id":1,"value":20}{"id":2,"value":40}{"id":3,"value":30}',
            sorted_columns=("id"),
            schema={"id": "uint64", "value": "int32"},
            dynamic=dynamic_table,
        )
    else:
        yt.create_replciated_table(
            path,
            yt_uri_helper.ytcluster_name,
            '{"id":1,"value":20}{"id":2,"value":40}{"id":3,"value":30}',
            sorted_columns=("id"),
            schema={"id": "uint64", "value": "int32"},
        )

    instance.query(f"""
        CREATE DICTIONARY yt_dict(id UInt64, value Int32)
        PRIMARY KEY id
        SOURCE(
            YTSAURUS(
                http_proxy_urls '{yt_uri_helper.uri}'
                cypress_path '{path}'
                oauth_token '{yt_uri_helper.token}'
                lookup_throttler_max_requests_per_second '2'
                lookup_max_rows_per_query '1'
                )
            )
        LAYOUT(CACHE(SIZE_IN_CELLS 10))
        LIFETIME(MIN 0 MAX 1000)
        """)
    if dynamic_table:
        assert (
            instance.query(
                "SELECT dictGet('yt_dict', 'value', number + 1) FROM numbers(3)"
            )
            == "20\n40\n30\n"
        )
        assert instance.query("SELECT dictGet('yt_dict', 'value', 2)") == "40\n"
    else:
        ## Cached dictionaries are not supported with static ytsaurus tables.
        instance.query_and_get_error(
            "SELECT dictGet('yt_dict', 'value', number + 1) FROM numbers(3)"
        )
        instance.query_and_get_error("SELECT dictGet('yt_dict', 'value', 2)") == "40\n"
    instance.query("DROP DICTIONARY yt_dict")

    if not replicated_table:
        yt.remove_table(path)
    else:
        yt.remove_replicated_table(path)


@pytest.mark.parametrize(
    "dynamic_table",
    [
        (True),
        (False),
    ],
)
def test_yt_dictionary_cache_complex_key(started_cluster, dynamic_table):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"
    yt.create_table(
        path,
        '{"id1":1, "id2":1, "value":20}{"id1":2, "id2":2, "value":40}{"id1":3, "id2":3, "value":30}',
        sorted_columns=("id1", "id2"),
        schema={"id1": "uint64", "id2": "uint64", "value": "int32"},
        dynamic=dynamic_table,
    )

    instance.query(f"""
        CREATE DICTIONARY yt_dict(id1 UInt64, id2 UInt64, value Int32)
        PRIMARY KEY id1, id2
        SOURCE(
            YTSAURUS(
                http_proxy_urls '{yt_uri_helper.uri}'
                cypress_path '{path}'
                oauth_token '{yt_uri_helper.token}'
            )
        )
        LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 10))
        LIFETIME(MIN 0 MAX 1000)
        """)
    if dynamic_table:
        assert (
            instance.query(
                "SELECT dictGet('yt_dict', 'value', (number + 1, number + 1)) FROM numbers(3)"
            )
            == "20\n40\n30\n"
        )
        assert instance.query("SELECT dictGet('yt_dict', 'value', (2, 2))") == "40\n"
    else:
        instance.query_and_get_error(
            "SELECT dictGet('yt_dict', 'value', (number + 1, number + 1)) FROM numbers(3)"
        ) == "20\n40\n30\n"
        instance.query_and_get_error(
            "SELECT dictGet('yt_dict', 'value', (2, 2))"
        ) == "40\n"

    instance.query("DROP DICTIONARY yt_dict")
    yt.remove_table(path)


def test_yt_dictionary_cache_complex_key_chunked(started_cluster):
    """Chunked complex-key selective load: `lookup_max_rows_per_query = 1` splits the load into one lookup request per key."""
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"
    yt.create_table(
        path,
        '{"id1":1, "id2":1, "value":20}{"id1":2, "id2":2, "value":40}{"id1":3, "id2":3, "value":30}',
        sorted_columns=("id1", "id2"),
        schema={"id1": "uint64", "id2": "uint64", "value": "int32"},
        dynamic=True,
    )

    instance.query(f"""
        CREATE DICTIONARY yt_dict(id1 UInt64, id2 UInt64, value Int32)
        PRIMARY KEY id1, id2
        SOURCE(
            YTSAURUS(
                http_proxy_urls '{yt_uri_helper.uri}'
                cypress_path '{path}'
                oauth_token '{yt_uri_helper.token}'
                lookup_max_rows_per_query '1'
            )
        )
        LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 10))
        LIFETIME(MIN 0 MAX 1000)
        """)
    assert (
        instance.query(
            "SELECT dictGet('yt_dict', 'value', (number + 1, number + 1)) FROM numbers(3)"
        )
        == "20\n40\n30\n"
    )
    assert instance.query("SELECT dictGet('yt_dict', 'value', (2, 2))") == "40\n"

    instance.query("DROP DICTIONARY yt_dict")
    yt.remove_table(path)


def test_yt_dictionary_multiple_enpoints(started_cluster):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"

    yt.create_table(
        path,
        '{"id":1,"value":20}{"id":2,"value":40}{"id":3,"value":30}',
        schema={"id": "uint64", "value": "int32"},
        dynamic=False,
    )
    instance.query(
        f"CREATE DICTIONARY yt_dict(id UInt64, value Int32) PRIMARY KEY id SOURCE(YTSAURUS(http_proxy_urls 'http://incorrect_endpoint|{yt_uri_helper.uri}' cypress_path '{path}' oauth_token '{yt_uri_helper.token}')) LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1000);"
    )
    assert (
        instance.query(
            "SELECT dictGet('yt_dict', 'value', number + 1) FROM numbers(3) SETTINGS http_max_tries = 10, http_retry_max_backoff_ms=2000"
        )
        == "20\n40\n30\n"
    )
    assert (
        instance.query(
            "SELECT dictGet('yt_dict', 'value', 2) SETTINGS http_max_tries = 10, http_retry_max_backoff_ms=2000"
        )
        == "40\n"
    )

    instance.query("DROP DICTIONARY yt_dict")
    yt.remove_table(path)


def test_yt_dictionary_cyrillic_strings(started_cluster):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"

    yt.create_table(
        path,
        '{"id":1, "value":"привет"}{"id":2,"value":"привет"}{"id":3,"value":"привет!!!"}',
    )
    instance.query(
        f"CREATE DICTIONARY yt_dict(id UInt64, value String) PRIMARY KEY id SOURCE(YTSAURUS(http_proxy_urls '{yt_uri_helper.uri}' cypress_path '{path}' oauth_token '{yt_uri_helper.token}' check_table_schema 0)) LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1000);"
    )

    assert (
        instance.query(
            "SELECT dictGet('yt_dict', 'value', number + 1) FROM numbers(3) SETTINGS http_max_tries = 10, http_retry_max_backoff_ms=2000"
        )
        == "привет\nпривет\nпривет!!!\n"
    )

    instance.query("DROP DICTIONARY yt_dict")
    yt.remove_table(path)


@pytest.mark.parametrize(
    "primary_key_value, layout, dict_key",
    [("id", "RANGE_HASHED", "1"), ("id, id2", "COMPLEX_KEY_RANGE_HASHED", "(1,1)")],
)
def test_yt_range_hashed(started_cluster, primary_key_value, layout, dict_key):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"
    yt.create_table(
        path,
        """
        {"id":1, "id2": 1, "range_start":0, "range_end":20, "value": 30}
        {"id":2, "id2": 2, "range_start":20,"range_end":40, "value": 30}
        {"id":3, "id2": 3, "range_start":40,"range_end":60, "value": 90}
        """,
        schema={
            "id": "uint64",
            "id2": "uint64",
            "range_start": "date",
            "range_end": "date",
            "value": "int32",
        },
        dynamic=False,
    )

    instance.query(f"""
        CREATE DICTIONARY yt_dict(id UInt64, id2 UInt64, range_start Date, range_end Date, value Int32) 
        PRIMARY KEY {primary_key_value} 
        SOURCE(YTSAURUS(http_proxy_urls '{yt_uri_helper.uri}' cypress_path '{path}' oauth_token '{yt_uri_helper.token}' check_table_schema 0))
        LAYOUT({layout}(range_lookup_strategy 'max'))
        LIFETIME(MIN 0 MAX 1000)
        RANGE(MIN range_start MAX range_end)
        """)
    assert (
        instance.query(
            f"SELECT dictGet('yt_dict', 'value', {dict_key}, toDate('1970-01-02'))"
        )
        == "30\n"
    )

    instance.query("DROP DICTIONARY yt_dict")
    yt.remove_table(path)


def test_dictionary_xml_config(started_cluster):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"

    yt.create_table(
        path,
        '{"id":1,"value":20}{"id":2,"value":40}{"id":3}',
        schema={"id": "uint64", "value": "int32"},
        dynamic=False,
        strict_schema=False,
    )
    dict_config = f"""
<dictionaries>
    <dictionary>
        <name>yt_dict_xml</name>
        <source>
            <ytsaurus>
                <http_proxy_urls>{yt_uri_helper.uri}</http_proxy_urls>
                <cypress_path>{path}</cypress_path>
                <oauth_token>{yt_uri_helper.token}</oauth_token>
                <check_table_schema>1</check_table_schema>
            </ytsaurus>
        </source>
        <lifetime>0</lifetime>
        <layout>
            <hashed/>
        </layout>
        <structure>
            <id>
                <name>id</name>
            </id>
            <attribute>
                <name>value</name>
                <type>Int32</type>
                <null_value>0</null_value>
            </attribute>
        </structure>
    </dictionary>
</dictionaries>
"""
    instance.replace_config(
        "/etc/clickhouse-server/dictionaries/yt_config_dict.xml", dict_config
    )
    instance.query("SYSTEM RELOAD CONFIG")
    assert instance.query("SELECT dictGet('yt_dict_xml', 'value', 3)") == "0\n"
    yt.remove_table(path)


def test_yt_dictionary_with_query(started_cluster):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"

    yt.create_table(
        path,
        '{"id":1,"value":"ffff"}{"id":2,"value":"abc"}{"id":3,"value":"aa"}',
        schema={"id": "uint64", "value": "string"},
        dynamic=True,
    )
    instance.query(f"""
        CREATE DICTIONARY yt_dict(id UInt64, len Int32)
        PRIMARY KEY id SOURCE(YTSAURUS(
        http_proxy_urls '{yt_uri_helper.uri}'
        cypress_path '{path}'
        oauth_token '{yt_uri_helper.token}'
        check_table_schema '0'
        ytsaurus_columns_description 'id, length(value) as len'
        ))
        LAYOUT(HASHED()) LIFETIME(MIN 0 MAX 1000)
        """)
    assert (
        instance.query("SELECT dictGet('yt_dict', 'len', number + 1) FROM numbers(3)")
        == "4\n3\n2\n"
    )

    assert instance.query("SELECT dictGet('yt_dict', 'len', 2)") == "3\n"

    instance.query("DROP DICTIONARY yt_dict")
    yt.remove_table(path)


def test_yt_dictionary_with_named_collection(started_cluster):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"

    yt.create_table(
        path,
        '{"id":1,"value":"ffff"}{"id":2,"value":"abc"}{"id":3,"value":"aa"}',
        schema={"id": "uint64", "value": "string"},
        dynamic=True,
    )
    instance.query(f"""
        CREATE NAMED COLLECTION ytsaurus_nc AS
            http_proxy_urls = '{yt_uri_helper.uri}',
            cypress_path = '{path}',
            oauth_token = '{yt_uri_helper.token}',
            check_table_schema = 0,
            ytsaurus_columns_description = 'id, length(value) as len'
        """)

    instance.query("""
        CREATE DICTIONARY yt_dict(id UInt64, len Int32) PRIMARY KEY id SOURCE(YTSAURUS(NAME ytsaurus_nc)) LAYOUT(HASHED()) LIFETIME(MIN 0 MAX 1000)
        """)
    assert (
        instance.query("SELECT dictGet('yt_dict', 'len', number + 1) FROM numbers(3)")
        == "4\n3\n2\n"
    )

    assert instance.query("SELECT dictGet('yt_dict', 'len', 2)") == "3\n"

    instance.query("DROP DICTIONARY yt_dict")
    instance.query("DROP NAMED COLLECTION ytsaurus_nc")
    yt.remove_table(path)


def test_yt_lookups_throttler(started_cluster):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"

    yt.create_table(
        path,
        '{"id":1,"value":20}{"id":2,"value":40}{"id":3,"value":30}{"id":4, "value": 40}',
        sorted_columns=("id"),
        schema={"id": "uint64", "value": "int32"},
        dynamic=True,
    )

    instance.query(f"""
        CREATE DICTIONARY yt_dict(id UInt64, value Int32)
        PRIMARY KEY id
        SOURCE(
            YTSAURUS(
                http_proxy_urls '{yt_uri_helper.uri}'
                cypress_path '{path}'
                oauth_token '{yt_uri_helper.token}'
                lookup_throttler_max_requests_per_second '1'
                lookup_max_rows_per_query '1'
                )
            )
        LAYOUT(CACHE(SIZE_IN_CELLS 10))
        LIFETIME(MIN 0 MAX 1000)
        """)
    instance.query("SYSTEM FLUSH LOGS")
    old_value = int(instance.query("""
        SELECT value FROM system.events where name = 'YTsaurusLookupThrottled'
        """))
    assert (
        instance.query("SELECT dictGet('yt_dict', 'value', number + 1) FROM numbers(4)")
        == "20\n40\n30\n40\n"
    )

    new_value = int(instance.query("""
        SELECT value FROM system.events where name = 'YTsaurusLookupThrottled'
        """))
    assert old_value < new_value
    instance.query("DROP DICTIONARY yt_dict")

    yt.remove_table(path)


def test_yt_lookups_throttler_complex_key(started_cluster):
    """Regression test: the throttler is also applied to the complex-key selective load (`loadKeys`)."""
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"

    yt.create_table(
        path,
        '{"id1":1, "id2":1, "value":20}{"id1":2, "id2":2, "value":40}{"id1":3, "id2":3, "value":30}',
        sorted_columns=("id1", "id2"),
        schema={"id1": "uint64", "id2": "uint64", "value": "int32"},
        dynamic=True,
    )

    instance.query(f"""
        CREATE DICTIONARY yt_dict(id1 UInt64, id2 UInt64, value Int32)
        PRIMARY KEY id1, id2
        SOURCE(
            YTSAURUS(
                http_proxy_urls '{yt_uri_helper.uri}'
                cypress_path '{path}'
                oauth_token '{yt_uri_helper.token}'
                lookup_throttler_max_requests_per_second '1'
                lookup_max_rows_per_query '1'
                )
            )
        LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 10))
        LIFETIME(MIN 0 MAX 1000)
        """)

    old_value = int(instance.query("""
        SELECT sum(value) FROM system.events WHERE name = 'YTsaurusLookupThrottled'
        """))
    assert (
        instance.query(
            "SELECT dictGet('yt_dict', 'value', (number + 1, number + 1)) FROM numbers(3)"
        )
        == "20\n40\n30\n"
    )
    new_value = int(instance.query("""
        SELECT sum(value) FROM system.events WHERE name = 'YTsaurusLookupThrottled'
        """))
    assert old_value < new_value

    instance.query("DROP DICTIONARY yt_dict")
    yt.remove_table(path)


def lookup_requests_count():
    """Number of `lookup_rows` HTTP attempts issued so far, taken from the `YTsaurusClient` trace log."""
    instance.query("SYSTEM FLUSH LOGS")
    return int(
        instance.query(
            """
        SELECT count() FROM system.text_log
        WHERE logger_name = 'YTsaurusClient' AND message LIKE '%query type lookup_rows%'
        """
        )
    )


def throttled_events_count():
    return int(
        instance.query(
            "SELECT sum(value) FROM system.events WHERE name = 'YTsaurusLookupThrottled'"
        )
    )


def test_yt_lookups_throttler_proxy_failover(started_cluster):
    """Regression test: the throttler is consumed per real `lookup_rows` HTTP attempt, not per logical lookup.

    A permanently dead first proxy cannot exercise this path: the node type `get` that precedes every selective
    load already fails over to the healthy proxy and moves `recently_used_url_index` there, so the lookup itself
    never retries. Instead, the ClickHouse HTTP port acts as a fake proxy (`configs/fake_yt_proxy_http_handlers.xml`):
    it answers `get`, so it stays the preferred proxy, and names itself in `/hosts`, so the heavy proxy redirection
    keeps the `lookup_rows` attempt on it, but rejects `lookup_rows` with a non-retriable `404`, so the failing attempt
    returns instantly and the client retries the same logical lookup against the real proxy.

    `lookup_max_rows_per_query = 0` keeps the whole miss set in ONE logical lookup, so the only way to consume a
    second token within the one-second refill period of a `1` requests-per-second throttler is the retry attempt.
    With the old per-logical-lookup throttling that single lookup paid one token and never blocked, so
    `YTsaurusLookupThrottled` stayed flat; with per-attempt throttling the retry blocks exactly once.
    """
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"

    yt.create_table(
        path,
        '{"id":1,"value":20}{"id":2,"value":40}{"id":3,"value":30}',
        sorted_columns=("id"),
        schema={"id": "uint64", "value": "int32"},
        dynamic=True,
    )

    # `use_lock` and `check_table_schema` are disabled because both issue further un-throttled requests before the
    # lookup, and those would fail over to the real proxy first (the fake proxy serves only the node type `get`).
    instance.query(f"""
        CREATE DICTIONARY yt_dict(id UInt64, value Int32)
        PRIMARY KEY id
        SOURCE(
            YTSAURUS(
                http_proxy_urls 'http://localhost:8123|{yt_uri_helper.uri}'
                cypress_path '{path}'
                oauth_token '{yt_uri_helper.token}'
                use_lock '0'
                check_table_schema '0'
                lookup_throttler_max_requests_per_second '1'
                lookup_max_rows_per_query '0'
                )
            )
        LAYOUT(CACHE(SIZE_IN_CELLS 10))
        LIFETIME(MIN 0 MAX 1000)
        """)
    old_requests = lookup_requests_count()
    old_throttled = throttled_events_count()
    assert (
        instance.query("SELECT dictGet('yt_dict', 'value', number + 1) FROM numbers(3)")
        == "20\n40\n30\n"
    )
    # One logical lookup, two HTTP attempts: the rejected one against the fake proxy and the retry against the real one.
    assert lookup_requests_count() - old_requests == 2
    # Only the retry attempt could have been blocked, and it must have been: it paid the second token.
    assert throttled_events_count() - old_throttled == 1

    instance.query("DROP DICTIONARY yt_dict")
    yt.remove_table(path)


def test_yt_lookups_default_chunk_size_is_unlimited(started_cluster):
    """The default of `lookup_max_rows_per_query` is `0`: one `lookup_rows` request per selective load.

    The miss set is deliberately larger than the previous default of `1024`, which the PR had once introduced as a
    new batching policy for `CacheDictionary` loads. Under that default the load would be split into two requests,
    which is observable in two ways: the `YTsaurusClient` trace log would record two `lookup_rows` attempts, and with a
    `1` requests-per-second throttler the second request would block, so `YTsaurusLookupThrottled` would grow.
    Under the unlimited default exactly one request is issued and nothing blocks.
    """
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"
    keys_count = 1100

    yt.create_table(
        path,
        "".join(f'{{"id":{i},"value":{i * 10}}}' for i in range(1, keys_count + 1)),
        sorted_columns=("id"),
        schema={"id": "uint64", "value": "int32"},
        dynamic=True,
    )

    instance.query(f"""
        CREATE DICTIONARY yt_dict(id UInt64, value Int32)
        PRIMARY KEY id
        SOURCE(
            YTSAURUS(
                http_proxy_urls '{yt_uri_helper.uri}'
                cypress_path '{path}'
                oauth_token '{yt_uri_helper.token}'
                lookup_throttler_max_requests_per_second '1'
                )
            )
        LAYOUT(CACHE(SIZE_IN_CELLS 2048))
        LIFETIME(MIN 0 MAX 1000)
        """)

    old_requests = lookup_requests_count()
    old_throttled = throttled_events_count()
    assert instance.query(
        f"SELECT sum(dictGet('yt_dict', 'value', number + 1)) FROM numbers({keys_count})"
    ) == f"{10 * keys_count * (keys_count + 1) // 2}\n"
    assert lookup_requests_count() - old_requests == 1
    assert throttled_events_count() - old_throttled == 0

    instance.query("DROP DICTIONARY yt_dict")
    yt.remove_table(path)


def test_yt_lookups_unlimited_chunk_size(started_cluster):
    """Regression test: `lookup_max_rows_per_query = 0` means unlimited (one chunk)."""
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    path = "//tmp/table"

    yt.create_table(
        path,
        '{"id":1,"value":20}{"id":2,"value":40}{"id":3,"value":30}{"id":4, "value": 40}',
        sorted_columns=("id"),
        schema={"id": "uint64", "value": "int32"},
        dynamic=True,
    )

    instance.query(f"""
        CREATE DICTIONARY yt_dict(id UInt64, value Int32)
        PRIMARY KEY id
        SOURCE(
            YTSAURUS(
                http_proxy_urls '{yt_uri_helper.uri}'
                cypress_path '{path}'
                oauth_token '{yt_uri_helper.token}'
                lookup_throttler_max_requests_per_second '0'
                lookup_max_rows_per_query '0'
                )
            )
        LAYOUT(CACHE(SIZE_IN_CELLS 10))
        LIFETIME(MIN 0 MAX 1000)
        """)
    assert (
        instance.query("SELECT dictGet('yt_dict', 'value', number + 1) FROM numbers(4)")
        == "20\n40\n30\n40\n"
    )
    assert instance.query("SELECT dictGet('yt_dict', 'value', 3)") == "30\n"
    instance.query("DROP DICTIONARY yt_dict")
    yt.remove_table(path)
