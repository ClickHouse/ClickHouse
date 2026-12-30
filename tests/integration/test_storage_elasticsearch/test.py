import json
import os
import uuid

import pytest
import requests

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import elasticsearch_pass, elasticsearch_user
from helpers.mock_servers import start_mock_servers
from helpers.test_tools import wait_condition

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/named_collections.xml", "configs/http_forbid_headers.xml"],
    user_configs=["configs/users.xml"],
    with_elasticsearch=True,
)
node_without_flag = cluster.add_instance(
    "node_without_flag",
    main_configs=["configs/named_collections.xml"],
    user_configs=["configs/users_without_elasticsearch_flag.xml"],
    stay_alive=True,
)

# ClickHouse runs inside the Docker network and reaches Elasticsearch by its compose service name.
ELASTICSEARCH_URL_FOR_CLICKHOUSE = "http://elasticsearch1:9200"
BASIC_AUTH_ARGUMENTS = f"user = '{elasticsearch_user}', password = '{elasticsearch_pass}'"
ELASTICSEARCH_CREDENTIALS = (elasticsearch_user, elasticsearch_pass)


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def elasticsearch_url_for_test_process():
    # The test process runs on the host and reaches Elasticsearch through the published port.
    return f"http://localhost:{cluster.elasticsearch_port}"


def elasticsearch_request(
    method,
    path,
    json_body=None,
    raw_body=None,
    headers=None,
    credentials=ELASTICSEARCH_CREDENTIALS,
):
    response = requests.request(
        method,
        elasticsearch_url_for_test_process() + path,
        json=json_body,
        data=raw_body,
        headers=headers,
        auth=credentials,
    )
    response.raise_for_status()
    return response.json()


def delete_index_if_exists(index_name):
    requests.delete(
        elasticsearch_url_for_test_process() + "/" + index_name,
        auth=ELASTICSEARCH_CREDENTIALS,
    )


def create_index_with_documents(index_name, documents, mapping=None, number_of_shards=3):
    delete_index_if_exists(index_name)

    index_definition = {
        "settings": {"number_of_shards": number_of_shards, "number_of_replicas": 0}
    }
    if mapping:
        index_definition["mappings"] = mapping
    elasticsearch_request("PUT", f"/{index_name}", json_body=index_definition)
    if not documents:
        return
    bulk_load_documents(
        index_name,
        [
            ({"index": {"_id": str(position + 1)}}, document)
            for position, document in enumerate(documents)
        ],
    )


def bulk_load_documents(target_name, actions_and_documents):
    # The bulk API takes newline-delimited JSON: an action line, then the document, per document.
    bulk_lines = []
    for action, document in actions_and_documents:
        bulk_lines.append(json.dumps(action))
        bulk_lines.append(json.dumps(document))
    bulk_result = elasticsearch_request(
        "POST",
        f"/{target_name}/_bulk?refresh=true",
        raw_body="\n".join(bulk_lines) + "\n",
        headers={"Content-Type": "application/x-ndjson"},
    )
    assert not bulk_result["errors"], bulk_result


def elasticsearch_arguments(index_name, credentials=BASIC_AUTH_ARGUMENTS, extra_arguments=""):
    arguments = f"'{ELASTICSEARCH_URL_FOR_CLICKHOUSE}', '{index_name}'"
    if credentials:
        arguments += ", " + credentials
    if extra_arguments:
        arguments += ", " + extra_arguments
    return arguments


def elasticsearch_table_function(index_name, credentials=BASIC_AUTH_ARGUMENTS, extra_arguments=""):
    return f"elasticsearch({elasticsearch_arguments(index_name, credentials, extra_arguments)})"


def elasticsearch_engine(index_name, credentials=BASIC_AUTH_ARGUMENTS, extra_arguments=""):
    return f"ENGINE = Elasticsearch({elasticsearch_arguments(index_name, credentials, extra_arguments)})"


def test_select_default_column():
    create_index_with_documents(
        "simple", [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    )
    assert (
        node.query(
            f"SELECT document.id, document.name FROM {elasticsearch_table_function('simple')} "
            "ORDER BY document.id::Int64 FORMAT TSV"
        )
        == "1\ta\n2\tb\n"
    )


def test_virtual_columns():
    create_index_with_documents("virtuals", [{"id": 1}, {"id": 2}, {"id": 3}])
    table_function = elasticsearch_table_function("virtuals")

    assert (
        node.query(
            f"SELECT _id, _index, document.id FROM {table_function} ORDER BY document.id::Int64 FORMAT TSV"
        )
        == "1\tvirtuals\t1\n2\tvirtuals\t2\n3\tvirtuals\t3\n"
    )

    # Only virtual columns are read: the source is not fetched, the row count and ids must still be right.
    assert (
        node.query(f"SELECT _id, _index FROM {table_function} ORDER BY _id FORMAT TSV")
        == "1\tvirtuals\n2\tvirtuals\n3\tvirtuals\n"
    )

    described_columns = [
        line.split("\t")[:2]
        for line in node.query(f"DESCRIBE TABLE {table_function}").strip().split("\n")
    ]
    assert described_columns == [["document", "JSON"]]


def test_declared_json_column():
    create_index_with_documents(
        "declared",
        [{"id": 1, "name": "a", "secret": "s1"}, {"id": 2, "name": "b", "secret": "s2"}],
    )
    declared_column = "doc JSON(id Int64, SKIP secret)"
    expected = 'Int64\t1\t{"id":1,"name":"a"}\nInt64\t2\t{"id":2,"name":"b"}\n'

    node.query("DROP TABLE IF EXISTS es_declared")
    node.query(f"CREATE TABLE es_declared ({declared_column}) {elasticsearch_engine('declared')}")
    assert (
        node.query("SELECT toTypeName(doc.id), doc.id, doc FROM es_declared ORDER BY doc.id FORMAT TSV")
        == expected
    )
    node.query("DROP TABLE es_declared")

    table_function = elasticsearch_table_function(
        "declared", extra_arguments=f"structure = '{declared_column}'"
    )
    assert (
        node.query(f"SELECT toTypeName(doc.id), doc.id, doc FROM {table_function} ORDER BY doc.id FORMAT TSV")
        == expected
    )


def test_source_filter():
    create_index_with_documents(
        "source_filter",
        [
            {"a": {"b": 1, "c": 2}, "padding": "x" * 100000},
            {"a.b": 3, "a.c": 4},
            {"items": [{"sku": 1}, {"qty": 2}]},
            {"items": []},
            {"a": {"b": None}},
            {"z": 1},
        ],
    )
    table_function = elasticsearch_table_function("source_filter")

    node.query("DROP TABLE IF EXISTS es_source_filter_local")
    node.query(f"CREATE TABLE es_source_filter_local ENGINE = Memory AS SELECT _id, document FROM {table_function}")

    for columns in [
        "document.a.b",
        "document.a.b, document.a.c",
        "document.^a",
        "document.@a",
        "document.items",
        "document.items[].sku",
        "document.z",
    ]:
        query = "SELECT _id, {} FROM {} ORDER BY _id FORMAT TSV"
        assert node.query(query.format(columns, table_function)) == node.query(
            query.format(columns, "es_source_filter_local")
        ), columns

    query = "SELECT _id FROM {} WHERE document.a.b::Nullable(Int64) = 3 FORMAT TSV"
    assert node.query(query.format(table_function)) == node.query(query.format("es_source_filter_local")) == "2\n"

    query_id_path = f"source_filter_path_{uuid.uuid4()}"
    query_id_whole = f"source_filter_whole_{uuid.uuid4()}"
    node.query(f"SELECT document.a.b FROM {table_function} FORMAT Null", query_id=query_id_path)
    node.query(f"SELECT document FROM {table_function} FORMAT Null", query_id=query_id_whole)
    node.query("SYSTEM FLUSH LOGS query_log")
    bytes_path, bytes_whole = (
        int(
            node.query(
                "SELECT ProfileEvents['ReadWriteBufferFromHTTPBytes'] FROM system.query_log "
                f"WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
            )
        )
        for query_id in [query_id_path, query_id_whole]
    )
    assert bytes_whole - bytes_path > 100000, (bytes_path, bytes_whole)

    node.query("DROP TABLE es_source_filter_local")


def test_empty_index():
    create_index_with_documents("empty", [])
    table_function = elasticsearch_table_function("empty")
    assert node.query(f"SELECT count() FROM {table_function}") == "0\n"
    assert node.query(f"SELECT _id, document FROM {table_function}") == ""


def test_source_disabled():
    create_index_with_documents(
        "no_source",
        [{"id": 1}, {"id": 2}],
        mapping={"_source": {"enabled": False}},
    )
    table_function = elasticsearch_table_function("no_source")
    assert (
        node.query(f"SELECT _id, _index FROM {table_function} ORDER BY _id FORMAT TSV")
        == "1\tno_source\n2\tno_source\n"
    )


def test_query_composition():
    statuses = ["new", "paid", "shipped"]
    orders = [
        {"status": statuses[i % 3], "amount": i * 1.5 + 0.5, "user_id": i % 3 + 1}
        for i in range(10)
    ]
    create_index_with_documents("orders", orders)
    table_function = elasticsearch_table_function("orders")

    assert (
        node.query(
            f"SELECT document.status::String AS status, count() FROM {table_function} "
            "GROUP BY status ORDER BY status FORMAT TSV"
        )
        == "new\t4\npaid\t3\nshipped\t3\n"
    )

    assert node.query(f"SELECT sum(document.amount::Float64) FROM {table_function}") == "72.5\n"

    node.query("DROP TABLE IF EXISTS es_users")
    node.query("CREATE TABLE es_users (id UInt64, name String) ENGINE = MergeTree ORDER BY id")
    node.query("INSERT INTO es_users VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')")
    assert (
        node.query(
            f"SELECT u.name, count() FROM {table_function} AS e "
            "JOIN es_users AS u ON e.document.user_id::UInt64 = u.id "
            "GROUP BY u.name ORDER BY u.name FORMAT TSV"
        )
        == "alice\t4\nbob\t3\ncarol\t3\n"
    )
    node.query("DROP TABLE es_users")


def test_index_patterns():
    create_index_with_documents("idxform-a", [{"id": 1}, {"id": 2}])
    create_index_with_documents("idxform-b", [{"id": 3}, {"id": 4}, {"id": 5}])
    create_index_with_documents("idxform-old", [{"id": 6}])
    create_index_with_documents("other-nginx", [{"id": 7}])

    def count_documents(index_pattern):
        return node.query(f"SELECT count() FROM {elasticsearch_table_function(index_pattern)}")

    def index_names(index_pattern):
        return node.query(
            f"SELECT arraySort(groupUniqArray(_index)) FROM {elasticsearch_table_function(index_pattern)}"
        )

    assert count_documents("idxform-a") == "2\n"
    assert count_documents("idxform-*") == "6\n"
    assert index_names("idxform-*") == "['idxform-a','idxform-b','idxform-old']\n"
    assert count_documents("*-nginx") == "1\n"
    assert count_documents("idxform-a,idxform-b") == "5\n"
    assert count_documents("idxform-*,-idxform-old") == "5\n"
    assert index_names("idxform-*,-idxform-old") == "['idxform-a','idxform-b']\n"

    # Other tests leave indices behind, so `*` and `_all` are checked for a lower bound and for membership.
    for everything in ["*", "_all"]:
        assert (
            node.query(
                "SELECT count() >= 7, hasAll(groupUniqArray(_index), "
                "['idxform-a', 'idxform-b', 'idxform-old', 'other-nginx']) "
                f"FROM {elasticsearch_table_function(everything)}"
            )
            == "1\t1\n"
        )

    error = node.query_and_get_error(
        f"SELECT count() FROM {elasticsearch_table_function('nothing-*')}"
    )
    assert "index_not_found_exception" in error


def test_alias():
    create_index_with_documents("idxform-a", [{"id": 1}, {"id": 2}])
    create_index_with_documents("idxform-b", [{"id": 3}, {"id": 4}, {"id": 5}])
    elasticsearch_request(
        "POST",
        "/_aliases",
        json_body={
            "actions": [
                {"add": {"index": "idxform-a", "alias": "idxform-alias"}},
                {"add": {"index": "idxform-b", "alias": "idxform-alias"}},
            ]
        },
    )
    table_function = elasticsearch_table_function("idxform-alias")

    assert node.query(f"SELECT count() FROM {table_function}") == "5\n"
    assert (
        node.query(f"SELECT arraySort(groupUniqArray(_index)) FROM {table_function}")
        == "['idxform-a','idxform-b']\n"
    )

    elasticsearch_request(
        "POST",
        "/_aliases",
        json_body={"actions": [{"remove": {"index": "idxform-b", "alias": "idxform-alias"}}]},
    )
    assert node.query(f"SELECT count() FROM {table_function}") == "2\n"


DATA_STREAM_TIMESTAMP = "2026-01-01T00:00:00Z"


def delete_data_stream_if_exists(stream_name):
    base_url = elasticsearch_url_for_test_process()
    requests.delete(f"{base_url}/_data_stream/{stream_name}", auth=ELASTICSEARCH_CREDENTIALS)
    requests.delete(
        f"{base_url}/_index_template/{stream_name}-template", auth=ELASTICSEARCH_CREDENTIALS
    )


def append_to_data_stream(stream_name, documents):
    # A data stream accepts only the `create` action, and every document needs `@timestamp`.
    bulk_load_documents(
        stream_name,
        [
            ({"create": {}}, {"@timestamp": DATA_STREAM_TIMESTAMP, **document})
            for document in documents
        ],
    )


def create_data_stream_with_documents(stream_name, documents):
    delete_data_stream_if_exists(stream_name)
    elasticsearch_request(
        "PUT",
        f"/_index_template/{stream_name}-template",
        json_body={"index_patterns": [stream_name + "*"], "data_stream": {}, "priority": 500},
    )
    elasticsearch_request("PUT", f"/_data_stream/{stream_name}")
    append_to_data_stream(stream_name, documents)


def test_data_stream():
    create_data_stream_with_documents("idxform-stream", [{"id": 1}, {"id": 2}])
    table_function = elasticsearch_table_function("idxform-stream")

    assert node.query(f"SELECT count() FROM {table_function}") == "2\n"
    assert (
        node.query(f"SELECT DISTINCT startsWith(_index, '.ds-idxform-stream-') FROM {table_function}")
        == "1\n"
    )

    # After a rollover the stream spans two backing indices and one read covers both.
    elasticsearch_request("POST", "/idxform-stream/_rollover")
    append_to_data_stream("idxform-stream", [{"id": 3}, {"id": 4}, {"id": 5}])
    assert node.query(f"SELECT count(), uniqExact(_index) FROM {table_function}") == "5\t2\n"

    delete_data_stream_if_exists("idxform-stream")


def test_index_date_math():
    # Elasticsearch resolves `<name-{2001.01.01||/d-1d}>` to the computed date in the format yyyy.MM.dd; unlike `now`, a fixed anchor does not depend on the clock.
    create_index_with_documents("idxform-2001.01.01", [{"id": 1}, {"id": 2}, {"id": 3}])

    def count_documents(index_expression):
        return node.query(f"SELECT count() FROM {elasticsearch_table_function(index_expression)}")

    assert count_documents("<idxform-{2001.01.01}>") == "3\n"

    assert count_documents("<idxform-{2001.01.01||/d}>") == "3\n"
    error = node.query_and_get_error(
        f"SELECT count() FROM {elasticsearch_table_function('<idxform-{2001.01.01||/d-1d}>')}"
    )
    assert "index_not_found_exception" in error


def test_paging():
    create_index_with_documents("paging", [{"id": i} for i in range(10)])

    def table_function_with_page_size(page_size):
        return elasticsearch_table_function(
            "paging", extra_arguments=f"SETTINGS page_size = {page_size}"
        )

    def read_all_ids(page_size):
        return node.query(
            f"SELECT document.id FROM {table_function_with_page_size(page_size)} "
            "ORDER BY document.id::Int64 FORMAT TSV"
        )

    expected_ids = "".join(f"{i}\n" for i in range(10))
    assert read_all_ids(3) == expected_ids
    assert read_all_ids(100) == expected_ids
    assert (
        node.query(
            f"SELECT count(), sum(document.id::Int64) FROM {table_function_with_page_size(3)}"
        )
        == "10\t45\n"
    )

    error = node.query_and_get_error(
        f"SELECT _id FROM {table_function_with_page_size(10001)}"
    )
    assert "max_result_window" in error

    for number_of_shards in (1, 3):
        create_index_with_documents(
            "paging_many",
            [{"id": i} for i in range(1000)],
            number_of_shards=number_of_shards,
        )
        table_function = elasticsearch_table_function(
            "paging_many", extra_arguments="SETTINGS page_size = 7"
        )
        assert (
            node.query(
                f"SELECT count(), uniqExact(_id), sum(document.id::Int64) FROM {table_function}"
            )
            == "1000\t1000\t499500\n"
        )


def test_parallel_slices():
    # Two indices with a different number of shards, read as one: 4 shards in one point in time.
    create_index_with_documents(
        "slices_one_shard", [{"id": i} for i in range(500)], number_of_shards=1
    )
    create_index_with_documents(
        "slices_three_shards", [{"id": i} for i in range(500, 1500)], number_of_shards=3
    )
    table_function = elasticsearch_table_function(
        "slices_*", extra_arguments="SETTINGS page_size = 7"
    )

    slices = {}
    for streams in (1, 4):
        query_id = f"parallel_slices_{streams}_{uuid.uuid4()}"
        assert (
            node.query(
                "SELECT count(), uniqExact(_index, _id), uniqExact(document.id::Int64), sum(document.id::Int64) "
                f"FROM {table_function}",
                settings={"max_threads": 4, "elasticsearch_max_streams": streams},
                query_id=query_id,
            )
            == "1500\t1500\t1500\t1124250\n"
        ), streams

        node.query("SYSTEM FLUSH LOGS query_log")
        opened, slices[streams] = node.query(
            "SELECT ProfileEvents['ElasticsearchPointInTimeOpened'], ProfileEvents['ElasticsearchSlices'] "
            f"FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        ).split()
        assert opened == "1", streams

    # 1500 documents in slices of at most 4 pages are 54 slices, rounded up to a multiple of 4 shards.
    assert slices == {1: "1", 4: "56"}


def test_settings():
    create_index_with_documents("settings", [{"id": i} for i in range(5)])

    node.query("DROP TABLE IF EXISTS es_settings")
    node.query(
        f"CREATE TABLE es_settings {elasticsearch_engine('settings')} SETTINGS page_size = 2, keep_alive = 30"
    )
    create_statement = node.query("SHOW CREATE TABLE es_settings")
    assert "page_size = 2" in create_statement
    assert "keep_alive = 30" in create_statement
    assert node.query("SELECT count() FROM es_settings") == "5\n"

    error = node.query_and_get_error("ALTER TABLE es_settings MODIFY SETTING page_size = 4")
    assert "not supported" in error
    error = node.query_and_get_error("ALTER TABLE es_settings RESET SETTING page_size")
    assert "not supported" in error
    assert "page_size = 2" in node.query("SHOW CREATE TABLE es_settings")
    error = node.query_and_get_error("ALTER TABLE es_settings ADD COLUMN extra Int32")
    assert "not supported" in error

    node.query("DROP TABLE es_settings")


def test_query_argument():
    create_index_with_documents("dsl", [{"id": i} for i in range(10)])

    def query_argument(query_body):
        return f"query('{json.dumps(query_body)}')"

    def read_ids(table_function, where=""):
        return node.query(
            f"SELECT document.id FROM {table_function} {where} ORDER BY document.id::Int64 FORMAT TSV"
        )

    term_query = query_argument({"term": {"id": 3}})
    assert (
        read_ids(elasticsearch_table_function("dsl", extra_arguments=term_query)) == "3\n"
    )

    range_query = query_argument({"range": {"id": {"gte": 5}}})
    assert read_ids(
        elasticsearch_table_function("dsl", extra_arguments=range_query)
    ) == read_ids(elasticsearch_table_function("dsl"), where="WHERE document.id::Int64 >= 5")

    unknown_query = query_argument({"no_such_query": {}})
    error = node.query_and_get_error(
        f"SELECT count() FROM {elasticsearch_table_function('dsl', extra_arguments=unknown_query)}"
    )
    assert "parsing_exception" in error

    node.query("DROP TABLE IF EXISTS es_dsl")
    node.query(f"CREATE TABLE es_dsl {elasticsearch_engine('dsl', extra_arguments=term_query)}")
    assert read_ids("es_dsl") == "3\n"
    node.query("DROP TABLE es_dsl")

    assert read_ids(f"elasticsearch(es_simple, index = 'dsl', {term_query})") == "3\n"


def test_query_numeric_tokens():
    create_index_with_documents(
        "numeric_tokens",
        [{"key": "1.0"}] * 5 + [{"key": "1"}] * 2,
        mapping={"properties": {"key": {"type": "keyword"}}},
    )
    term_query = "query('" + json.dumps({"term": {"key": 1.0}}) + "')"
    table_function = elasticsearch_table_function("numeric_tokens", extra_arguments=term_query)

    assert node.query(f"SELECT count(), uniqExact(_id) FROM {table_function}") == "5\t5\n"


def test_table_engine():
    create_index_with_documents("engine", [{"id": i} for i in range(3)])
    new_document = '{"id": 4}'

    node.query("DROP TABLE IF EXISTS es_engine")
    node.query(f"CREATE TABLE es_engine {elasticsearch_engine('engine')}")
    create_statement = node.query("SHOW CREATE TABLE es_engine")
    assert elasticsearch_pass not in create_statement
    assert "[HIDDEN]" in create_statement
    assert "`document` JSON" in create_statement
    assert node.query("SELECT count() FROM es_engine") == "3\n"

    node.query("DETACH TABLE es_engine")
    node.query("ATTACH TABLE es_engine")
    assert node.query("SELECT count() FROM es_engine") == "3\n"

    error = node.query_and_get_error(f"INSERT INTO es_engine VALUES ('{new_document}')")
    assert "not supported" in error
    node.query("DROP TABLE es_engine")

    node.query("DROP TABLE IF EXISTS es_engine_from_function")
    node.query(f"CREATE TABLE es_engine_from_function AS {elasticsearch_table_function('engine')}")
    create_statement = node.query("SHOW CREATE TABLE es_engine_from_function")
    assert elasticsearch_pass not in create_statement
    assert "[HIDDEN]" in create_statement
    assert node.query("SELECT count() FROM es_engine_from_function") == "3\n"

    node.query("DETACH TABLE es_engine_from_function")
    node.query("ATTACH TABLE es_engine_from_function")
    assert node.query("SELECT count() FROM es_engine_from_function") == "3\n"
    node.query("DROP TABLE es_engine_from_function")

    error = node.query_and_get_error(
        f"INSERT INTO FUNCTION {elasticsearch_table_function('engine')} VALUES ('{new_document}')"
    )
    assert "not supported" in error


def test_table_function_table_survives_restart():
    create_index_with_documents("function_settings", [{"id": i} for i in range(5)])
    elasticsearch_request(
        "PUT", "/function_settings/_settings", json_body={"index": {"max_result_window": 3}}
    )

    error = node_without_flag.query_and_get_error(
        f"SELECT count() FROM {elasticsearch_table_function('function_settings')}"
    )
    assert "SUPPORT_IS_DISABLED" in error

    table_function = elasticsearch_table_function(
        "function_settings", extra_arguments="SETTINGS page_size = 2, keep_alive = 30"
    )
    node_without_flag.query("DROP TABLE IF EXISTS es_function_settings")
    node_without_flag.query(
        f"CREATE TABLE es_function_settings AS {table_function}",
        settings={"enable_elasticsearch": 1},
    )

    def check_table():
        create_statement = node_without_flag.query("SHOW CREATE TABLE es_function_settings")
        assert "page_size = 2" in create_statement
        assert "keep_alive = 30" in create_statement
        assert node_without_flag.query("SELECT count() FROM es_function_settings") == "5\n"

    check_table()
    node_without_flag.restart_clickhouse()
    check_table()

    node_without_flag.query("DROP TABLE es_function_settings")


def test_insert_select_into_local():
    create_index_with_documents("to_copy", [{"id": i} for i in range(10)])
    table_function = elasticsearch_table_function("to_copy")
    expected_ids = "".join(f"{i}\n" for i in range(10))

    node.query("DROP TABLE IF EXISTS es_local")
    node.query("CREATE TABLE es_local (doc JSON) ENGINE = Memory")
    node.query("DROP TABLE IF EXISTS es_source")
    node.query(f"CREATE TABLE es_source {elasticsearch_engine('to_copy')}")

    node.query("INSERT INTO es_local SELECT document FROM es_source")
    assert node.query("SELECT doc.id FROM es_local ORDER BY doc.id::Int64 FORMAT TSV") == expected_ids

    node.query("TRUNCATE TABLE es_local")
    node.query(f"INSERT INTO es_local SELECT document FROM {table_function}")
    assert node.query("SELECT doc.id FROM es_local ORDER BY doc.id::Int64 FORMAT TSV") == expected_ids

    node.query("DROP TABLE IF EXISTS es_local_with_ids")
    node.query(
        f"CREATE TABLE es_local_with_ids ENGINE = Memory AS SELECT document, _id FROM {table_function}"
    )
    assert node.query("SELECT count(), uniqExact(_id) FROM es_local_with_ids") == "10\t10\n"

    node.query("DROP TABLE es_local_with_ids")
    node.query("DROP TABLE es_source")
    node.query("DROP TABLE es_local")


def test_named_collection():
    create_index_with_documents("simple", [{"id": 1}, {"id": 2}])
    create_index_with_documents("other", [{"id": 1}, {"id": 2}, {"id": 3}])

    assert node.query("SELECT count() FROM elasticsearch(es_simple)") == "2\n"
    assert node.query("SELECT count() FROM elasticsearch(es_simple, index = 'other')") == "3\n"

    error = node.query_and_get_error(
        "SELECT count() FROM elasticsearch(es_simple, index = 'simple', index = 'other')"
    )
    assert "more than once" in error

    node.query("DROP TABLE IF EXISTS es_from_collection")
    node.query("DROP NAMED COLLECTION IF EXISTS es_dependency")
    node.query(
        "CREATE NAMED COLLECTION es_dependency AS "
        f"url = '{ELASTICSEARCH_URL_FOR_CLICKHOUSE}', index = 'other', {BASIC_AUTH_ARGUMENTS}"
    )
    node.query("CREATE TABLE es_from_collection ENGINE = Elasticsearch(es_dependency)")
    assert node.query("SELECT count() FROM es_from_collection") == "3\n"

    error = node.query_and_get_error("DROP NAMED COLLECTION es_dependency")
    assert "is used by tables" in error
    assert "es_from_collection" in error

    node.query("DROP TABLE es_from_collection")
    node.query("DROP NAMED COLLECTION es_dependency")


def test_auth():
    create_index_with_documents("auth", [{"id": 1}, {"id": 2}])

    def count_with_credentials(credentials):
        return node.query(
            f"SELECT count() FROM {elasticsearch_table_function('auth', credentials=credentials)}"
        )

    def error_with_credentials(credentials):
        return node.query_and_get_error(
            f"SELECT count() FROM {elasticsearch_table_function('auth', credentials=credentials)}"
        )

    assert count_with_credentials(BASIC_AUTH_ARGUMENTS) == "2\n"
    assert "401" in error_with_credentials(f"user = '{elasticsearch_user}', password = 'wrong'")
    assert "401" in error_with_credentials("")

    api_key = elasticsearch_request(
        "POST", "/_security/api_key", json_body={"name": "clickhouse_test"}
    )["encoded"]
    assert count_with_credentials(f"api_key = '{api_key}'") == "2\n"
    assert "401" in error_with_credentials("api_key = 'not-a-key'")


VERSION_PROXY_PORT = 9201


def set_version_proxy_root_reply(reply):
    node.exec_in_container(
        [
            "curl",
            "-sf",
            "-X",
            "POST",
            "-d",
            json.dumps(reply),
            f"http://127.0.0.1:{VERSION_PROXY_PORT}/_mock/root",
        ]
    )


def version_proxy_sorts():
    return json.loads(
        node.exec_in_container(
            ["curl", "-sf", f"http://127.0.0.1:{VERSION_PROXY_PORT}/_mock/sorts"]
        )
    )


def test_sort_depends_on_version():
    start_mock_servers(
        cluster,
        os.path.join(os.path.dirname(__file__), "mocks"),
        [("elasticsearch_version_proxy.py", "node", str(VERSION_PROXY_PORT))],
    )
    create_index_with_documents("version_proxy", [{"id": i} for i in range(1000)])

    table_function = (
        f"elasticsearch('http://127.0.0.1:{VERSION_PROXY_PORT}', 'version_proxy', "
        f"{BASIC_AUTH_ARGUMENTS}, SETTINGS page_size = 7)"
    )
    shard_doc = [{"_shard_doc": "asc"}]
    doc_and_shard_doc = [{"_doc": "asc"}, {"_shard_doc": "asc"}]

    for root_reply, expected_sort in (
        ({"version": "7.15.2"}, shard_doc),
        ({"version": "8.19.3"}, doc_and_shard_doc),
        ({"status": 403}, shard_doc),
    ):
        set_version_proxy_root_reply(root_reply)
        assert (
            node.query(f"SELECT count(_id), uniqExact(_id) FROM {table_function}")
            == "1000\t1000\n"
        ), root_reply
        sorts = version_proxy_sorts()
        assert sorts, root_reply
        assert all(sort == expected_sort for sort in sorts), (root_reply, sorts[0])

    set_version_proxy_root_reply({"version": "unknown"})
    assert "no valid version number" in node.query_and_get_error(
        f"SELECT count(_id) FROM {table_function}"
    )


def test_remote_errors():
    create_index_with_documents("errors", [{"id": 1}])

    error = node.query_and_get_error(
        f"SELECT count() FROM {elasticsearch_table_function('no_such_index')}"
    )
    assert "index_not_found_exception" in error

    unreachable = f"elasticsearch('http://elasticsearch1:1', 'errors', {BASIC_AUTH_ARGUMENTS})"
    error = node.query_and_get_error(
        f"SELECT count() FROM {unreachable}", settings={"http_max_tries": 1}
    )
    assert "Connection refused" in error

    error = node.query_and_get_error(
        f"SELECT _id FROM {elasticsearch_table_function('errors', extra_arguments='SETTINGS keep_alive = 90000')}"
    )
    assert "keep_alive" in error


def open_search_contexts():
    stats = elasticsearch_request("GET", "/_nodes/stats/indices/search")
    return sum(
        node_stats["indices"]["search"]["open_contexts"] for node_stats in stats["nodes"].values()
    )


def test_pit_closed_after_read():
    create_index_with_documents("pit", [{"id": i} for i in range(10)])
    contexts_before = open_search_contexts()

    assert (
        node.query(
            f"SELECT uniqExact(_id) FROM {elasticsearch_table_function('pit', extra_arguments='SETTINGS page_size = 3')}"
        )
        == "10\n"
    )

    # The point in time is closed by the client destructor, which runs after the query has returned.
    wait_condition(
        open_search_contexts,
        lambda contexts: contexts == contexts_before,
        max_attempts=50,
        delay=0.2,
    )
    assert (
        node.query(
            "SELECT value FROM system.events WHERE event = 'ElasticsearchPointInTimeCloseFailures'"
        )
        == ""
    )


FORBID_CONFIG = "/etc/clickhouse-server/config.d/http_forbid_headers.xml"
FORBID_PLACEHOLDER = "<header>X-Forbidden-Placeholder</header>"


def test_basic_auth_with_forbidden_authorization():
    # `user` and `password` are sent as Basic credentials in the `Authorization` header.
    create_index_with_documents("forbidden_authorization", [{"id": 1}])
    node.query("DROP TABLE IF EXISTS es_forbidden_authorization")
    node.query(f"CREATE TABLE es_forbidden_authorization {elasticsearch_engine('forbidden_authorization')}")
    try:
        assert node.query("SELECT count() FROM es_forbidden_authorization") == "1\n"
        node.replace_in_config(FORBID_CONFIG, FORBID_PLACEHOLDER, FORBID_PLACEHOLDER + "<header>Authorization</header>")
        node.query("SYSTEM RELOAD CONFIG")
        try:
            # The stored table still loads, but its reads do not send the credentials.
            node.query("DETACH TABLE es_forbidden_authorization")
            node.query("ATTACH TABLE es_forbidden_authorization")
            error = node.query_and_get_error("SELECT count() FROM es_forbidden_authorization")
            assert 'HTTP header "Authorization" is forbidden' in error, error
        finally:
            node.replace_in_config(FORBID_CONFIG, "<header>Authorization</header>", "")
            node.query("SYSTEM RELOAD CONFIG")
    finally:
        node.query("DROP TABLE IF EXISTS es_forbidden_authorization")


PUSHDOWN_MAPPING = {
    "runtime": {
        "hidden": {"type": "long", "script": {"source": "emit(2)"}},
        "obj": {
            "type": "composite",
            "script": {"source": "emit(['k': 2])"},
            "fields": {"k": {"type": "long"}},
        },
        "title.keyword": {"type": "keyword", "script": {"source": "emit('other')"}},
    },
    "properties": {
        "hidden": {"type": "long"},
        "obj": {"properties": {"k": {"type": "long"}, "z": {"type": "long"}}},
        "title": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
        "n": {"type": "long"},
        "k": {"type": "long"},
        "small": {"type": "integer"},
        "flag": {"type": "boolean"},
        "tag": {"type": "keyword"},
        "arr": {"type": "long"},
        "ts": {"type": "date"},
        "local_ts": {"type": "date"},
        "short_kw": {"type": "keyword", "ignore_above": 5},
        "messy": {"type": "long", "ignore_malformed": True},
        "body": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
        "norm": {"type": "keyword", "normalizer": "lowercase"},
        "noindex": {"type": "keyword", "index": False},
        "custom_date": {"type": "date", "format": "yyyy/MM/dd"},
        "nv": {"type": "keyword", "null_value": "NULL"},
        "nest": {"type": "nested", "properties": {"k": {"type": "keyword"}}},
    },
}

# The keys are the `_id` values: `create_index_with_documents` numbers the documents from 1.
PUSHDOWN_DOCUMENTS = {
    1: {"n": -1},
    2: {"n": 300},
    3: {"tag": "a", "n": 7, "k": 5, "small": 10, "ts": "2026-01-01T10:00:00.700Z"},
    4: {"flag": True},
    5: {"flag": False},
    6: {"tag": 5.0},
    7: {"tag": "5"},
    8: {"tag": ""},
    9: {"tag": "A"},
    10: {"tag": []},
    11: {"arr": []},
    12: {"arr": [None]},
    13: {"arr": 7},
    14: {"ts": "2026-01-01T10:00:00"},
    15: {"ts": "2026-02-01T00:00:00Z"},
    16: {"ts": "1900-01-01T00:00:00Z"},
    17: {"ts": 1767261600700},
    18: {"local_ts": "2026-01-01T10:00:00"},
    19: {"short_kw": "toolongvalue"},
    20: {"short_kw": "ok"},
    21: {"messy": True},
    22: {"body": "Hello World"},
    23: {"norm": "Abc"},
    24: {"noindex": "v"},
    25: {"custom_date": "2026/01/02"},
    26: {"nv": None},
    27: {"nv": "NULL"},
    28: {"hidden": 1},
    29: {"nest": {"k": "v"}},
    30: {"obj": {"k": 1, "z": 1}},
    31: {"title": "Hello"},
}


@pytest.fixture(scope="module")
def pushdown_index(started_cluster):
    index_name = "pushdown"
    create_index_with_documents(
        index_name, list(PUSHDOWN_DOCUMENTS.values()), mapping=PUSHDOWN_MAPPING
    )
    return index_name


def check_filter_pushdown(
    table_function, condition, pushed_filter, expected_ids, session_timezone="UTC"
):
    query = f"SELECT toUInt32(_id) AS id FROM {table_function} WHERE {condition} ORDER BY id"
    settings = {"session_timezone": session_timezone}

    for pushdown in [0, 1]:
        result = node.query(
            query, settings={**settings, "elasticsearch_filter_pushdown": pushdown}
        )
        ids = [int(line) for line in result.splitlines()]
        assert ids == expected_ids, f"{condition}, elasticsearch_filter_pushdown = {pushdown}"

    plan = node.query(
        f"EXPLAIN actions = 1 {query} FORMAT TSVRaw",
        settings={**settings, "elasticsearch_filter_pushdown": 1},
    )
    prefix = "Pushed filter: "
    pushed_filters = [
        json.loads(line.split(prefix, 1)[1]) for line in plan.splitlines() if prefix in line
    ]
    assert pushed_filters == ([pushed_filter] if pushed_filter else []), plan


def test_filter_pushdown_numbers(pushdown_index):
    table_function = elasticsearch_table_function(pushdown_index)

    check_filter_pushdown(
        table_function,
        condition="document.n::Int64 > 5",
        pushed_filter={"range": {"n": {"gt": 5}}},
        expected_ids=[2, 3],
    )

    # The constant is on the left, so the operator must be mirrored.
    check_filter_pushdown(
        table_function,
        condition="5 < document.n::Nullable(Int64)",
        pushed_filter={"range": {"n": {"gt": 5}}},
        expected_ids=[2, 3],
    )

    check_filter_pushdown(
        table_function,
        condition="document.small::Nullable(Int32) = 10",
        pushed_filter={"term": {"small": 10}},
        expected_ids=[3],
    )

    # The constant does not fit into the Elasticsearch type `integer`.
    check_filter_pushdown(
        table_function,
        condition="document.small::Nullable(Int64) = 10000000000",
        pushed_filter=None,
        expected_ids=[],
    )

    # `CAST` changes the value: -1 becomes 4294967295, and 300 becomes 44.
    check_filter_pushdown(
        table_function,
        condition="_id IN ('1', '2', '3') AND document.n::UInt32 > 100",
        pushed_filter={"ids": {"values": ["1", "2", "3"]}},
        expected_ids=[1, 2],
    )
    check_filter_pushdown(
        table_function,
        condition="_id IN ('1', '2', '3') AND document.n::Int8 = 44",
        pushed_filter={"ids": {"values": ["1", "2", "3"]}},
        expected_ids=[2],
    )

    check_filter_pushdown(
        table_function,
        condition="document.flag::Nullable(Bool) = true",
        pushed_filter={"term": {"flag": True}},
        expected_ids=[4],
    )

    # The cast to `Int64` drops the fraction of these constants.
    for condition, expected_ids in [
        ("document.n::Nullable(Int64) < toDecimal64('7.5', 1)", [1, 3]),
        ("document.n::Nullable(Int64) > toDecimal64('-1.5', 1)", [1, 2, 3]),
        ("document.n::Nullable(Int64) < toDateTime64('1970-01-01 00:00:07.5', 3)", [1, 3]),
        ("document.n::Int64 < toDecimal64('0.5', 1)", all_ids_except(2, 3)),
    ]:
        check_filter_pushdown(
            table_function, condition, pushed_filter=None, expected_ids=expected_ids
        )
    check_filter_pushdown(
        table_function,
        condition="document.n::Nullable(Int64) < toDecimal64('8', 1)",
        pushed_filter={"range": {"n": {"lt": 8}}},
        expected_ids=[1, 3],
    )


def all_ids_except(*excluded_ids):
    return [id for id in PUSHDOWN_DOCUMENTS if id not in excluded_ids]


def test_filter_pushdown_missing_field(pushdown_index):
    table_function = elasticsearch_table_function(pushdown_index)
    typed_k = elasticsearch_table_function(
        pushdown_index, extra_arguments="structure = 'document JSON(k Int64)'"
    )
    typed_nullable_k = elasticsearch_table_function(
        pushdown_index, extra_arguments="structure = 'document JSON(k Nullable(Int64))'"
    )

    check_filter_pushdown(
        typed_k,
        condition="document.k = 0",
        pushed_filter=None,
        expected_ids=all_ids_except(3),
    )
    # The typed path has already replaced the missing field with 0.
    check_filter_pushdown(
        typed_k,
        condition="document.k::Nullable(Int64) = 0",
        pushed_filter=None,
        expected_ids=all_ids_except(3),
    )
    check_filter_pushdown(
        typed_nullable_k,
        condition="document.k = 5",
        pushed_filter={"term": {"k": 5}},
        expected_ids=[3],
    )

    # A missing field is read as 0: `0 > 0` is false, but `0 >= 0` is true.
    check_filter_pushdown(
        table_function,
        condition="document.n::Int64 > 0",
        pushed_filter={"range": {"n": {"gt": 0}}},
        expected_ids=[2, 3],
    )
    check_filter_pushdown(
        table_function,
        condition="document.n::Int64 >= 0",
        pushed_filter=None,
        expected_ids=all_ids_except(1),
    )

    check_filter_pushdown(
        table_function,
        condition="10 > document.n::Int64",
        pushed_filter=None,
        expected_ids=all_ids_except(2),
    )
    # The same condition, but a missing field is `NULL` here.
    check_filter_pushdown(
        table_function,
        condition="document.n::Nullable(Int64) < 10",
        pushed_filter={"range": {"n": {"lt": 10}}},
        expected_ids=[1, 3],
    )
    check_filter_pushdown(
        table_function,
        condition="document.n::Int64 IN (7, 0)",
        pushed_filter=None,
        expected_ids=all_ids_except(1, 2),
    )

    typed_tag = elasticsearch_table_function(
        pushdown_index, extra_arguments="structure = 'document JSON(tag String)'"
    )
    check_filter_pushdown(
        typed_tag,
        condition="document.tag = ''",
        pushed_filter=None,
        expected_ids=all_ids_except(3, 6, 7, 9, 10),
    )
    check_filter_pushdown(
        table_function,
        condition="document.flag::Bool = false",
        pushed_filter=None,
        expected_ids=all_ids_except(4),
    )


def test_filter_pushdown_strings(pushdown_index):
    table_function = elasticsearch_table_function(pushdown_index)

    check_filter_pushdown(
        table_function,
        condition="document.tag::Nullable(String) = 'a'",
        pushed_filter={"term": {"tag": "a"}},
        expected_ids=[3],
    )
    check_filter_pushdown(
        table_function,
        condition="document.tag::Nullable(String) IN ('a', 'b')",
        pushed_filter={"terms": {"tag": ["a", "b"]}},
        expected_ids=[3],
    )
    check_filter_pushdown(
        table_function,
        condition="empty(document.tag::Nullable(String))",
        pushed_filter={"term": {"tag": ""}},
        expected_ids=[8],
    )

    # Elasticsearch indexes 5.0 as "5.0", but ClickHouse converts it to '5'.
    check_filter_pushdown(
        table_function,
        condition="document.tag::String = '5'",
        pushed_filter=None,
        expected_ids=[6, 7],
    )
    # `.:String` returns only JSON strings, and 5.0 is stored as `Float64`.
    check_filter_pushdown(
        table_function,
        condition="document.tag.:String = '5'",
        pushed_filter={"term": {"tag": "5"}},
        expected_ids=[7],
    )


def test_filter_pushdown_is_not_null(pushdown_index):
    table_function = elasticsearch_table_function(pushdown_index)

    # Elasticsearch does not index `[]` and `[null]`, but `CAST` converts them to non-empty strings.
    check_filter_pushdown(
        table_function,
        condition="isNotNull(document.tag::Nullable(String))",
        pushed_filter=None,
        expected_ids=[3, 6, 7, 8, 9, 10],
    )
    check_filter_pushdown(
        table_function,
        condition="isNotNull(document.tag.:String)",
        pushed_filter={"exists": {"field": "tag"}},
        expected_ids=[3, 7, 8, 9],
    )

    typed_nullable_tag = elasticsearch_table_function(
        pushdown_index, extra_arguments="structure = 'document JSON(tag Nullable(String))'"
    )
    # A typed path converts `[]` to a string too.
    check_filter_pushdown(
        typed_nullable_tag,
        condition="isNotNull(document.tag)",
        pushed_filter=None,
        expected_ids=[3, 6, 7, 8, 9, 10],
    )

    check_filter_pushdown(
        table_function,
        condition="isNotNull(document.arr::Nullable(String))",
        pushed_filter=None,
        expected_ids=[11, 12, 13],
    )
    check_filter_pushdown(
        table_function,
        condition="isNotNull(document.arr.:Int64)",
        pushed_filter={"exists": {"field": "arr"}},
        expected_ids=[13],
    )


def ts_range(**bounds):
    return {"range": {"ts": {**bounds, "format": "epoch_millis"}}}


def test_filter_pushdown_date_precision(pushdown_index):
    table_function = elasticsearch_table_function(pushdown_index)

    for session_timezone in ["UTC", "Etc/UTC"]:
        check_filter_pushdown(
            table_function,
            condition="document.ts::Nullable(DateTime64(3, 'UTC')) = '2026-01-01 10:00:00'",
            pushed_filter=ts_range(gte=1767261599999, lte=1767261600001),
            expected_ids=[14],
            session_timezone=session_timezone,
        )
    # A type without a time zone uses the session time zone.
    check_filter_pushdown(
        table_function,
        condition="document.ts::Nullable(DateTime64(3)) = '2026-01-01 10:00:00'",
        pushed_filter=ts_range(gte=1767261599999, lte=1767261600001),
        expected_ids=[14],
    )

    # ClickHouse drops the fraction of a second, so `10:00:00.700` is equal to `10:00:00`.
    check_filter_pushdown(
        table_function,
        condition="document.ts::Nullable(DateTime64(0, 'UTC')) = '2026-01-01 10:00:00'",
        pushed_filter=ts_range(gte=1767261599000, lte=1767261601000),
        expected_ids=[3, 14],
    )
    check_filter_pushdown(
        table_function,
        condition="document.ts::Nullable(DateTime64(1, 'UTC')) = '2026-01-01 10:00:00.75'",
        pushed_filter=ts_range(gte=1767261600600, lte=1767261600800),
        expected_ids=[3],
    )

    check_filter_pushdown(
        table_function,
        condition="document.ts::Nullable(DateTime64(3, 'UTC')) IN ('2026-01-01 10:00:00', '2026-02-01 00:00:00')",
        pushed_filter={
            "bool": {
                "should": [
                    ts_range(gte=1767261599999, lte=1767261600001),
                    ts_range(gte=1769903999999, lte=1769904000001),
                ],
                "minimum_should_match": 1,
            }
        },
        expected_ids=[14, 15],
    )
    check_filter_pushdown(
        table_function,
        condition="document.ts::Nullable(DateTime64(3, 'UTC')) < '1950-01-01 00:00:00'",
        pushed_filter=ts_range(lte=-631151999999),
        expected_ids=[16],
    )


def test_filter_pushdown_date_type(pushdown_index):
    table_function = elasticsearch_table_function(pushdown_index)
    typed_utc = elasticsearch_table_function(
        pushdown_index,
        extra_arguments="structure = 'document JSON(ts Nullable(DateTime64(3, \\'UTC\\')))'",
    )
    typed_without_time_zone = elasticsearch_table_function(
        pushdown_index, extra_arguments="structure = 'document JSON(ts Nullable(DateTime64(3)))'"
    )
    typed_date_time = elasticsearch_table_function(
        pushdown_index,
        extra_arguments="structure = 'document JSON(ts Nullable(DateTime(\\'UTC\\')))'",
    )

    # ClickHouse reads a date without a time zone in the session time zone before `CAST`,
    # and Elasticsearch reads it as UTC.
    check_filter_pushdown(
        table_function,
        condition="document.ts::Nullable(DateTime64(3, 'UTC')) < '2026-01-01 05:00:00'",
        pushed_filter=None,
        expected_ids=[14, 16],
        session_timezone="Asia/Tokyo",
    )
    check_filter_pushdown(
        table_function,
        condition="document.local_ts.:DateTime < toDateTime('2026-01-01 05:00:00', 'UTC')",
        pushed_filter=None,
        expected_ids=[18],
        session_timezone="Asia/Tokyo",
    )
    check_filter_pushdown(
        typed_without_time_zone,
        condition="document.ts = '2026-01-01 10:00:00'",
        pushed_filter=None,
        expected_ids=[14],
        session_timezone="Asia/Tokyo",
    )
    # A typed path uses the time zone of its type.
    check_filter_pushdown(
        typed_utc,
        condition="document.ts < '2026-01-01 05:00:00'",
        pushed_filter=ts_range(lte=1767243600001),
        expected_ids=[16],
        session_timezone="Asia/Tokyo",
    )

    # The typed path reads a date without a time zone as Tokyo time, and `CAST` does not change this.
    typed_tokyo = elasticsearch_table_function(
        pushdown_index,
        extra_arguments="structure = 'document JSON(ts Nullable(DateTime64(3, \\'Asia/Tokyo\\')))'",
    )
    check_filter_pushdown(
        typed_tokyo,
        condition="document.ts::Nullable(DateTime64(3, 'UTC')) < '2026-01-01 05:00:00'",
        pushed_filter=None,
        expected_ids=[14, 16],
    )

    # The year 1900 does not fit into `DateTime` and becomes 2036.
    check_filter_pushdown(
        table_function,
        condition="document.ts::Nullable(DateTime('UTC')) > '2030-01-01 00:00:00'",
        pushed_filter=None,
        expected_ids=[16, 17],
    )
    check_filter_pushdown(
        typed_date_time,
        condition="document.ts = '2026-01-01 10:00:00'",
        pushed_filter=ts_range(gte=1767261599000, lte=1767261601000),
        expected_ids=[3, 14],
    )


def test_filter_pushdown_mapping_parameters(pushdown_index):
    table_function = elasticsearch_table_function(pushdown_index)

    # `ignore_above` is 5: the value of document 19 is not indexed.
    check_filter_pushdown(
        table_function,
        condition="document.short_kw::Nullable(String) = 'toolongvalue'",
        pushed_filter=None,
        expected_ids=[19],
    )
    check_filter_pushdown(
        table_function,
        condition="isNotNull(document.short_kw.:String)",
        pushed_filter=None,
        expected_ids=[19, 20],
    )
    check_filter_pushdown(
        table_function,
        condition="document.short_kw::Nullable(String) = 'ok'",
        pushed_filter={"term": {"short_kw": "ok"}},
        expected_ids=[20],
    )

    # `true` is malformed for `long`, but ClickHouse converts it to 1.
    check_filter_pushdown(
        table_function,
        condition="document.messy::Nullable(Int64) > 0",
        pushed_filter={
            "bool": {
                "should": [{"range": {"messy": {"gt": 0}}}, {"term": {"_ignored": "messy"}}],
                "minimum_should_match": 1,
            }
        },
        expected_ids=[21],
    )

    check_filter_pushdown(
        table_function,
        condition="document.body::Nullable(String) = 'Hello World'",
        pushed_filter={"term": {"body.keyword": "Hello World"}},
        expected_ids=[22],
    )
    # Elasticsearch also returns document 26, where `null` is indexed as "NULL".
    check_filter_pushdown(
        table_function,
        condition="document.nv::Nullable(String) = 'NULL'",
        pushed_filter={"term": {"nv": "NULL"}},
        expected_ids=[27],
    )

    # The normalizer indexes "Abc" as "abc".
    check_filter_pushdown(
        table_function,
        condition="document.norm::Nullable(String) = 'Abc'",
        pushed_filter=None,
        expected_ids=[23],
    )
    # The field has `index: false`.
    check_filter_pushdown(
        table_function,
        condition="document.noindex::Nullable(String) = 'v'",
        pushed_filter=None,
        expected_ids=[24],
    )
    # The date format is not a standard one.
    check_filter_pushdown(
        table_function,
        condition="document.custom_date::Nullable(DateTime64(3, 'UTC')) = '2026-01-02 00:00:00'",
        pushed_filter=None,
        expected_ids=[25],
    )
    # The runtime field with the same name hides the indexed value, and it is always 2.
    check_filter_pushdown(
        table_function,
        condition="document.hidden::Nullable(Int64) = 1",
        pushed_filter=None,
        expected_ids=[28],
    )
    # The composite runtime field hides `obj.k`, but not `obj.z`.
    check_filter_pushdown(
        table_function,
        condition="document.obj.k::Nullable(Int64) = 1",
        pushed_filter=None,
        expected_ids=[30],
    )
    check_filter_pushdown(
        table_function,
        condition="document.obj.z::Nullable(Int64) = 1",
        pushed_filter={"term": {"obj.z": 1}},
        expected_ids=[30],
    )
    # The runtime field hides the multi-field `title.keyword`.
    check_filter_pushdown(
        table_function,
        condition="document.title::Nullable(String) = 'Hello'",
        pushed_filter=None,
        expected_ids=[31],
    )
    # A usual query does not find the fields of `nested` objects.
    check_filter_pushdown(
        table_function,
        condition="document.nest.k::Nullable(String) = 'v'",
        pushed_filter=None,
        expected_ids=[29],
    )


def test_filter_pushdown_logical_operators(pushdown_index):
    table_function = elasticsearch_table_function(pushdown_index)

    # The second branch cannot be pushed down, and only it matches document 9.
    check_filter_pushdown(
        table_function,
        condition="document.tag::Nullable(String) = 'a' OR lower(document.tag::String) = 'a'",
        pushed_filter=None,
        expected_ids=[3, 9],
    )

    # The condition becomes `k < 5`, which is true for a missing field.
    check_filter_pushdown(
        table_function,
        condition="NOT (document.k::Int64 >= 5)",
        pushed_filter=None,
        expected_ids=all_ids_except(3),
    )
    check_filter_pushdown(
        table_function,
        condition="NOT (document.k::Nullable(Int64) < 5)",
        pushed_filter={"range": {"k": {"gte": 5}}},
        expected_ids=[3],
    )

    # `indexHint` does not filter rows.
    check_filter_pushdown(
        table_function,
        condition="indexHint(document.tag::Nullable(String) = 'a')",
        pushed_filter=None,
        expected_ids=all_ids_except(),
    )


def test_filter_pushdown_metadata_fields(pushdown_index):
    table_function = elasticsearch_table_function(pushdown_index)

    check_filter_pushdown(
        table_function,
        condition=f"_index = '{pushdown_index}'",
        pushed_filter={"term": {"_index": pushdown_index}},
        expected_ids=all_ids_except(),
    )
    check_filter_pushdown(
        table_function,
        condition="_id IN ('1', '3')",
        pushed_filter={"ids": {"values": ["1", "3"]}},
        expected_ids=[1, 3],
    )


def test_filter_pushdown_different_mappings():
    documents = [{"x": {"k": "v"}}]
    fields = {"properties": {"k": {"type": "keyword"}}}
    create_index_with_documents(
        "pushdown_object", documents, mapping={"properties": {"x": fields}}
    )
    create_index_with_documents(
        "pushdown_nested", documents, mapping={"properties": {"x": {"type": "nested", **fields}}}
    )
    condition = "document.x.k::Nullable(String) = 'v'"

    check_filter_pushdown(
        elasticsearch_table_function("pushdown_object"),
        condition,
        pushed_filter={"term": {"x.k": "v"}},
        expected_ids=[1],
    )
    # The filter would lose the document of `pushdown_nested`.
    check_filter_pushdown(
        elasticsearch_table_function("pushdown_*"),
        condition,
        pushed_filter=None,
        expected_ids=[1, 1],
    )


def test_filter_pushdown_disabled_mapping():
    create_index_with_documents(
        "disabled_mapping",
        [{"s": "hello"}],
        mapping={"enabled": False, "properties": {"s": {"type": "keyword"}}},
    )
    check_filter_pushdown(
        elasticsearch_table_function("disabled_mapping"),
        condition="document.s::Nullable(String) = 'hello'",
        pushed_filter=None,
        expected_ids=[1],
    )


def test_filter_pushdown_with_query_argument(pushdown_index):
    # Document 2 matches only the pushed filter.
    check_filter_pushdown(
        elasticsearch_table_function(
            pushdown_index, extra_arguments="""query('{"term": {"tag": "a"}}')"""
        ),
        condition="document.n::Nullable(Int64) > 5",
        pushed_filter={"range": {"n": {"gt": 5}}},
        expected_ids=[3],
    )


def test_filter_pushdown_reduces_read_rows(pushdown_index):
    query = (
        f"SELECT _id FROM {elasticsearch_table_function(pushdown_index)} "
        "WHERE document.tag::Nullable(String) = 'a' FORMAT JSON"
    )

    def documents_read_from_elasticsearch(pushdown):
        result = node.query(query, settings={"elasticsearch_filter_pushdown": pushdown})
        # `rows_read` is counted before the `WHERE` of ClickHouse.
        return json.loads(result)["statistics"]["rows_read"]

    assert documents_read_from_elasticsearch(pushdown=0) == len(PUSHDOWN_DOCUMENTS)
    assert documents_read_from_elasticsearch(pushdown=1) == 1
