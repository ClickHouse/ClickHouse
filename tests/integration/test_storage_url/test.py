import io
import pytest
import time
import uuid
import os
import json

from helpers.cluster import ClickHouseCluster
from helpers.database_disk import read_metadata, replace_text_in_metadata
from helpers.test_tools import TSV, assert_eq_with_retry
from helpers.mock_servers import start_mock_servers

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/conf.xml", "configs/named_collections.xml", "configs/query_log.xml"],
    user_configs=["configs/users.xml"],
    with_nginx=True,
    with_minio=True,
    stay_alive=True,
)
# The worker of `test_cluster_node2`; `forbidden_authorization` changes only node1's configuration.
node2 = cluster.add_instance("node2", main_configs=["configs/conf.xml"])

@pytest.fixture(scope="module", autouse=True)
def setup_node():
    try:
        cluster.start()
        start_mock_servers(
            cluster,
            os.path.dirname(__file__),
            [
                ("index_pages_server.py", "resolver", 8087),
                ("index_pages_server_redirect_target.py", "resolver", 8088),
            ],
        )
        node1.query(
            "insert into table function url(url1) partition by column3 values (1, 2, 3), (3, 2, 1), (1, 3, 2)"
        )
        yield
    finally:
        cluster.shutdown()


def reset_index_page_server_stats(port=8087):
    resolver_id = cluster.get_container_id("resolver")
    cluster.exec_in_container(
        resolver_id,
        ["curl", "-s", f"http://localhost:{port}/__reset__"],
    )


def get_index_page_server_stats(port=8087):
    resolver_id = cluster.get_container_id("resolver")
    return json.loads(
        cluster.exec_in_container(
            resolver_id,
            ["curl", "-s", f"http://localhost:{port}/__stats__"],
        )
    )


def server_part_of_error(error):
    # The client appends "(query: ...)" with the query text as sent, credentials included.
    return error.split("(query: ")[0]


def test_partition_by():
    result = node1.query(
        "select * from url('http://nginx:80/test_1', 'TSV', 'column1 UInt32, column2 UInt32, column3 UInt32')"
    )
    assert result.strip() == "3\t2\t1"
    result = node1.query(
        "select * from url('http://nginx:80/test_2', 'TSV', 'column1 UInt32, column2 UInt32, column3 UInt32')"
    )
    assert result.strip() == "1\t3\t2"
    result = node1.query(
        "select * from url('http://nginx:80/test_3', 'TSV', 'column1 UInt32, column2 UInt32, column3 UInt32')"
    )
    assert result.strip() == "1\t2\t3"


def test_url_cluster():
    result = node1.query(
        "select * from urlCluster('test_cluster_two_shards', 'http://nginx:80/test_1', 'TSV', 'column1 UInt32, column2 UInt32, column3 UInt32')"
    )
    assert result.strip() == "3\t2\t1"
    result = node1.query(
        "select * from urlCluster('test_cluster_two_shards', 'http://nginx:80/test_2', 'TSV', 'column1 UInt32, column2 UInt32, column3 UInt32')"
    )
    assert result.strip() == "1\t3\t2"
    result = node1.query(
        "select * from urlCluster('test_cluster_two_shards', 'http://nginx:80/test_3', 'TSV', 'column1 UInt32, column2 UInt32, column3 UInt32')"
    )
    assert result.strip() == "1\t2\t3"


def test_url_cluster_rejects_url_wildcard_from_index_pages():
    error = node1.query_and_get_error(
        "SELECT count() FROM urlCluster('test_cluster_two_shards', "
        "'http://resolver:8087/data/**/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert "`urlCluster` does not support wildcard expansion from HTTP index pages" in error


def test_url_cluster_secure():
    query_id = f"{uuid.uuid4()}"

    METADATA_SERVER_HOSTNAME = "node_imds"
    METADATA_SERVER_PORT = 8080
    url = f"http://adminka:secretPasswordick@{METADATA_SERVER_HOSTNAME}:{METADATA_SERVER_PORT}"
    node1.query(
        f"CREATE TABLE leaked_secret_test (column1 UInt32, column2 UInt32, column3 UInt32) ENGINE = URL('{url}', 'TSV')",
        query_id=query_id
    )
    node1.query("SYSTEM FLUSH LOGS")

    result = node1.query(
        f"select query from clusterAllReplicas(test_cluster_one_shard_three_replicas_localhost,system.query_log) where query_id='{query_id}'"
    )

    assert 'leaked_secret_test' in result
    assert 'secretPasswordick' not in result

    node1.query("DROP TABLE leaked_secret_test")

def test_url_cluster_with_named_collection():
    result = node1.query(
        "select * from urlCluster(test_cluster_one_shard_three_replicas_localhost, test_url)"
    )
    assert result.strip() == "3\t2\t1"

    result = node1.query(
        "select * from urlCluster(test_cluster_one_shard_three_replicas_localhost, test_url, structure='auto')"
    )
    assert result.strip() == "3\t2\t1"


def test_url_wildcard_from_index_pages():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/**/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "12"


def test_url_wildcard_schema_inference():
    result = node1.query(
        "DESCRIBE TABLE url('http://resolver:8087/data/**/part*.tsv', 'TSV')"
    )
    assert result == TSV([["c1", "Nullable(Int64)"]])

    result = node1.query(
        "SELECT sum(c1) FROM url('http://resolver:8087/data/**/part*.tsv', 'TSV')"
    )
    assert result.strip() == "12"


def test_url_wildcard_schema_inference_checks_headers_before_reading():
    reset_index_page_server_stats()

    error = node1.query_and_get_error(
        "DESCRIBE TABLE url("
        "'http://resolver:8087/data/**/part*.tsv', "
        "'TSV', "
        "headers('X-Forbidden-Url-Wildcard'='1'))"
    )
    assert "HTTP header" in error
    assert "X-Forbidden-Url-Wildcard" in error
    assert "http_forbid_headers" in error

    stats = get_index_page_server_stats()
    assert stats == {}


def test_url_wildcard_engine_checks_headers_before_reading():
    reset_index_page_server_stats()

    node1.query("DROP TABLE IF EXISTS url_wildcard_engine_forbidden_header")
    error = node1.query_and_get_error(
        "CREATE TABLE url_wildcard_engine_forbidden_header "
        "ENGINE = URL("
        "'http://resolver:8087/data/**/part*.tsv', "
        "'TSV', "
        "headers('X-Forbidden-Url-Wildcard'='1'))"
    )
    assert "HTTP header" in error
    assert "X-Forbidden-Url-Wildcard" in error
    assert "http_forbid_headers" in error

    # The header filter must be enforced before schema/format inference reads any index page.
    stats = get_index_page_server_stats()
    assert stats == {}


def test_url_engine_persists_inferred_format_with_compression_argument():
    table_name = "url_engine_auto_format_with_compression"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    try:
        node1.query(
            f"CREATE TABLE {table_name} (x UInt64) "
            "ENGINE = URL('http://resolver:8087/data/2025/part1.tsv', 'auto', 'none')"
        )

        result = node1.query(f"SELECT sum(x) FROM {table_name}")
        assert result.strip() == "3"

        # `SHOW CREATE TABLE` without an explicit format is returned as `TabSeparated`, which escapes
        # the single quotes (`'` becomes `\'`). Use `TSVRaw` so the create statement is returned verbatim
        # and the positional `format`/`compression` arguments can be matched as written.
        create_query = node1.query(f"SHOW CREATE TABLE {table_name} FORMAT TSVRaw")
        assert "'auto', 'none'" not in create_query
        assert "'TSV', 'none'" in create_query
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table_name}")


def test_url_wildcard_time_virtual_column_is_null_without_last_modified():
    # The mock index server never sends a `Last-Modified` header, so the modification time is
    # unknown and `_time` must be reported as NULL rather than the default epoch `1970-01-01`.
    result = node1.query(
        "SELECT any(_time) IS NULL "
        "FROM url('http://resolver:8087/data/**/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "1"


def test_url_wildcard_size_virtual_column():
    result = node1.query(
        "SELECT sum(size) FROM ("
        "SELECT _file, any(_size) AS size "
        "FROM url('http://resolver:8087/data/**/part*.tsv', 'TSV', 'x UInt64') "
        "GROUP BY _file)"
    )
    assert result.strip() == "8"


def test_url_wildcard_body_without_content_length():
    result = node1.query(
        "SELECT sum(x) "
        "FROM url('http://resolver:8087/data/no_content_length_get/**/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "29"


def test_url_wildcard_unknown_size_virtual_column():
    result = node1.query(
        "SELECT sum(x), any(_size) IS NULL "
        "FROM url('http://resolver:8087/data/unknown_size/**/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "31\t1"


def test_url_wildcard_headers_virtual_column():
    result = node1.query(
        "SELECT sum(length(mapKeys(_headers))) "
        "FROM url('http://resolver:8087/data/**/part*.tsv', 'TSV', 'x UInt64') "
    )
    assert int(result.strip()) > 0


def test_url_wildcard_empty_listing():
    result = node1.query(
        "SELECT count() FROM url('http://resolver:8087/data/empty/**/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "0"


def test_url_wildcard_missing_listing():
    error = node1.query_and_get_error(
        "SELECT count() FROM url('http://resolver:8087/missing/**/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert "There is no path" in error


def test_url_wildcard_oversize_index_page():
    error = node1.query_and_get_error(
        "SELECT count() FROM url('http://user:pass@resolver:8087/data/oversize/**/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert "exceeds max_http_index_page_size" in error
    server_error = server_part_of_error(error)
    assert "user:pass@" not in server_error
    assert "'http://[HIDDEN]@resolver:8087/data/oversize/'" in server_error


def test_url_wildcard_query_fragment_matching():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/query/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "6"


def test_url_wildcard_falls_back_to_plain_url_scan_when_href_links_are_invalid():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/invalid_href_fallback/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "12"


def test_url_wildcard_reads_files_when_head_is_not_supported():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/head_fallback/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "7"


def test_url_wildcard_with_headers():
    result = node1.query(
        "SELECT sum(x) FROM url("
        "'http://resolver:8087/data/headers/**/part*.tsv', "
        "'TSV', "
        "'x UInt64', "
        "headers('X-Test-Header'='1'))"
    )
    assert result.strip() == "15"


def test_url_wildcard_with_all_positional_args_and_headers():
    # Regression: the wildcard path used to validate the raw argument count before stripping the
    # optional `headers(...)` argument, so a full positional signature plus `headers(...)` was
    # wrongly rejected with NUMBER_OF_ARGUMENTS_DOESNT_MATCH even though the plain `url` path
    # accepts it. Here url + format + structure + compression + headers = 5 AST children.
    result = node1.query(
        "SELECT sum(x) FROM url("
        "'http://resolver:8087/data/headers/**/part*.tsv', "
        "'TSV', "
        "'x UInt64', "
        "'none', "
        "headers('X-Test-Header'='1'))"
    )
    assert result.strip() == "15"


def test_url_wildcard_expands_query_templates():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/**/part*.tsv?x={1,2}', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "24"


def test_url_wildcard_expands_address_templates():
    result = node1.query(
        "SELECT sum(x) FROM url('http://{resolver,resolver}:8087/data/source_query/**/part*.tsv?token=abc', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "26"


def test_url_wildcard_combines_address_templates_failover_options_and_globs():
    result = node1.query(
        "SELECT sum(x) FROM url('http://{resolver,resolver}:8087/data/source_query/**/part*.tsv?token={bad|abc}', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "26"


def test_url_wildcard_expands_numeric_ranges_with_index_pages():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/range/**/part{1..2}.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "30"


def test_url_wildcard_glob_patterns_with_recursive_index_pages():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/recursive_glob/**/part{a,b}.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "3"

    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/recursive_glob/**/part{1..2}.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "30"


def test_url_wildcard_question_mark_is_not_path_glob():
    error = node1.query_and_get_error(
        "SELECT count() FROM url('http://resolver:8087/data/glob/part?.tsv', 'TSV', 'x UInt64')"
    )
    assert "No such file" in error or "HTTP status code: 404" in error


def test_url_wildcard_rejects_invalid_url_template_range():
    error = node1.query_and_get_error(
        "SELECT count() FROM url('http://resolver:8087/data/range/**/part*.tsv?x={a..2}', 'TSV', 'x UInt64')"
    )
    assert "Incorrect left number" in error


def test_url_wildcard_glob_patterns():
    # '?' is reserved in URLs as a query delimiter, so use '*' to cover wildcard matching in URL paths.
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/glob/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "15"

    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/glob/part{a,b,c}.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "6"

    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/glob/part{1..2}.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "9"


def test_url_wildcard_deduplicates_normalized_links():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/duplicates/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "9"


def test_url_wildcard_listing_order():
    # The HTML index lists `a/` before `b/`, so recursive `**` expansion must read
    # `a/part1.tsv` (10) before `b/part1.tsv` (20). Read single-threaded so the output
    # order reflects the listing order (`glob_expansion_max_elements` is a hard limit
    # that now raises an exception when exceeded, so it can no longer be used to
    # truncate the listing to its first element).
    result = node1.query(
        "SELECT groupArray(x) FROM url('http://resolver:8087/data/order/**/part*.tsv', 'TSV', 'x UInt64') "
        "SETTINGS max_threads=1, max_download_threads=1"
    )
    assert result.strip() == "[10,20]"


def test_url_wildcard_normalizes_leading_slashes():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087///data/**/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "12"


def test_url_wildcard_uses_head_for_metadata_probe():
    reset_index_page_server_stats()

    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/2025/part*.tsv', 'TSV', 'x UInt64') "
        "SETTINGS use_hive_partitioning=0"
    )
    assert result.strip() == "12"

    stats = get_index_page_server_stats()
    assert stats["HEAD /data/2025/part1.tsv"] == 1
    assert stats["HEAD /data/2025/part2.tsv"] == 1
    assert stats["GET /data/2025/part1.tsv"] == 1
    assert stats["GET /data/2025/part2.tsv"] == 1


def test_url_wildcard_resets_headers_between_files():
    result = node1.query(
        "SELECT _file, any(_headers['X-Source-File']), any(_headers['X-Probe-Method']) "
        "FROM url('http://resolver:8087/data/mixed_headers/part*.tsv', 'TSV', 'x UInt64') "
        "GROUP BY _file "
        "ORDER BY _file"
    )
    assert result == "part1.tsv\tpart1.tsv\tGET\npart2.tsv\tpart2.tsv\tGET\n"


def test_url_wildcard_headers_are_not_read_from_page_cache():
    reset_index_page_server_stats()

    warmup_result = node1.query(
        "SELECT sum(x), countIf(_etag = 'mixed-part1.tsv'), countIf(_etag = 'mixed-part2.tsv') "
        "FROM url('http://resolver:8087/data/mixed_headers/part*.tsv', 'TSV', 'x UInt64') "
        "SETTINGS use_page_cache_for_object_storage=1"
    )
    assert warmup_result == "3\t1\t1\n"

    result = node1.query(
        "SELECT _file, any(_headers['X-Source-File']), any(_headers['X-Probe-Method']) "
        "FROM url('http://resolver:8087/data/mixed_headers/part*.tsv', 'TSV', 'x UInt64') "
        "GROUP BY _file "
        "ORDER BY _file "
        "SETTINGS use_page_cache_for_object_storage=1"
    )
    assert result == "part1.tsv\tpart1.tsv\tGET\npart2.tsv\tpart2.tsv\tGET\n"

    stats = get_index_page_server_stats()
    assert stats["GET /data/mixed_headers/part1.tsv"] == 2
    assert stats["GET /data/mixed_headers/part2.tsv"] == 2


def test_url_wildcard_page_cache_uses_web_source_identity():
    # The two web sources (`?shard=0` / `?shard=1`) expose the same object path (`part.tsv`) with the
    # same ETag but different contents. With `use_page_cache_for_object_storage`, the page cache must
    # key on the web source identity (the shard's base URL and query), otherwise the second shard would
    # be served the first shard's cached page (the path and ETag collide) and the sum would be wrong.
    result = node1.query(
        "SELECT sum(x) FROM url('"
        "http://resolver:8087/data/page_cache_identity/part*.tsv?shard={0,1}', "
        "'TSV', 'x UInt64') "
        "SETTINGS use_page_cache_for_object_storage=1"
    )
    assert result.strip() == "303"


def test_url_wildcard_limits_directory_traversal():
    error = node1.query_and_get_error(
        "SELECT count() FROM url('http://resolver:8087/data/deep/**/part*.tsv', 'TSV', 'x UInt64') "
        "SETTINGS url_wildcard_max_directories_to_read=3"
    )
    assert "Too many directories while expanding URL wildcard" in error
    assert "url_wildcard_max_directories_to_read" in error


def test_url_wildcard_ignores_apache_sort_links():
    # An Apache `mod_autoindex` page exposes ordering anchors such as `?C=N;O=D` that resolve to the
    # current listing directory with only a different query. They must not be expanded as child
    # directories: otherwise recursive expansion re-fetches the same page and exhausts the directory
    # budget. With a tight budget the real files are still listed and read.
    # With the fix only `apache_sort/` and `subdir/` are listed (2 directories). Without it, the three
    # ordering anchors are also followed as directories, exceeding this tight budget.
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/apache_sort/**/part*.tsv', 'TSV', 'x UInt64') "
        "SETTINGS url_wildcard_max_directories_to_read=3"
    )
    assert result.strip() == "18"


def test_url_wildcard_preserves_index_entry_query():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/query_override/part*.tsv?x=1', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "6"


def test_url_wildcard_file_filter_uses_visible_file_name():
    result = node1.query(
        "SELECT _file, sum(x) FROM url('http://resolver:8087/data/query_override/part*.tsv?x=1', 'TSV', 'x UInt64') "
        "WHERE _file = 'part1.tsv' GROUP BY _file"
    )
    assert result == "part1.tsv\t6\n"


def test_url_wildcard_path_filter_uses_visible_path():
    visible_path = node1.query(
        "SELECT DISTINCT _path FROM url('http://resolver:8087/data/query_override/part*.tsv?x=1', 'TSV', 'x UInt64')"
    ).strip()
    assert visible_path != ""
    result = node1.query(
        "SELECT _path, sum(x) FROM url('http://resolver:8087/data/query_override/part*.tsv?x=1', 'TSV', 'x UInt64') "
        f"WHERE _path = '{visible_path}' GROUP BY _path"
    )
    assert result == f"{visible_path}\t6\n"


def test_url_wildcard_preserves_query_for_directory_listing():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/query_directory/**/part*.tsv', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "11"


def test_url_wildcard_preserves_source_query_for_directory_listing():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/source_query/**/part*.tsv?token=abc', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "13"


def test_url_wildcard_deduplicates_after_source_query_inheritance():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/source_query_duplicate/**/part*.tsv?token=abc', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "17"


def test_url_wildcard_deduplicates_after_successful_failover_query_inheritance():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/source_query_duplicate/**/part*.tsv?token={fail|abc}', "
        "'TSV', 'x UInt64')"
    )
    assert result.strip() == "17"


def test_url_wildcard_preserves_failover_options():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/source_query/**/part*.tsv?token={bad|abc}', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "13"


def test_url_wildcard_failover_resets_credentials():
    result = node1.query(
        "SELECT sum(x) FROM url('http://{user:pass@resolver:8087|resolver:8087}/data/auth_failover/part*.tsv', "
        "'TSV', 'x UInt64')"
    )
    assert result.strip() == "23"


def test_url_wildcard_archive_metadata_uses_shard_identity():
    result = node1.query(
        "SELECT sum(x) FROM url('"
        "http://resolver:8087/data/archive_identity/archive*.zip?shard={0,1} :: value.tsv', "
        "'TSV', 'x UInt64')"
    )
    assert result.strip() == "303"


def test_url_wildcard_rejects_unknown_size_archive():
    error = node1.query_and_get_error(
        "SELECT sum(x) FROM url('"
        "http://resolver:8087/data/unknown_size_archive/archive*.zip :: value.tsv', "
        "'TSV', 'x UInt64')"
    )
    assert "Cannot read archive" in error
    assert "size is unknown" in error


def test_url_wildcard_ignores_failed_failover_option_after_success():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/source_query/**/part*.tsv?token={fail|abc}', 'TSV', 'x UInt64')"
    )
    assert result.strip() == "13"


def test_url_wildcard_does_not_ignore_missing_shard():
    error = node1.query_and_get_error(
        "SELECT sum(x) FROM url('"
        "http://resolver:8087/data/source_query/**/part*.tsv?token={bad,abc}', "
        "'TSV', 'x UInt64')"
    )
    assert "There is no path" in error


def test_url_engine_wildcard_preserves_failover_options():
    table_name = "url_wildcard_failover"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    try:
        node1.query(
            f"CREATE TABLE {table_name} (x UInt64) "
            "ENGINE = URL('http://resolver:8087/data/source_query/**/part*.tsv?token={bad|abc}', 'TSV')"
        )
        result = node1.query(f"SELECT sum(x) FROM {table_name}")
        assert result.strip() == "13"
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table_name}")


def test_url_engine_wildcard_limit_uses_query_setting():
    table_name = "url_wildcard_directory_limit"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    try:
        node1.query(
            f"CREATE TABLE {table_name} (x UInt64) "
            "ENGINE = URL('http://resolver:8087/data/deep/**/part*.tsv', 'TSV')"
        )

        error = node1.query_and_get_error(
            f"SELECT count() FROM {table_name} "
            "SETTINGS url_wildcard_max_directories_to_read=3"
        )
        assert "Too many directories while expanding URL wildcard" in error
        assert "url_wildcard_max_directories_to_read" in error
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table_name}")


def test_url_wildcard_rejects_cross_origin_index_redirect():
    reset_index_page_server_stats()
    reset_index_page_server_stats(8088)

    error = node1.query_and_get_error(
        "SELECT count() FROM url("
        "'http://user:pass@resolver:8087/data/cross_origin_redirect/**/part*.tsv', "
        "'TSV', "
        "'x UInt64', "
        "headers('X-Test-Header'='1')) "
        "SETTINGS max_http_get_redirects=1"
    )
    assert "redirected to a different origin" in error
    server_error = server_part_of_error(error)
    assert "user:pass@" not in server_error
    assert "redirect_pass" not in server_error
    assert "'http://[HIDDEN]@resolver:8087/data/cross_origin_redirect/'" in server_error
    assert "'http://[HIDDEN]@resolver:8088/data/cross_origin_target/'" in server_error

    redirect_target_stats = get_index_page_server_stats(8088)
    assert "GET /data/cross_origin_target/" not in redirect_target_stats


def test_url_wildcard_reads_index_file_redirect():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/index_redirect/part*.tsv', 'TSV', 'x UInt64') "
        "SETTINGS max_http_get_redirects=1"
    )
    assert result.strip() == "41"


def test_url_wildcard_preserves_redirected_recursive_match_path():
    result = node1.query(
        "SELECT sum(x) FROM url('http://resolver:8087/data/recursive_redirect/**/part*.tsv', 'TSV', 'x UInt64') "
        "SETTINGS max_http_get_redirects=1"
    )
    assert result.strip() == "43"


def test_url_engine_wildcard_redirect_uses_query_setting():
    table_name = "url_wildcard_redirect"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    try:
        node1.query(
            f"CREATE TABLE {table_name} (x UInt64) "
            "ENGINE = URL('http://resolver:8087/data/redirect/part*.tsv', 'TSV')"
        )

        error = node1.query_and_get_error(
            f"SELECT sum(x) FROM {table_name} "
            "SETTINGS max_http_get_redirects=0"
        )
        assert "Too many redirects while trying to access" in error

        result = node1.query(
            f"SELECT sum(x) FROM {table_name} "
            "SETTINGS max_http_get_redirects=1"
        )
        assert result.strip() == "19"
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table_name}")


def test_url_wildcard_can_be_disabled():
    reset_index_page_server_stats()
    error = node1.query_and_get_error(
        "DESCRIBE TABLE url('http://resolver:8087/data/**/part*.tsv', 'TSV')",
        settings={"allow_url_wildcard_from_index_pages": 0},
    )
    assert "SUPPORT_IS_DISABLED" in error
    assert "allow_url_wildcard_from_index_pages" in error
    assert get_index_page_server_stats() == {}


def test_table_function_url_access_rights():
    node1.query("CREATE USER OR REPLACE u1")

    expected_error = "necessary to have the grant READ ON URL"
    assert expected_error in node1.query_and_get_error(
        "SELECT * FROM url('http://nginx:80/test_1', 'TSV', 'column1 UInt32, column2 UInt32, column3 UInt32')",
        user="u1",
    )

    expected_error = "necessary to have the grant READ ON URL"
    assert expected_error in node1.query_and_get_error(
        "SELECT * FROM url('http://nginx:80/test_1', 'TSV')", user="u1"
    )

    expected_error = "necessary to have the grant READ ON URL"
    assert expected_error in node1.query_and_get_error(
        "DESCRIBE TABLE url('http://nginx:80/test_1', 'TSV', 'column1 UInt32, column2 UInt32, column3 UInt32')",
        user="u1",
    )

    expected_error = "necessary to have the grant READ ON URL"
    assert expected_error in node1.query_and_get_error(
        "DESCRIBE TABLE url('http://nginx:80/test_1', 'TSV')", user="u1"
    )

    # Like `SELECT`, `DESCRIBE` of a table function also needs `CREATE TEMPORARY TABLE`.
    node1.query("GRANT READ ON URL, CREATE TEMPORARY TABLE ON *.* TO u1")
    assert node1.query(
        "DESCRIBE TABLE url('http://nginx:80/test_1', 'TSV')",
        user="u1",
    ) == TSV(
        [
            ["c1", "Nullable(Int64)"],
            ["c2", "Nullable(Int64)"],
            ["c3", "Nullable(Int64)"],
        ]
    )


def test_partitioned_write_filtered_grant():
    """
     A filtered `WRITE` grant is checked against the URI template of the table function, but the partition id
     substituted into `{_partition_id}` comes from the data. A partition id with `../` must not let the write
     leave the granted prefix, for `url` (Nginx resolves the dot segments) as well as for `s3`.
     Example:
        INSERT INTO FUNCTION url('http://nginx/allowed/{_partition_id}.tsv', 'TSV', 'p String, v UInt32')
        PARTITION BY p
        VALUES ('a', 1), ('../protected/owned', 2);
    """

    suffix = uuid.uuid4().hex  # suffix used for all random names
    user = f"partition_writer_{suffix}"
    table = f"partitioned_s3_table_{suffix}"
    function_table = f"s3_function_table_{suffix}"
    user_function_table = f"s3_function_table_by_user_{suffix}"
    allowed = f"allowed_{suffix}"
    protected = f"protected_{suffix}"
    minio_url = f"http://{cluster.minio_host}:{cluster.minio_port}/{cluster.minio_bucket}"
    columns = "column1 UInt32, column2 UInt32, column3 UInt32"

    # The path is a template: ClickHouse replaces `{_partition_id}` in it with the value of `PARTITION BY` for each row.
    partition_template = f"{allowed}/{{_partition_id}}.tsv"
    # The only row is `(1, 2, 3)`, so `column1` is 1.
    safe_partition = "PARTITION BY toString(column1)"  # -> "1", written to `allowed_.../1.tsv`
    # partition id that traverses the protected prefix and should be refused
    traversal_partition = f"PARTITION BY concat('../{protected}/owned_', toString(column1))"  # -> "../protected_.../owned_1"

    def insert_url_error(path, partition_by=""):
        """Insert the row into `http://nginx:80/<path>` as the user; return the error text, empty on success."""
        _, error = node1.query_and_get_answer_with_error(
            f"INSERT INTO FUNCTION url(url_file, url = 'http://nginx:80/{path}', format = 'TSV') "
            f"{partition_by} VALUES (1, 2, 3)",
            user=user,
        )
        return error

    def insert_s3_error(path, partition_by="", settings=None):
        """Insert the row into `<bucket>/<path>` on MinIO as the user; return the error text, empty on success."""
        _, error = node1.query_and_get_answer_with_error(
            f"INSERT INTO FUNCTION s3('{minio_url}/{path}', 'minio', '{cluster.minio_secret_key}', 'TSV', '{columns}') "
            f"{partition_by} VALUES (1, 2, 3)",
            settings=settings,
            user=user,
        )
        return error

    def read_url_data(path):
        """Read `http://nginx:80/<path>` as `default`; return its rows as TSV, or `None` if it does not exist."""
        data, error = node1.query_and_get_answer_with_error(
            f"SELECT * FROM url('http://nginx:80/{path}', 'TSV', '{columns}')"
        )
        return None if error else data

    def s3_keys(prefix, bucket=cluster.minio_bucket):
        """List the keys under `prefix` in a MinIO bucket."""
        return [obj.object_name for obj in cluster.minio_client.list_objects(bucket, prefix=prefix, recursive=True)]

    node1.query(f"CREATE USER {user}")
    node1.query(f"GRANT CREATE TEMPORARY TABLE ON *.*, NAMED COLLECTION ON url_file, SHOW NAMED COLLECTIONS SECRETS ON url_file TO {user}")
    # The filter is matched against the normalized URI, which omits the default port of the scheme.
    node1.query(f"GRANT WRITE ON URL('^http://nginx/{allowed}/.*$') TO {user}")
    node1.query(f"GRANT WRITE ON S3('^{minio_url}/{allowed}/.*$') TO {user}")
    # Keys starting with `allowed_<suffix>-`, so that `{_partition_id}` can be in the first segment of the key.
    node1.query(f"GRANT WRITE ON S3('^{minio_url}/{allowed}-.*$') TO {user}")
    # A grant that allows the typed file name `{_schema_hash}.tsv`, because it contains `schema`, but not the name it expands
    # to, which has only hex digits, so that a write is allowed only if the typed name is the one checked.
    schema_dir = f"schema_{suffix}"
    node1.query(f"GRANT WRITE ON S3('^{minio_url}/{schema_dir}/[^/]*schema[^/]*\\\\.tsv$') TO {user}")
    # Only file names without a dot, such as the template `{_partition_id}.tsv` and `1.tsv`, in a directory with a dot,
    # `versioned.<suffix>/`.
    versioned = f"versioned.{suffix}"
    node1.query(f"GRANT WRITE ON S3('^{minio_url}/versioned\\\\.{suffix}/[^./]+\\\\.tsv$') TO {user}")

    try:
        # Happy path: `url`: a partition inside the granted prefix is written.
        assert insert_url_error(partition_template, safe_partition) == ""
        assert read_url_data(f"{allowed}/1.tsv") == "1\t2\t3\n"

        # Reject: a path outside the grant is refused.
        assert "Not enough privileges" in insert_url_error(f"{protected}/direct.tsv")

        # Reject: a partition id that leaves the granted prefix is refused too, and nothing is written there.
        assert "Not enough privileges" in insert_url_error(partition_template, traversal_partition)
        assert read_url_data(f"{protected}/owned_1.tsv") is None

        # Happy path: `s3`: the same three cases.
        assert insert_s3_error(partition_template, safe_partition) == ""
        assert s3_keys(f"{allowed}/") == [f"{allowed}/1.tsv"]

        # Reject: a path outside the grant is refused.
        assert "Not enough privileges" in insert_s3_error(f"{protected}/direct.tsv")

        # Reject: a partition id that leaves the granted prefix is refused too, and nothing is written there.
        assert "Not enough privileges" in insert_s3_error(partition_template, traversal_partition)
        assert s3_keys(f"{protected}/") == []

        # Reject: the same, with `{_partition_id}` percent-encoded in the URI. `s3` decodes the key, so the encoded
        # placeholder is still replaced with the partition id when writing.
        encoded_template = f"{allowed}/%7B_partition_id%7D.tsv"
        assert "Not enough privileges" in insert_s3_error(encoded_template, traversal_partition)
        assert s3_keys(f"{protected}/") == []

        # Reject: an existing object is not overwritten but renamed by `s3_create_new_file_on_insert`, and the new key
        # is outside the grant. Depending on the version, `.1` is inserted before the first dot of the key or of the
        # file name, so `versioned.<suffix>/1.tsv` becomes `versioned.1.<suffix>/1.tsv` or `versioned.<suffix>/1.1.tsv`.
        versioned_template = f"{versioned}/{{_partition_id}}.tsv"
        assert insert_s3_error(versioned_template, safe_partition) == ""
        assert s3_keys(f"{versioned}/") == [f"{versioned}/1.tsv"]
        assert "Not enough privileges" in insert_s3_error(
            versioned_template, safe_partition, settings={"s3_create_new_file_on_insert": 1}
        )
        assert s3_keys(f"{versioned}/") == [f"{versioned}/1.tsv"]
        assert s3_keys(f"versioned.1.{suffix}/") == []

        # Reject: the same rename for an unpartitioned write, whose typed key `versioned.<suffix>/1.tsv` is inside the grant.
        assert "Not enough privileges" in insert_s3_error(f"{versioned}/1.tsv", settings={"s3_create_new_file_on_insert": 1})
        assert s3_keys(f"{versioned}/") == [f"{versioned}/1.tsv"]
        assert s3_keys(f"versioned.1.{suffix}/") == []

        # Reject: an unpartitioned write whose key is expanded after the source access check: the typed
        # `schema_<suffix>/{_schema_hash}.tsv` is inside the grant, but `schema_<suffix>/<hash>.tsv`, which is written, is not.
        assert "Not enough privileges" in insert_s3_error(f"{schema_dir}/{{_schema_hash}}.tsv")
        assert s3_keys(f"{schema_dir}/") == []

        # Reject: a partition id that makes the key fully qualified, `allowed_<suffix>-s3://root2/owned_<suffix>_1.tsv`,
        # which the object storage would write as `owned_<suffix>_1.tsv` into the bucket `root2`, while the checked URI
        # is in the granted bucket. A plain partition id with the same template is written.
        qualified_template = f"{allowed}-{{_partition_id}}.tsv"
        assert insert_s3_error(qualified_template, safe_partition) == ""
        assert s3_keys(f"{allowed}-") == [f"{allowed}-1.tsv"]
        other_bucket_partition = f"PARTITION BY concat('s3://{cluster.minio_bucket_2}/owned_{suffix}_', toString(column1))"
        assert "refers to another bucket" in insert_s3_error(qualified_template, other_bucket_partition)
        assert s3_keys(f"owned_{suffix}_", bucket=cluster.minio_bucket_2) == []

        # Reject: the same fully qualified key typed in an unpartitioned write, also percent-encoded. The typed URI
        # matches the grant `^<bucket>/allowed_<suffix>-.*$` as a string, but the key would go to the bucket `root2`.
        # Such a key always contains `//`, which the parser of S3 URIs refuses after decoding, whatever the grants,
        # so only a partition id can make a key fully qualified.
        for separator in ("://", "%3A%2F%2F"):
            qualified_key = f"{allowed}-s3{separator}{cluster.minio_bucket_2}/owned_{suffix}_direct.tsv"
            assert "Invalid S3 key" in insert_s3_error(qualified_key)
            assert s3_keys(f"owned_{suffix}_", bucket=cluster.minio_bucket_2) == []

        # A partitioned table with the `S3` engine is not checked against the source grants of the user who
        # inserts into it, so it keeps working with a destination outside the prefix the user could write to.
        # (The `URL` engine does not support `PARTITION BY`.)
        node1.query(
            f"CREATE TABLE {table} ({columns}) "
            f"ENGINE = S3('{minio_url}/{protected}/{{_partition_id}}.tsv', 'minio', '{cluster.minio_secret_key}', 'TSV') "
            f"PARTITION BY toString(column1)"
        )
        node1.query(f"GRANT INSERT ON {table} TO {user}")
        node1.query(f"INSERT INTO {table} VALUES (1, 2, 3)", user=user)
        assert s3_keys(f"{protected}/") == [f"{protected}/1.tsv"]

        # The same for a table created by an administrator as `s3(...)`: the user needs only `INSERT` on the table.
        node1.query(
            f"CREATE TABLE {function_table} ({columns}) "
            f"AS s3('{minio_url}/{protected}/function_table.tsv', 'minio', '{cluster.minio_secret_key}', 'TSV')"
        )
        node1.query(f"GRANT INSERT ON {function_table} TO {user}")
        node1.query(f"INSERT INTO {function_table} VALUES (1, 2, 3)", user=user)
        assert s3_keys(f"{protected}/function_table") == [f"{protected}/function_table.tsv"]

        # Reject: creating a table as `s3(...)` needs the `TABLE ENGINE` grant of `S3`, like `ENGINE = S3`, which
        # a filtered grant does not imply, even for a URI inside it: the table could then write outside the grant.
        node1.query(f"GRANT CREATE TABLE ON default.* TO {user}")
        _, error = node1.query_and_get_answer_with_error(
            f"CREATE TABLE {user_function_table} ({columns}) "
            f"AS s3('{minio_url}/{allowed}/function_table.tsv', 'minio', '{cluster.minio_secret_key}', 'TSV')",
            user=user,
        )
        assert "Not enough privileges" in error and "TABLE ENGINE" in error
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table}")
        node1.query(f"DROP TABLE IF EXISTS {function_table}")
        node1.query(f"DROP TABLE IF EXISTS {user_function_table}")
        node1.query(f"DROP USER IF EXISTS {user}")


@pytest.mark.parametrize("file_format", ["Parquet", "CSV", "TSV", "JSONEachRow"])
def test_file_formats(file_format):
    # Generate random URL with timestamp to make test idempotent
    # Note: we could have just deleted a file using requests.delete(url)
    # But it seems we can do it only from inside the container (this is not reliable)
    timestamp = int(time.time() * 1000000)
    url = f"http://nginx:80/{file_format}_file_{timestamp}"

    values = ", ".join([f"({i}, {i + 1}, {i + 2})" for i in range(100)])
    node1.query(
        f"insert into table function url(url_file, url = '{url}', format = '{file_format}') values",
        stdin=values,
    )

    for download_threads in [1, 4, 16]:
        result = node1.query(
            f"""
SELECT *
FROM url('{url}', '{file_format}')
LIMIT 10
SETTINGS remote_read_min_bytes_for_seek = 1, max_read_buffer_size = 1, max_download_buffer_size = 1, max_download_threads = {download_threads}
"""
        )

        expected_result = ""
        for i in range(10):
            expected_result += f"{i}\t{i + 1}\t{i + 2}\n"

        assert result == expected_result


CONF_PATH = "/etc/clickhouse-server/config.d/conf.xml"
FORBIDDEN_HEADER = "<header>X-Forbidden-Url-Wildcard</header>"


class forbidden_authorization:
    """Forbids the `Authorization` header in `http_forbid_headers` for the duration of the block."""

    def __enter__(self):
        node1.replace_in_config(
            CONF_PATH, FORBIDDEN_HEADER, FORBIDDEN_HEADER + "<header>Authorization</header>"
        )
        node1.query("SYSTEM RELOAD CONFIG")

    def __exit__(self, *args):
        node1.replace_in_config(CONF_PATH, "<header>Authorization</header>", "")
        node1.query("SYSTEM RELOAD CONFIG")


def authorization_requests(port=8087):
    return get_index_page_server_stats(port).get("Authorization", 0)


def assert_authorization_forbidden(error, secret="user:pass"):
    assert 'HTTP header "Authorization" is forbidden' in error, error
    assert secret not in server_part_of_error(error), error


@pytest.mark.parametrize(
    "query",
    [
        pytest.param(
            "SELECT sum(x) FROM url('http://user:pass@resolver:8087/data/2025/part1.tsv', 'TSV', 'x UInt64')",
            id="userinfo",
        ),
        # The first option is unreachable, so the read moves on to the second one.
        pytest.param(
            "SELECT sum(x) FROM url("
            "'http://127.0.0.1:1/data/2025/part1.tsv|http://user:pass@resolver:8087/data/2025/part1.tsv', "
            "'TSV', 'x UInt64') SETTINGS http_max_tries = 1",
            id="failover",
        ),
        # The second option is usable, so the read must not move on to it.
        pytest.param(
            "SELECT sum(x) FROM url("
            "'http://user:pass@resolver:8087/data/2025/part1.tsv|http://resolver:8087/data/2025/part1.tsv', "
            "'TSV', 'x UInt64') SETTINGS http_max_tries = 1",
            id="failover_first",
        ),
        pytest.param(
            "SELECT sum(x) FROM urlCluster('test_cluster_two_shards', "
            "'http://user:pass@resolver:8087/data/2025/part1.tsv', 'TSV', 'x UInt64')",
            id="url_cluster",
        ),
        pytest.param(
            "SELECT sum(x) FROM url('http://user:pass@resolver:8087/data/2025/part*.tsv', 'TSV', 'x UInt64')",
            id="wildcard",
        ),
        # Requests with the `Authorization` header get 403 there, so the read moves on to the second option.
        pytest.param(
            "SELECT sum(x) FROM url('http://{user:pass@resolver:8087|resolver:8087}/data/auth_failover/part*.tsv', "
            "'TSV', 'x UInt64')",
            id="wildcard_failover_first",
        ),
    ],
)
def test_url_userinfo_with_forbidden_authorization(query):
    # The userinfo is sent as Basic credentials in the `Authorization` header.
    reset_index_page_server_stats()
    node1.query(query)
    assert authorization_requests() > 0

    reset_index_page_server_stats()
    with forbidden_authorization():
        assert_authorization_forbidden(node1.query_and_get_error(query))
    assert authorization_requests() == 0


def test_url_cluster_userinfo_refused_by_initiator():
    # node1 refuses the URL before node2, which does not forbid the header, gets it. The userinfo is in the second
    # failover option, so the URL as a whole has none.
    query = (
        "SELECT sum(x) FROM urlCluster('test_cluster_node2', "
        "'http://127.0.0.1:1/data/2025/part1.tsv|http://user:pass@resolver:8087/data/2025/part1.tsv', "
        "'TSV', 'x UInt64') SETTINGS http_max_tries = 1"
    )
    reset_index_page_server_stats()
    assert node1.query(query) == "3\n"
    assert authorization_requests() > 0

    reset_index_page_server_stats()
    with forbidden_authorization():
        assert_authorization_forbidden(node1.query_and_get_error(query))
    assert authorization_requests() == 0


def test_url_userinfo_without_username_with_forbidden_authorization():
    # Credentials without a username are not sent, so they are not refused.
    reset_index_page_server_stats()
    with forbidden_authorization():
        assert (
            node1.query("SELECT sum(x) FROM url('http://:pass@resolver:8087/data/2025/part1.tsv', 'TSV', 'x UInt64')")
            == "3\n"
        )
    assert authorization_requests() == 0


def test_stored_url_wildcard_table_with_forbidden_authorization():
    # A stored table loads after the header is forbidden, but its reads do not send the userinfo.
    table_name = "url_wildcard_userinfo"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    node1.query(
        f"CREATE TABLE {table_name} (x UInt64) "
        "ENGINE = URL('http://user:pass@resolver:8087/data/2025/part*.tsv', 'TSV')"
    )
    try:
        reset_index_page_server_stats()
        assert node1.query(f"SELECT sum(x) FROM {table_name}") == "12\n"
        assert authorization_requests() > 0

        with forbidden_authorization():
            node1.query(f"DETACH TABLE {table_name}")
            node1.query(f"ATTACH TABLE {table_name}")
            reset_index_page_server_stats()
            assert_authorization_forbidden(node1.query_and_get_error(f"SELECT sum(x) FROM {table_name}"))
            assert authorization_requests() == 0
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize(
    "table_name, create, reattach",
    [
        pytest.param(
            "url_headers_engine",
            "CREATE TABLE {table_name} (x UInt64) "
            "ENGINE = URL('http://resolver:8087/data/2025/part1.tsv', 'TSV', headers('Authorization'='Bearer probe'))",
            True,
            id="engine",
        ),
        # Without a structure argument the table is a proxy that keeps the storage it built on first use.
        pytest.param(
            "url_headers_table_function",
            "CREATE TABLE {table_name} AS url("
            "'http://resolver:8087/data/2025/part1.tsv', 'TSV', headers('Authorization'='Bearer probe'))",
            False,
            id="table_function",
        ),
    ],
)
def test_stored_url_table_headers_with_forbidden_authorization(table_name, create, reattach):
    # A stored table keeps its headers: its reads and writes check them against the current configuration,
    # and a stored definition still loads after the header is forbidden.
    fresh_table_name = f"{table_name}_fresh"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    node1.query(f"DROP TABLE IF EXISTS {fresh_table_name}")
    node1.query(create.format(table_name=table_name))
    try:
        reset_index_page_server_stats()
        assert node1.query(f"SELECT * FROM {table_name} ORDER BY ALL") == "1\n2\n"
        assert authorization_requests() > 0

        with forbidden_authorization():
            reset_index_page_server_stats()
            assert_authorization_forbidden(
                node1.query_and_get_error(f"SELECT * FROM {table_name}"), secret="Bearer probe"
            )
            assert_authorization_forbidden(
                node1.query_and_get_error(f"INSERT INTO {table_name} VALUES (1)"), secret="Bearer probe"
            )
            if reattach:
                node1.query(f"DETACH TABLE {table_name}")
                node1.query(f"ATTACH TABLE {table_name}")
                assert_authorization_forbidden(
                    node1.query_and_get_error(f"SELECT * FROM {table_name}"), secret="Bearer probe"
                )
                # A fresh definition is still refused at once.
                fresh_create = create.format(table_name=fresh_table_name)
                fresh_attach = fresh_create.replace(
                    f"CREATE TABLE {fresh_table_name}", f"ATTACH TABLE {fresh_table_name} UUID '{uuid.uuid4()}'", 1
                )
                for statement in (fresh_create, fresh_attach):
                    assert_authorization_forbidden(node1.query_and_get_error(statement), secret="Bearer probe")
            assert authorization_requests() == 0
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table_name}")
        node1.query(f"DROP TABLE IF EXISTS {fresh_table_name}")


@pytest.mark.parametrize(
    "table_name, definition, remove_format, secret, refusal",
    [
        # Older versions stored a table created with format `auto` without a format, so its load infers the format.
        pytest.param(
            "url_headers_without_format",
            "(x UInt64) ENGINE = URL("
            "'http://resolver:8087/data/no_extension/part1', 'TSV', headers('Authorization'='Bearer probe'))",
            True,
            "Bearer probe",
            None,
            id="engine_without_format",
        ),
        # The userinfo is sent in the `Authorization` header.
        pytest.param(
            "url_userinfo_without_format",
            "(x UInt64) ENGINE = URL('http://user:pass@resolver:8087/data/no_extension/part1', 'TSV')",
            True,
            "user:pass",
            None,
            id="engine_with_userinfo_without_format",
        ),
        # The first option is down, so the inference moves on to the second one, which sends the userinfo.
        pytest.param(
            "url_failover_userinfo_without_format",
            "(x UInt64) ENGINE = URL("
            "'http://127.0.0.1:1/data/no_extension/part1|http://user:pass@resolver:8087/data/no_extension/part1', 'TSV')",
            True,
            "user:pass",
            None,
            id="engine_failover_with_userinfo_without_format",
        ),
        # The endpoint is down: no header is forbidden, but the format cannot be inferred either.
        pytest.param(
            "url_endpoint_down_without_format",
            "(x UInt64) ENGINE = URL('http://127.0.0.1:1/data/no_extension/part1', 'TSV')",
            True,
            None,
            "Connection refused",
            id="engine_endpoint_down_without_format",
        ),
        # With a structure argument the table builds its storage at load.
        pytest.param(
            "url_headers_with_structure",
            "(x UInt64) AS url("
            "'http://resolver:8087/data/2025/part1.tsv', 'TSV', 'x UInt64', headers('Authorization'='Bearer probe'))",
            False,
            "Bearer probe",
            None,
            id="table_function_with_structure",
        ),
    ],
)
def test_stored_url_table_restart_with_forbidden_authorization(table_name, definition, remove_format, secret, refusal):
    def assert_refused(error):
        if refusal is None:
            assert_authorization_forbidden(error, secret=secret)
        else:
            assert refusal in error, error

    # Otherwise an unreachable option is retried with a backoff in every statement.
    no_retries = {"http_max_tries": 1}
    stored_definition = definition.replace(", 'TSV'", "") if remove_format else definition
    fresh_table_name = f"{table_name}_fresh"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    node1.query(f"DROP TABLE IF EXISTS {fresh_table_name}")
    node1.query(f"CREATE TABLE {table_name} {definition}")
    try:
        # Relative to the database disk, which is remote in the `db disk` configuration.
        metadata_path = node1.query(
            f"SELECT metadata_path FROM system.tables WHERE database = currentDatabase() AND name = '{table_name}'"
        ).strip()

        with forbidden_authorization():
            reset_index_page_server_stats()
            node1.stop_clickhouse()
            try:
                if remove_format:
                    metadata = read_metadata(node1, metadata_path)
                    assert ", 'TSV'" in metadata, metadata
                    replace_text_in_metadata(node1, metadata_path, ", 'TSV'", "")
                    metadata = read_metadata(node1, metadata_path)
                    assert "ENGINE = URL(" in metadata and "'TSV'" not in metadata, metadata
            finally:
                node1.start_clickhouse()

            assert node1.query(f"SELECT name FROM system.tables WHERE name = '{table_name}'") == f"{table_name}\n"
            for query in (
                f"SELECT * FROM {table_name}",
                f"INSERT INTO {table_name} VALUES (1)",
                f"INSERT INTO {table_name} SELECT 1",
                f"SELECT count() FROM {table_name}",
            ):
                assert_refused(node1.query_and_get_error(query, settings=no_retries))
            node1.query(f"DETACH TABLE {table_name}")
            node1.query(f"ATTACH TABLE {table_name}", settings=no_retries)
            assert_refused(node1.query_and_get_error(f"SELECT * FROM {table_name}", settings=no_retries))
            # A fresh definition is still refused at once.
            for statement in (
                f"CREATE TABLE {fresh_table_name} {stored_definition}",
                f"ATTACH TABLE {fresh_table_name} UUID '{uuid.uuid4()}' {stored_definition}",
            ):
                assert_refused(node1.query_and_get_error(statement, settings=no_retries))
            assert authorization_requests() == 0

        if remove_format and refusal is None:
            # The format could be inferred now, but it stays unresolved until the table is attached again.
            error = node1.query_and_get_error(f"SELECT * FROM {table_name}", settings=no_retries)
            assert "run DETACH TABLE" in error, error
        node1.query(f"DETACH TABLE {table_name}")
        node1.query(f"ATTACH TABLE {table_name}", settings=no_retries)
        if refusal is None:
            assert node1.query(f"SELECT * FROM {table_name} ORDER BY ALL", settings=no_retries) == "1\n2\n"
        else:
            assert_refused(node1.query_and_get_error(f"SELECT * FROM {table_name}", settings=no_retries))
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table_name}")
        node1.query(f"DROP TABLE IF EXISTS {fresh_table_name}")


def test_stored_url_table_restart_with_userinfo_in_later_replica():
    # The first replica sends no userinfo, so a stored definition without a format still infers it and reads.
    table_name = "url_userinfo_later_replica"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    node1.query(
        f"CREATE TABLE {table_name} (x UInt64) "
        "ENGINE = URL('http://{resolver|user:pass@resolver}:8087/data/no_extension/part1', 'TSV')"
    )
    try:
        metadata_path = node1.query(
            f"SELECT metadata_path FROM system.tables WHERE database = currentDatabase() AND name = '{table_name}'"
        ).strip()

        with forbidden_authorization():
            reset_index_page_server_stats()
            node1.stop_clickhouse()
            try:
                replace_text_in_metadata(node1, metadata_path, ", 'TSV'", "")
                assert "'TSV'" not in read_metadata(node1, metadata_path)
            finally:
                node1.start_clickhouse()

            assert node1.query(f"SELECT * FROM {table_name} ORDER BY ALL") == "1\n2\n"
            assert authorization_requests() == 0
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table_name}")


def test_web_index_disk_userinfo_with_forbidden_authorization():
    # Creating a table on a `web_index` disk probes `format_version.txt` with a HEAD request, before any listing.
    table_name = "web_index_userinfo"
    query = (
        f"CREATE TABLE {table_name} (x UInt64) ENGINE = MergeTree ORDER BY x "
        "SETTINGS disk = disk(type = web, endpoint = 'http://user:pass@resolver:8087/data/web_index_userinfo/', "
        "metadata_type = web_index)"
    )
    try:
        reset_index_page_server_stats()
        node1.query(query)
        assert authorization_requests() > 0
        node1.query(f"DROP TABLE {table_name} SYNC")

        reset_index_page_server_stats()
        with forbidden_authorization():
            assert_authorization_forbidden(node1.query_and_get_error(query))
        assert authorization_requests() == 0
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table_name} SYNC")


def test_url_redirect_userinfo_is_not_sent_with_forbidden_authorization():
    # The redirect has a userinfo in its `Location`, which does not become the credentials of the request.
    reset_index_page_server_stats(8088)
    with forbidden_authorization():
        node1.query(
            "SELECT * FROM url('http://resolver:8087/data/cross_origin_redirect/', 'LineAsString') "
            "SETTINGS max_http_get_redirects = 1"
        )
    stats = get_index_page_server_stats(8088)
    assert stats["GET /data/cross_origin_target/"] > 0
    assert "Authorization" not in stats


@pytest.mark.parametrize(
    "url, headers, secret",
    [
        pytest.param(
            "http://resolver:8087/data/retry_503/part.tsv",
            ", headers('Authorization'='Bearer probe')",
            "Bearer probe",
            id="headers",
        ),
        pytest.param("http://user:pass@resolver:8087/data/retry_503/part.tsv", "", "user:pass", id="userinfo"),
    ],
)
def test_stored_url_retry_with_forbidden_authorization(url, headers, secret):
    # The header is forbidden while the read waits to retry, so the retry must not be sent.
    table_name = "url_retry_authorization"
    failpoint = "storage_url_pause_before_retry_attempt"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    node1.query(f"CREATE TABLE {table_name} (x UInt64) ENGINE = URL('{url}', 'TSV'{headers})")
    try:
        reset_index_page_server_stats()
        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        request = node1.get_query_request(
            f"SELECT * FROM {table_name} "
            "SETTINGS http_max_tries = 2, http_retry_initial_backoff_ms = 1, http_make_head_request = 0"
        )
        node1.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)
        assert authorization_requests() == 1

        with forbidden_authorization():
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
            assert_authorization_forbidden(request.get_error(), secret)
        assert authorization_requests() == 1
    finally:
        node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        node1.query(f"DROP TABLE IF EXISTS {table_name}")


def test_stored_url_redirect_with_forbidden_authorization():
    # The header is forbidden while the read waits for a redirect, so the redirect target must not be requested.
    table_name = "url_redirect_authorization"
    resolver_id = cluster.get_container_id("resolver")
    markers = ["/tmp/redirect_hold.arrived", "/tmp/redirect_hold.release"]
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    node1.query(
        f"CREATE TABLE {table_name} (x UInt64) ENGINE = URL("
        "'http://resolver:8087/data/redirect_hold/part.tsv', 'TSV', headers('Authorization'='Bearer probe'))"
    )
    try:
        cluster.exec_in_container(resolver_id, ["rm", "-f"] + markers)
        reset_index_page_server_stats()
        request = node1.get_query_request(
            f"SELECT * FROM {table_name} "
            "SETTINGS max_http_get_redirects = 1, http_max_tries = 1, http_make_head_request = 0"
        )
        # The mock serves nothing else, its stats included, until it is released.
        cluster.exec_in_container(
            resolver_id,
            ["bash", "-c", f"for i in $(seq 600); do [ -f {markers[0]} ] && exit 0; sleep 0.1; done; exit 1"],
        )

        with forbidden_authorization():
            cluster.exec_in_container(resolver_id, ["touch", markers[1]])
            assert_authorization_forbidden(request.get_error(), "Bearer probe")
        assert authorization_requests() == 1
        assert "GET /data/2025/part1.tsv" not in get_index_page_server_stats()
    finally:
        cluster.exec_in_container(resolver_id, ["touch", markers[1]])
        node1.query(f"DROP TABLE IF EXISTS {table_name}")


def test_http_dictionary_credentials_with_forbidden_authorization():
    def create_dictionary(name):
        node1.query(
            f"CREATE DICTIONARY {name} (id UInt64, name String) PRIMARY KEY id "
            "SOURCE(HTTP(url 'http://resolver:8087/data/dictionary/data.tsv' format 'TabSeparated' "
            "credentials(user 'user' password 'dict_secret_pw'))) "
            "LIFETIME(0) LAYOUT(FLAT())"
        )

    allowed, forbidden = "http_credentials_allowed", "http_credentials_forbidden"
    try:
        create_dictionary(allowed)
        reset_index_page_server_stats()
        assert node1.query(f"SELECT dictGet('{allowed}', 'name', toUInt64(1))") == "one\n"
        assert authorization_requests() > 0

        with forbidden_authorization():
            create_dictionary(forbidden)
            reset_index_page_server_stats()
            assert_authorization_forbidden(
                node1.query_and_get_error(f"SELECT dictGet('{forbidden}', 'name', toUInt64(1))"),
                secret="dict_secret_pw",
            )
            assert authorization_requests() == 0
    finally:
        node1.query(f"DROP DICTIONARY IF EXISTS {allowed}")
        node1.query(f"DROP DICTIONARY IF EXISTS {forbidden}")


def test_loaded_http_dictionary_credentials_with_forbidden_authorization():
    # A loaded dictionary keeps its source across its updates, so the credentials are checked per request.
    name = "http_credentials_loaded"
    node1.query(
        f"CREATE DICTIONARY {name} (id UInt64, name String) PRIMARY KEY id "
        "SOURCE(HTTP(url 'http://resolver:8087/data/dictionary/data.tsv' format 'TabSeparated' "
        "credentials(user 'user' password 'dict_secret_pw'))) "
        "LIFETIME(MIN 1 MAX 1) LAYOUT(FLAT())"
    )
    try:
        reset_index_page_server_stats()
        assert node1.query(f"SELECT dictGet('{name}', 'name', toUInt64(1))") == "one\n"
        assert authorization_requests() > 0

        with forbidden_authorization():
            assert_eq_with_retry(
                node1,
                f"SELECT last_exception LIKE '%Authorization%is forbidden%' FROM system.dictionaries WHERE name = '{name}'",
                "1",
                retry_count=60,
                sleep_time=0.5,
            )
    finally:
        node1.query(f"DROP DICTIONARY IF EXISTS {name}")


@pytest.mark.parametrize(
    "update_field",
    [
        pytest.param("", id="load_all"),
        # With an update field, the updates are `loadUpdatedAll` requests.
        pytest.param("update_field 'updated_since' ", id="load_updated_all"),
    ],
)
def test_loaded_http_dictionary_headers_with_forbidden_authorization(update_field):
    # The headers of a loaded dictionary are checked per request too.
    name = "http_headers_loaded"
    node1.query(
        f"CREATE DICTIONARY {name} (id UInt64, name String) PRIMARY KEY id "
        f"SOURCE(HTTP(url 'http://resolver:8087/data/dictionary/data.tsv' format 'TabSeparated' {update_field}"
        "headers(header(name 'Authorization' value 'Bearer dict_secret_token')))) "
        "LIFETIME(MIN 1 MAX 1) LAYOUT(FLAT())"
    )
    refused = f"last_exception LIKE '%Authorization%is forbidden%' FROM system.dictionaries WHERE name = '{name}'"
    try:
        reset_index_page_server_stats()
        assert node1.query(f"SELECT dictGet('{name}', 'name', toUInt64(1))") == "one\n"
        assert authorization_requests() > 0

        with forbidden_authorization():
            assert_eq_with_retry(node1, f"SELECT {refused}", "1", retry_count=60, sleep_time=0.5)
            # The next update is refused as well, before it sends a request.
            reset_index_page_server_stats()
            start = node1.query(
                f"SELECT toUnixTimestamp(loading_start_time) FROM system.dictionaries WHERE name = '{name}'"
            ).strip()
            assert_eq_with_retry(
                node1,
                f"SELECT toUnixTimestamp(loading_start_time) > {start} AND status = 'LOADED' AND {refused}",
                "1",
                retry_count=60,
                sleep_time=0.5,
            )
            assert authorization_requests() == 0
    finally:
        node1.query(f"DROP DICTIONARY IF EXISTS {name}")


@pytest.mark.parametrize(
    "layout, key",
    [
        pytest.param("DIRECT()", "toUInt64(1)", id="load_ids"),
        pytest.param("COMPLEX_KEY_DIRECT()", "tuple(toUInt64(1))", id="load_keys"),
    ],
)
def test_direct_http_dictionary_headers_with_forbidden_authorization(layout, key):
    # A `DIRECT` dictionary sends a request on every lookup.
    name = "http_headers_direct"
    node1.query(
        f"CREATE DICTIONARY {name} (id UInt64, name String) PRIMARY KEY id "
        "SOURCE(HTTP(url 'http://resolver:8087/data/dictionary/data.tsv' format 'TabSeparated' "
        "headers(header(name 'Authorization' value 'Bearer dict_secret_token')))) "
        f"LAYOUT({layout})"
    )
    query = f"SELECT dictGet('{name}', 'name', {key})"
    try:
        reset_index_page_server_stats()
        assert node1.query(query) == "one\n"
        assert authorization_requests() > 0

        with forbidden_authorization():
            reset_index_page_server_stats()
            assert_authorization_forbidden(node1.query_and_get_error(query), secret="dict_secret_token")
            assert authorization_requests() == 0
    finally:
        node1.query(f"DROP DICTIONARY IF EXISTS {name}")


@pytest.mark.parametrize(
    "registry_url",
    [
        pytest.param("http://user:pass@resolver:8087/", id="userinfo"),
        # Without an authority the URL has no userinfo, but the schema is requested from
        # `http://user:pass@resolver:8087/schemas/ids/1`, which its path resolves to.
        pytest.param("http:http://user:pass@resolver:8087/", id="without_authority"),
    ],
)
def test_avro_schema_registry_userinfo_with_forbidden_authorization(registry_url):
    # The data is the magic byte and the schema id 1, so the schema is requested. The server has no
    # schema registry, so the request fails anyway: only the header it was sent with matters.
    query = (
        "SELECT * FROM format(AvroConfluent, 'a UInt8', '\\x00\\x00\\x00\\x00\\x01') "
        f"SETTINGS format_avro_schema_registry_url = '{registry_url}'"
    )
    reset_index_page_server_stats()
    node1.query_and_get_error(query)
    assert authorization_requests() > 0

    reset_index_page_server_stats()
    with forbidden_authorization():
        assert_authorization_forbidden(node1.query_and_get_error(query))
    assert authorization_requests() == 0


def test_avro_schema_registry_output_userinfo_with_forbidden_authorization():
    # Writing `AvroConfluent` registers the schema, with the userinfo of the registry URL as Basic credentials.
    # Over HTTP the server writes the output, `clickhouse client` would write it itself.
    query = (
        "SELECT toInt64(1) AS a FORMAT AvroConfluent "
        "SETTINGS format_avro_schema_registry_url = 'http://user:pass@resolver:8087/', "
        "output_format_avro_confluent_subject = 'subject'"
    )
    with forbidden_authorization():
        assert_authorization_forbidden(node1.http_query_and_get_error(query))

class forbidden_header:
    """Forbids `headers` in `http_forbid_headers` for the duration of the block."""

    def __init__(self, *headers):
        self.headers = "".join(f"<header>{header}</header>" for header in headers)

    def __enter__(self):
        node1.replace_in_config(CONF_PATH, FORBIDDEN_HEADER, FORBIDDEN_HEADER + self.headers)
        node1.query("SYSTEM RELOAD CONFIG")

    def __exit__(self, *args):
        node1.replace_in_config(CONF_PATH, self.headers, "")
        node1.query("SYSTEM RELOAD CONFIG")


ASYNC_INSERT_NO_WAIT = {"async_insert": 1, "wait_for_async_insert": 0}


def assert_header_forbidden(error, definition):
    header = "x-probe" if "X-Probe" in definition else "authorization"
    assert f'http header "{header}" is forbidden' in error.lower(), error
    assert "Bearer probe" not in server_part_of_error(error), error


def test_stored_s3_tables_with_forbidden_header_after_reload():
    # A stored table and a disk keep their headers in their S3 client, which checks them against the current configuration per request.
    disk_endpoint = f"http://{cluster.minio_host}:{cluster.minio_port}/{cluster.minio_bucket}/s3_headers_disk_{uuid.uuid4().hex}/"
    auth = "headers('Authorization'='Bearer probe')"
    tables = {
        "s3_reload_engine": f"(x UInt64) ENGINE = S3('http://resolver:8087/data/2025/part1.tsv', NOSIGN, 'TSV', {auth})",
        # Without a structure argument the table is a proxy that keeps the storage it built on first use.
        "s3_reload_function": f"AS s3('http://resolver:8087/data/2025/part1.tsv', NOSIGN, 'TSV', {auth})",
        "s3_reload_disk": f"(x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = disk(type = s3, endpoint = '{disk_endpoint}', "
        f"access_key_id = '{cluster.minio_access_key}', secret_access_key = '{cluster.minio_secret_key}', header = 'X-Probe: 1')",
    }
    try:
        for name, definition in tables.items():
            node1.query(f"DROP TABLE IF EXISTS {name} SYNC")
            node1.query(f"CREATE TABLE {name} {definition}")
        node1.query("INSERT INTO s3_reload_disk VALUES (1), (2)")
        reset_index_page_server_stats()
        for name in tables:
            assert node1.query(f"SELECT * FROM {name} ORDER BY ALL") == "1\n2\n"
        assert authorization_requests() > 0

        with forbidden_header("Authorization", "X-Probe"):
            reset_index_page_server_stats()
            for name, definition in tables.items():
                assert_header_forbidden(node1.query_and_get_error(f"INSERT INTO {name} VALUES (3)"), definition)
            for name in ["s3_reload_engine", "s3_reload_function"]:
                assert_header_forbidden(node1.query_and_get_error(f"SELECT * FROM {name}"), tables[name])
            assert authorization_requests() == 0
            # A header that is not forbidden is still sent.
            assert node1.query(
                "SELECT * FROM s3('http://resolver:8087/data/2025/part1.tsv', NOSIGN, 'TSV', headers('X-Allowed'='1')) ORDER BY ALL"
            ) == "1\n2\n"

        node1.query("INSERT INTO s3_reload_disk VALUES (3)")
        assert node1.query("SELECT * FROM s3_reload_disk ORDER BY ALL") == "1\n2\n3\n"
    finally:
        for name in tables:
            node1.query(f"DROP TABLE IF EXISTS {name} SYNC")


def s3_read_redirects():
    return int(node1.query("SELECT sum(value) FROM system.events WHERE event = 'S3ReadRequestsRedirects'"))


def test_s3_redirect_with_forbidden_authorization():
    # The header is forbidden while an S3 request waits for its `307`, so the redirect target must not be requested.
    resolver_id = cluster.get_container_id("resolver")
    markers = ["/tmp/s3_redirect_hold.armed", "/tmp/s3_redirect_hold.arrived", "/tmp/s3_redirect_hold.release"]
    # With adaptive timeouts the held first attempt times out, and its retry is checked as a new request, not as a redirect.
    query = (
        "SELECT * FROM s3('http://resolver:8087/data/s3_redirect_hold/part1.tsv', NOSIGN, 'TSV', 'x UInt64', "
        "headers('Authorization'='Bearer probe')) SETTINGS s3_use_adaptive_timeouts = 0"
    )
    try:
        cluster.exec_in_container(resolver_id, ["rm", "-f"] + markers)
        reset_index_page_server_stats(8088)
        assert node1.query(query) == "1\n2\n"
        assert authorization_requests(8088) > 0

        reset_index_page_server_stats(8088)
        redirects = s3_read_redirects()
        cluster.exec_in_container(resolver_id, ["touch", markers[0]])
        request = node1.get_query_request(query)
        # The mock on 8087 serves nothing else, its stats included, until it is released.
        cluster.exec_in_container(
            resolver_id,
            ["bash", "-c", f"for i in $(seq 600); do [ -f {markers[1]} ] && exit 0; sleep 0.1; done; exit 1"],
        )
        with forbidden_header("Authorization"):
            cluster.exec_in_container(resolver_id, ["touch", markers[2]])
            assert_header_forbidden(request.get_error(), query)
        # The refused request is the `307` hop, not a retry after a timeout.
        assert s3_read_redirects() > redirects
        assert get_index_page_server_stats(8088) == {}
    finally:
        cluster.exec_in_container(resolver_id, ["rm", "-f", markers[0]])
        cluster.exec_in_container(resolver_id, ["touch", markers[2]])


def test_stored_s3_tables_with_forbidden_header_on_restart():
    # Stored tables load after a restart with their header forbidden, and their requests are refused.
    minio_url = f"http://{cluster.minio_host}:{cluster.minio_port}/{cluster.minio_bucket}/s3_headers_restart_{uuid.uuid4().hex}"
    minio = f"'minio', '{cluster.minio_secret_key}'"
    auth = "headers('Authorization'='Bearer probe')"
    probe = "headers('X-Probe'='1')"
    tables = {
        "s3_restart_format": f"(x UInt64) ENGINE = S3('http://resolver:8087/data/2025/part1.tsv', NOSIGN, 'TSV', {auth})",
        # Without a format: every load detects it from the data.
        "s3_restart_auto": f"(x UInt64) ENGINE = S3('http://resolver:8087/data/no_extension/part1', NOSIGN, {auth})",
        # With a structure argument the table builds its storage at load.
        "s3_restart_function": f"AS s3('http://resolver:8087/data/no_extension/part1', NOSIGN, 'auto', 'x UInt64', {auth})",
        "s3_restart_glob": f"AS s3('{minio_url}/glob/*', {minio}, 'auto', 'x UInt64', {probe})",
        # The hive partitioning of a glob is discovered on first use.
        "s3_restart_hive": f"(x UInt64) ENGINE = S3('http://resolver:8087/data/hive_glob/*/part.tsv', NOSIGN, 'TSV', {auth})",
        # A table function lists its glob at load, and on first use when that listing fails.
        "s3_restart_hive_function": f"AS s3('http://resolver:8087/data/hive_glob/*/part.tsv', NOSIGN, 'TSV', 'x UInt64', {auth})",
        "s3_restart_truncate": f"(x UInt64) ENGINE = S3('{minio_url}/truncate.tsv', {minio}, 'TSV', {probe})",
    }
    if node1.with_remote_database_disk:
        # Its definition is edited in its metadata file, which a remote database disk does not keep locally.
        del tables["s3_restart_auto"]
    for x in [1, 2]:
        node1.query(f"INSERT INTO FUNCTION s3('{minio_url}/glob/part{x}', {minio}, 'TSV', 'x UInt64') VALUES ({x})")
    try:
        for name, definition in tables.items():
            node1.query(f"DROP TABLE IF EXISTS {name}")
            node1.query(f"CREATE TABLE {name} {definition}")
        node1.query("INSERT INTO s3_restart_truncate VALUES (1), (2)")
        if "s3_restart_auto" in tables:
            # The detected format is stored since 24.12: remove it, as older versions wrote the definition.
            metadata_path = node1.query("SELECT metadata_path FROM system.tables WHERE name = 's3_restart_auto'").strip()
            node1.query("DETACH TABLE s3_restart_auto")
            node1.replace_in_config(f"/var/lib/clickhouse/{metadata_path}", ", 'CSV')", ")")
            node1.query("ATTACH TABLE s3_restart_auto")
            assert "'CSV'" not in node1.query("SHOW CREATE TABLE s3_restart_auto FORMAT TSVRaw")

        with forbidden_header("Authorization", "X-Probe"):
            reset_index_page_server_stats()
            node1.restart_clickhouse()
            # Before an `ATTACH`, which builds the client again.
            assert_header_forbidden(node1.query_and_get_error("TRUNCATE TABLE s3_restart_truncate"), tables["s3_restart_truncate"])
            for attach_again in [False, True]:
                # Else the format is taken from the cache, without a request.
                node1.query("SYSTEM DROP SCHEMA CACHE FOR S3")
                for name, definition in tables.items():
                    if attach_again:
                        node1.query(f"DETACH TABLE {name}")
                        node1.query(f"ATTACH TABLE {name}")
                    assert node1.query(f"SELECT count() FROM system.tables WHERE database = 'default' AND name = '{name}'") == "1\n"
                    assert_header_forbidden(node1.query_and_get_error(f"SELECT * FROM {name}"), definition)
                    assert_header_forbidden(node1.query_and_get_error(f"INSERT INTO {name} VALUES (3)"), definition)
                    # Refused before the insert is queued, so its rows are not acknowledged and then lost.
                    error = node1.query_and_get_error(f"INSERT INTO {name} VALUES (3)", settings=ASYNC_INSERT_NO_WAIT)
                    assert_header_forbidden(error, definition)
            assert authorization_requests() == 0
            # A table loaded with `NOSIGN` sends no headers, so a listing would not carry the forbidden one.
            assert [key for key in get_index_page_server_stats() if "hive_glob" in key] == []

        # Until it is attached again, a table whose format was not detected names itself in the error, also after a rename.
        node1.query("RENAME TABLE s3_restart_function TO s3_restart_renamed")
        tables["s3_restart_renamed"] = tables.pop("s3_restart_function")
        error = node1.query_and_get_error("SELECT * FROM s3_restart_renamed")
        assert "run DETACH TABLE default.s3_restart_renamed and ATTACH TABLE default.s3_restart_renamed" in error, error
        assert node1.query("SELECT x, date FROM s3_restart_hive_function ORDER BY ALL") == "1\t2025-01-01\n2\t2025-01-02\n"

        # After the ban is lifted, the formats are detected at the next attach, and the first read lists the hive glob.
        for name in tables:
            node1.query(f"DETACH TABLE {name}")
            node1.query(f"ATTACH TABLE {name}")
            assert node1.query(f"SELECT * FROM {name} ORDER BY ALL") == "1\n2\n"
        assert node1.query("SELECT x, date FROM s3_restart_hive ORDER BY ALL") == "1\t2025-01-01\n2\t2025-01-02\n"
    finally:
        for name in tables:
            node1.query(f"DROP TABLE IF EXISTS {name}")


SYNC_LOAD_CONFIG_PATH = "/etc/clickhouse-server/config.d/sync_load_databases.xml"
NO_RETRIES_CONFIG_PATH = "/etc/clickhouse-server/users.d/no_retries.xml"


@pytest.mark.parametrize(
    "engine, collection_arguments, path, expected, is_writable",
    [
        pytest.param("S3", "no_sign_request = 1", "data/no_extension/part1", "3\n", True, id="s3"),
        pytest.param("URL", "compression_method = 'none'", "data/2025/part*", "12\n", False, id="url_wildcard"),
    ],
)
def test_stored_object_storage_table_without_format_endpoint_down_on_restart(
    engine, collection_arguments, path, expected, is_writable
):
    # A stored table whose format cannot be detected because its endpoint is down loads, also when the server waits for it.
    def write_config(path, config):
        node1.exec_in_container(["bash", "-c", f"echo '<clickhouse>{config}</clickhouse>' > {path}"])

    collection = f"endpoint_down_{engine}"
    table = f"endpoint_down_without_format_{engine}"
    data_url = f"http://resolver:8087/{path}"
    node1.query(f"DROP TABLE IF EXISTS {table}")
    node1.query(f"DROP NAMED COLLECTION IF EXISTS {collection}")
    node1.query(f"CREATE NAMED COLLECTION {collection} AS url = '{data_url}', {collection_arguments}, format = 'TSV'")
    try:
        node1.query(
            f"CREATE TABLE {table} (x UInt64) ENGINE = {engine}({collection})",
            settings={"allow_url_wildcard_from_index_pages": 1},
        )
        assert node1.query(f"SELECT sum(x) FROM {table}") == expected
        # Like the definition of a table created before 24.12, which has no format.
        node1.query(f"ALTER NAMED COLLECTION {collection} SET format = 'auto', url = 'http://127.0.0.1:1/{path}'")
        # Else the client retries the refused connection for minutes.
        write_config(
            NO_RETRIES_CONFIG_PATH,
            "<profiles><default><s3_retry_attempts>0</s3_retry_attempts><http_max_tries>1</http_max_tries></default></profiles>",
        )
        write_config(SYNC_LOAD_CONFIG_PATH, "<async_load_databases>false</async_load_databases>")
        node1.restart_clickhouse()

        assert node1.query(f"SELECT name FROM system.tables WHERE name = '{table}'") == f"{table}\n"
        queries = [f"SELECT * FROM {table}"]
        if is_writable:
            queries.append(f"INSERT INTO {table} VALUES (3)")
        for query in queries:
            for settings in [{}, ASYNC_INSERT_NO_WAIT]:
                error = node1.query_and_get_error(query, settings=settings)
                assert "Connection refused" in error, error

        node1.query(f"ALTER NAMED COLLECTION {collection} SET url = '{data_url}'")
        node1.query(f"DETACH TABLE {table}")
        node1.query(f"ATTACH TABLE {table}")
        assert node1.query(f"SELECT sum(x) FROM {table}") == expected
    finally:
        node1.exec_in_container(["rm", "-f", SYNC_LOAD_CONFIG_PATH])
        node1.restart_clickhouse()
        node1.query(f"DROP TABLE IF EXISTS {table}")
        node1.query(f"DROP NAMED COLLECTION IF EXISTS {collection}")
        node1.exec_in_container(["rm", "-f", NO_RETRIES_CONFIG_PATH])
        node1.query("SYSTEM RELOAD CONFIG")


S3_ENDPOINT_CONFIG_PATH = "/etc/clickhouse-server/config.d/s3_endpoint_header.xml"


def write_s3_endpoint_header(header, endpoint="http://resolver:8087/data/"):
    node1.exec_in_container(
        [
            "bash",
            "-c",
            f"echo '<clickhouse><s3><endpoint_header><endpoint>{endpoint}</endpoint><header>{header}</header>"
            f"<use_environment_credentials>false</use_environment_credentials></endpoint_header></s3></clickhouse>' "
            f"> {S3_ENDPOINT_CONFIG_PATH}",
        ]
    )


@pytest.mark.parametrize("insert_first", [pytest.param(False, id="select"), pytest.param(True, id="insert")])
def test_s3_table_endpoint_header_replaced_with_allowed_one(insert_first):
    # A table uses the endpoint header that replaced a forbidden one at the same reload.
    settings = {"s3_allow_server_credentials_in_user_queries": 1}

    def check_select():
        assert node1.query("SELECT * FROM s3_endpoint_header ORDER BY ALL", settings=settings) == "1\n2\n"

    def check_insert():
        error = node1.query_and_get_error("INSERT INTO s3_endpoint_header VALUES (3)", settings=settings)
        assert "already exists" in error, error

    try:
        write_s3_endpoint_header("Authorization: Bearer old")
        node1.query("SYSTEM RELOAD CONFIG")
        node1.query("DROP TABLE IF EXISTS s3_endpoint_header")
        node1.query(
            "CREATE TABLE s3_endpoint_header (x UInt64) ENGINE = S3('http://resolver:8087/data/2025/part1.tsv', 'TSV')",
            settings=settings,
        )
        reset_index_page_server_stats()
        check_select()
        assert authorization_requests() > 0

        write_s3_endpoint_header("X-Allowed: 1")
        with forbidden_authorization():
            reset_index_page_server_stats()
            # The first query replaces the client, so the second one would pass without its own check.
            for check in [check_insert, check_select] if insert_first else [check_select, check_insert]:
                check()
            assert authorization_requests() == 0
    finally:
        node1.query("DROP TABLE IF EXISTS s3_endpoint_header")
        node1.exec_in_container(["rm", "-f", S3_ENDPOINT_CONFIG_PATH])
        node1.query("SYSTEM RELOAD CONFIG")


def test_async_insert_into_iceberg_table_with_forbidden_header():
    # An insert into the table or through a view is refused before it is queued, even if no request to the storage is needed until its flush.
    # The bucket is public, as the client of a table with credentials does not follow the endpoint config.
    bucket = f"iceberg-header-{uuid.uuid4().hex}"
    cluster.create_minio_buckets([bucket], set_public_policy=True)
    # The path is unique as well: the metadata cache does not tell buckets apart.
    url = f"http://{cluster.minio_host}:{cluster.minio_port}/{bucket}/{bucket}/"
    settings = {
        "allow_insert_into_iceberg": 1,
        "s3_allow_server_credentials_in_user_queries": 1,
        # The metadata comes from the cache.
        "iceberg_metadata_staleness_ms": 3600000,
    }
    try:
        write_s3_endpoint_header("X-Probe: 1", url)
        node1.query("SYSTEM RELOAD CONFIG")
        node1.query(f"CREATE TABLE iceberg_header (x Int64) ENGINE = IcebergS3('{url}')", settings=settings)
        node1.query("CREATE TABLE iceberg_header_source (x Int64) ENGINE = Null")
        node1.query("CREATE MATERIALIZED VIEW iceberg_header_view TO iceberg_header AS SELECT x FROM iceberg_header_source")
        node1.query("INSERT INTO iceberg_header VALUES (1)", settings=settings)
        assert node1.query("SELECT * FROM iceberg_header", settings=settings) == "1\n"

        with forbidden_header("X-Probe"):
            for table in ["iceberg_header_source", "iceberg_header"]:
                for mode in [{}, ASYNC_INSERT_NO_WAIT]:
                    error = node1.query_and_get_error(f"INSERT INTO {table} VALUES (2)", settings={**settings, **mode})
                    assert 'http header "x-probe" is forbidden' in error.lower(), error

            # The view uses the endpoint header that replaced the forbidden one.
            write_s3_endpoint_header("X-Allowed: 1", url)
            node1.query("SYSTEM RELOAD CONFIG")
            node1.query("INSERT INTO iceberg_header_source VALUES (3)", settings={**settings, **ASYNC_INSERT_NO_WAIT})
            node1.query("SYSTEM FLUSH ASYNC INSERT QUEUE")
            assert node1.query("SELECT * FROM iceberg_header ORDER BY ALL", settings=settings) == "1\n3\n"
    finally:
        for table in ["iceberg_header_view", "iceberg_header_source", "iceberg_header"]:
            node1.query(f"DROP TABLE IF EXISTS {table}")
        node1.exec_in_container(["rm", "-f", S3_ENDPOINT_CONFIG_PATH])
        node1.query("SYSTEM RELOAD CONFIG")


def test_async_insert_into_url_database_table_with_globs():
    # A table of a `URL` database asks the storage behind it before an insert is queued. Paths with globs can only be read.
    config_path = "/etc/clickhouse-server/config.d/url_scheme_mappers.xml"
    bucket = f"url-database-{uuid.uuid4().hex}"
    cluster.create_minio_buckets([bucket], set_public_policy=True)
    cluster.minio_client.put_object(bucket, "part1.tsv", io.BytesIO(b"1\n"), 2)
    minio = f"http://{cluster.minio_host}:{cluster.minio_port}"
    # The bucket is public, so the requests to it are not signed.
    config = (
        f'<clickhouse><url_scheme_mappers><gs><to replace="1">{minio}/{{bucket}}</to></gs></url_scheme_mappers>'
        f"<s3><url_globs><endpoint>{minio}/{bucket}/</endpoint>"
        "<use_environment_credentials>false</use_environment_credentials></url_globs></s3></clickhouse>"
    )
    try:
        node1.exec_in_container(["bash", "-c", f"echo '{config}' > {config_path}"])
        node1.query("SYSTEM RELOAD CONFIG")
        node1.query(f"CREATE DATABASE url_globs ENGINE = URL('gs://{bucket}/')")
        assert node1.query("SELECT * FROM url_globs.`part*.tsv`") == "1\n"
        for mode in [{}, ASYNC_INSERT_NO_WAIT]:
            error = node1.query_and_get_error("INSERT INTO url_globs.`part*.tsv` VALUES (2)", settings=mode)
            assert "DATABASE_ACCESS_DENIED" in error, error
    finally:
        node1.query("DROP DATABASE IF EXISTS url_globs")
        node1.exec_in_container(["rm", "-f", config_path])
        node1.query("SYSTEM RELOAD CONFIG")


def test_async_insert_ignores_view_into_alias_of_unreadable_file():
    # Both insert modes skip a view behind an `Alias` whose target cannot be resolved.
    # This is not a stateless test, since such a target fails every scan of `system.tables` on the server.
    path = "/var/lib/clickhouse/user_files/alias_target.jsonl"

    def write_target(content):
        node1.exec_in_container(["bash", "-c", f"echo '{content}' > {path}"])

    try:
        write_target('{"id": 1}')
        node1.query("CREATE DATABASE alias_files ENGINE = URL('file://')")
        node1.query("CREATE TABLE alias_source (id Int32) ENGINE = Memory")
        node1.query(f"CREATE TABLE alias_target ENGINE = Alias('alias_files', '{path}')")
        node1.query("CREATE MATERIALIZED VIEW alias_view TO alias_target AS SELECT id FROM alias_source")
        write_target("not json")
        for async_insert in [0, 1]:
            settings = {"async_insert": async_insert, "wait_for_async_insert": 1, "materialized_views_ignore_errors": 1}
            node1.query("INSERT INTO alias_source VALUES (1)", settings=settings)
        assert node1.query("SELECT count() FROM alias_source") == "2\n"
    finally:
        write_target('{"id": 1}')
        for table in ["alias_view", "alias_target", "alias_source"]:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        node1.query("DROP DATABASE IF EXISTS alias_files")
        node1.exec_in_container(["rm", "-f", path])


DELTA_REGION_CONFIG_PATH = "/etc/clickhouse-server/config.d/s3_delta_region.xml"
SERVER_CREDENTIALS_CONFIG_PATH = "/etc/clickhouse-server/users.d/s3_server_credentials.xml"


def test_stored_delta_lake_table_request_payer_forbidden_on_restart():
    if node1.is_built_with_memory_sanitizer():
        pytest.skip("MSan builds do not have delta-kernel-rs")

    # delta-kernel sends the requests of a `DeltaLake` table with its own client, which gets the request payer header.
    def request_payer_requests():
        return get_index_page_server_stats().get("x-amz-request-payer", 0)

    def write_config(path, config):
        node1.exec_in_container(["bash", "-c", f"echo '<clickhouse>{config}</clickhouse>' > {path}"])

    try:
        # With a region, a read sends no request to detect it: the first request comes from delta-kernel.
        write_config(
            DELTA_REGION_CONFIG_PATH,
            "<s3><delta_region><endpoint>http://resolver:8087/data/delta/</endpoint><region>us-east-1</region></delta_region></s3>",
        )
        # Else a stored table loads without its headers.
        write_config(
            SERVER_CREDENTIALS_CONFIG_PATH,
            "<profiles><default><s3_allow_server_credentials_in_user_queries>1</s3_allow_server_credentials_in_user_queries>"
            "</default></profiles>",
        )
        node1.query("SYSTEM RELOAD CONFIG")
        node1.query("DROP TABLE IF EXISTS delta_request_payer")
        # Signed: delta-kernel sends the request payer header only with a signature.
        node1.query(
            "CREATE TABLE delta_request_payer (x UInt64) "
            "ENGINE = DeltaLake('http://resolver:8087/data/delta/', 'key', 'secret', headers('x-amz-request-payer'='requester'))"
        )
        # There is no table at the endpoint, so the read fails after the requests of delta-kernel.
        reset_index_page_server_stats()
        node1.query_and_get_error("SELECT * FROM delta_request_payer")
        assert request_payer_requests() > 0

        with forbidden_header("x-amz-request-payer"):
            reset_index_page_server_stats()
            node1.restart_clickhouse()
            error = node1.query_and_get_error("SELECT * FROM delta_request_payer")
            assert request_payer_requests() == 0
            assert 'http header "x-amz-request-payer" is forbidden' in error.lower(), error
    finally:
        node1.query("DROP TABLE IF EXISTS delta_request_payer")
        node1.exec_in_container(["rm", "-f", DELTA_REGION_CONFIG_PATH, SERVER_CREDENTIALS_CONFIG_PATH])
        node1.query("SYSTEM RELOAD CONFIG")


URL_WILDCARD_AUTH = "headers('Authorization'='Bearer probe')"


def test_stored_url_wildcard_table_with_forbidden_header_after_reload():
    # A stored wildcard `URL` table keeps its headers in its object storage, and its reads check them against the current configuration.
    table_name = "url_wildcard_reload"
    definition = f"(x UInt64) ENGINE = URL('http://resolver:8087/data/2025/part*.tsv', 'TSV', {URL_WILDCARD_AUTH})"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    node1.query(f"CREATE TABLE {table_name} {definition}")
    try:
        reset_index_page_server_stats()
        assert node1.query(f"SELECT sum(x) FROM {table_name}") == "12\n"
        assert authorization_requests() > 0

        with forbidden_header("Authorization"):
            reset_index_page_server_stats()
            assert_header_forbidden(node1.query_and_get_error(f"SELECT sum(x) FROM {table_name}"), definition)
            assert authorization_requests() == 0
            # A header that is not forbidden is still sent.
            assert node1.query(
                "SELECT sum(x) FROM url('http://resolver:8087/data/2025/part*.tsv', 'TSV', 'x UInt64', headers('X-Allowed'='1'))"
            ) == "12\n"
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table_name}")


def test_stored_url_wildcard_tables_with_forbidden_header_on_restart():
    # Stored wildcard `URL` tables load after a restart with their header forbidden, and their reads are refused.
    userinfo_tables = ["url_wildcard_restart_userinfo", "url_wildcard_restart_userinfo_first_option"]
    tables = {
        "url_wildcard_restart_format": f"(x UInt64) ENGINE = URL('http://resolver:8087/data/2025/part*.tsv', 'TSV', {URL_WILDCARD_AUTH})",
        # Without an extension in the path, a load without a format detects it from the data.
        "url_wildcard_restart_auto": f"(x UInt64) ENGINE = URL('http://resolver:8087/data/2025/part*', {URL_WILDCARD_AUTH})",
        # The userinfo of the URL is sent as `Authorization`.
        userinfo_tables[0]: "(x UInt64) ENGINE = URL('http://user:pass@resolver:8087/data/2025/part*')",
        # Every request starts with the first failover option, which sends the userinfo.
        userinfo_tables[1]: "(x UInt64) ENGINE = URL('http://{user:pass@resolver|resolver}:8087/data/2025/part*')",
    }
    without_format = ["url_wildcard_restart_auto", *userinfo_tables]

    def assert_refused(name, error):
        if name in userinfo_tables:
            assert_authorization_forbidden(error, secret="user:pass")
        else:
            assert_header_forbidden(error, tables[name])

    try:
        for name, definition in tables.items():
            node1.query(f"DROP TABLE IF EXISTS {name}")
            node1.query(f"CREATE TABLE {name} {definition}")
        # Relative to the database disk, which is remote in the `db disk` configuration.
        metadata_paths = {
            name: node1.query(
                f"SELECT metadata_path FROM system.tables WHERE database = currentDatabase() AND name = '{name}'"
            ).strip()
            for name in without_format
        }

        with forbidden_header("Authorization"):
            reset_index_page_server_stats()
            node1.stop_clickhouse()
            try:
                # The detected format is stored since 24.12: remove it, as older versions wrote the definition.
                for name, metadata_path in metadata_paths.items():
                    replace_text_in_metadata(node1, metadata_path, ", 'TSV'", "")
                    assert "'TSV'" not in read_metadata(node1, metadata_path)
            finally:
                node1.start_clickhouse()
            for attach_again in [False, True]:
                for name in tables:
                    if attach_again:
                        node1.query(f"DETACH TABLE {name}")
                        node1.query(f"ATTACH TABLE {name}")
                    assert node1.query(f"SELECT count() FROM system.tables WHERE database = 'default' AND name = '{name}'") == "1\n"
                    assert_refused(name, node1.query_and_get_error(f"SELECT sum(x) FROM {name}"))
            assert authorization_requests() == 0

        for name in without_format:
            error = node1.query_and_get_error(f"SELECT sum(x) FROM {name}")
            assert f"run DETACH TABLE default.{name} and ATTACH TABLE default.{name}" in error, error

        for name in tables:
            node1.query(f"DETACH TABLE {name}")
            node1.query(f"ATTACH TABLE {name}")
            assert node1.query(f"SELECT sum(x) FROM {name}") == "12\n"
    finally:
        for name in tables:
            node1.query(f"DROP TABLE IF EXISTS {name}")


def test_stored_url_wildcard_table_restart_with_userinfo_in_later_failover_option():
    # The first option sends no userinfo, so a stored definition without a format still detects it and reads.
    table_name = "url_wildcard_userinfo_later_option"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    node1.query(
        f"CREATE TABLE {table_name} (x UInt64) "
        "ENGINE = URL('http://{resolver|user:pass@resolver}:8087/data/2025/part*')"
    )
    try:
        metadata_path = node1.query(
            f"SELECT metadata_path FROM system.tables WHERE database = currentDatabase() AND name = '{table_name}'"
        ).strip()

        with forbidden_authorization():
            reset_index_page_server_stats()
            node1.stop_clickhouse()
            try:
                replace_text_in_metadata(node1, metadata_path, ", 'TSV'", "")
                assert "'TSV'" not in read_metadata(node1, metadata_path)
            finally:
                node1.start_clickhouse()

            assert node1.query(f"SELECT sum(x) FROM {table_name}") == "12\n"
            assert authorization_requests() == 0
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize(
    "held_request, path",
    [
        pytest.param("GET /data/web_hold/listing/", "/data/web_hold/listing/part*.tsv", id="listing"),
        pytest.param("HEAD /data/web_hold/probe/held.tsv", "/data/web_hold/probe/held*.tsv", id="probe"),
        pytest.param("GET /data/web_hold/data/held.tsv", "/data/web_hold/data/held*.tsv", id="data"),
    ],
)
def test_stored_url_wildcard_request_after_forbidden_header(held_request, path):
    # The header is forbidden while a request of the read waits for a redirect, so the redirect is not followed.
    table_name = "url_wildcard_held_request"
    resolver_id = cluster.get_container_id("resolver")
    markers = ["/tmp/redirect_hold.arrived", "/tmp/redirect_hold.release"]
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    # Without hive partitioning the first read does not list the storage for a sample path before its own requests.
    node1.query(
        f"CREATE TABLE {table_name} (x UInt64) ENGINE = URL('http://resolver:8087{path}', 'TSV', {URL_WILDCARD_AUTH})",
        settings={"allow_url_wildcard_from_index_pages": 1, "use_hive_partitioning": 0},
    )
    try:
        cluster.exec_in_container(resolver_id, ["rm", "-f"] + markers)
        reset_index_page_server_stats()
        request = node1.get_query_request(
            f"SELECT sum(x) FROM {table_name} SETTINGS max_http_get_redirects = 1, http_max_tries = 1, use_hive_partitioning = 0"
        )
        # The mock serves nothing else, its stats included, until it is released.
        cluster.exec_in_container(
            resolver_id,
            ["bash", "-c", f"for i in $(seq 600); do [ -f {markers[0]} ] && exit 0; sleep 0.1; done; exit 1"],
        )

        with forbidden_authorization():
            cluster.exec_in_container(resolver_id, ["touch", markers[1]])
            assert_authorization_forbidden(request.get_error(), "Bearer probe")
        stats = get_index_page_server_stats()
        requests = {key: count for key, count in stats.items() if key != "Authorization"}
        assert requests[held_request] == 1, stats
        assert all(key.split(" ")[1].startswith("/data/web_hold/") for key in requests), stats
        assert stats["Authorization"] == sum(requests.values()), stats
    finally:
        cluster.exec_in_container(resolver_id, ["touch", markers[1]])
        node1.query(f"DROP TABLE IF EXISTS {table_name}")
