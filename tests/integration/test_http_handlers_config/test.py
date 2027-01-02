import contextlib
import os
import time
import urllib.error
import urllib.parse
import urllib.request

from helpers.cluster import ClickHouseCluster


class SimpleCluster:
    def close(self):
        self.cluster.shutdown()

    def __init__(self, cluster, name, config_dir):
        self.cluster = cluster
        self.instance = self.add_instance(name, config_dir)
        cluster.start()

    def add_instance(self, name, config_dir):
        return self.cluster.add_instance(
            name,
            main_configs=[os.path.join(config_dir, "config.xml")],
            user_configs=["users.d/users.yaml"],
        )


def test_dynamic_query_handler():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_dynamic_query_handler"),
            "dynamic_handler",
            "test_dynamic_handler",
        )
    ) as cluster:
        test_query = urllib.parse.quote_plus(
            "SELECT * FROM system.settings WHERE name = 'max_threads'"
        )

        assert (
            404
            == cluster.instance.http_request(
                "?max_threads=1", method="GET", headers={"XXX": "xxx"}
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_dynamic_handler_get?max_threads=1",
                method="POST",
                headers={"XXX": "xxx"},
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_dynamic_handler_get?max_threads=1",
                method="GET",
                headers={"XXX": "bad"},
            ).status_code
        )

        assert (
            400
            == cluster.instance.http_request(
                "test_dynamic_handler_get?max_threads=1",
                method="GET",
                headers={"XXX": "xxx"},
            ).status_code
        )

        res_default = cluster.instance.http_request(
            "test_dynamic_handler_get?max_threads=1&get_dynamic_handler_query="
            + test_query,
            method="GET",
            headers={"XXX": "xxx"},
        )
        assert 200 == res_default.status_code
        assert (
            "text/tab-separated-values; charset=UTF-8"
            == res_default.headers["content-type"]
        )

        res_custom_ct = cluster.instance.http_request(
            "test_dynamic_handler_get_custom_content_type?max_threads=1&get_dynamic_handler_query="
            + test_query,
            method="GET",
            headers={"XXX": "xxx"},
        )
        assert 200 == res_custom_ct.status_code
        assert (
            "application/whatever; charset=cp1337"
            == res_custom_ct.headers["content-type"]
        )
        assert "it works" == res_custom_ct.headers["X-Test-Http-Response-Headers-Works"]
        assert (
            "also works"
            == res_custom_ct.headers["X-Test-Http-Response-Headers-Even-Multiple"]
        )

        assert (
            cluster.instance.http_request(
                "test_dynamic_handler_auth_with_password?query=select+currentUser()"
            )
            .content.strip()
            .decode()
            == "with_password"
        )
        assert (
            cluster.instance.http_request(
                "test_dynamic_handler_auth_with_password_fail?query=select+currentUser()"
            ).status_code
            == 403
        )
        assert (
            cluster.instance.http_request(
                "test_dynamic_handler_auth_without_password?query=select+currentUser()"
            )
            .content.strip()
            .decode()
            == "without_password"
        )
        # The request owns the query of this handler, so it can also choose its settings.
        assert (
            cluster.instance.http_request(
                "test_dynamic_handler_auth_without_password?query=select+getSetting('max_threads')&max_threads=3"
            ).text
            == "3\n"
        )

        # The 404 for an unknown path suggests the closest configured rule URL, but never the requested
        # path itself, and never the URL of a rule that also needs a header.
        hint = "Maybe you meant /test_dynamic_handler_auth_without_password."
        res = cluster.instance.http_request("test_dynamic_handler_auth_without_passwor")
        assert 404 == res.status_code
        assert hint in res.text
        res = cluster.instance.http_request(
            "test_dynamic_handler_auth_without_password", method="POST"
        )
        assert 404 == res.status_code
        assert hint not in res.text
        res = cluster.instance.http_request(
            "test_dynamic_handler_auth_without_password?x=1", method="POST"
        )
        assert 404 == res.status_code
        assert hint not in res.text
        res = cluster.instance.http_request("test_dynamic_handler_ge")
        assert 404 == res.status_code
        assert "Maybe you meant /test_dynamic_handler_get." not in res.text


def test_dynamic_handler_put_delete_still_readonly():
    # SQL-defined handlers (CREATE HANDLER) may run modifying queries over PUT and DELETE, but that
    # relaxation must not leak to config-defined dynamic_query_handler rules: a PUT or DELETE request
    # matching such a rule must still force readonly, so a user-supplied modifying query is rejected.
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(
                __file__, "test_dynamic_handler_put_delete_still_readonly"
            ),
            "dynamic_handler",
            "test_dynamic_handler",
        )
    ) as cluster:
        select_query = urllib.parse.quote_plus("SELECT 1")
        modifying_query = urllib.parse.quote_plus(
            "CREATE DATABASE IF NOT EXISTS test_put_delete_db"
        )

        modifying_query_body = "CREATE DATABASE IF NOT EXISTS test_default_query_put_db"

        for method in ("PUT", "DELETE"):
            # A read-only query is allowed over PUT/DELETE for a config handler (nothing to force).
            res_select = cluster.instance.http_request(
                "test_dynamic_handler_put_delete?get_dynamic_handler_query="
                + select_query,
                method=method,
            )
            assert 200 == res_select.status_code, method
            assert "1" == res_select.content.strip().decode(), method

            # A modifying query over PUT/DELETE must be rejected: config handlers keep readonly forced.
            res_modify = cluster.instance.http_request(
                "test_dynamic_handler_put_delete?get_dynamic_handler_query="
                + modifying_query,
                method=method,
            )
            assert 200 != res_modify.status_code, method
            assert (
                "Cannot execute query in readonly mode" in res_modify.content.decode()
            ), method


        # The default query parameter name is also used by configured dynamic handlers. It must not
        # enable the built-in path-upload mutation exception for a handler-owned PUT route.
        res_default_modify = cluster.instance.http_request(
            "test_dynamic_handler_default_query_put",
            method="PUT",
            data=modifying_query_body,
        )
        assert 200 != res_default_modify.status_code
        assert "Cannot execute query in readonly mode" in res_default_modify.content.decode()

        # A configured handler that owns a path with a format-looking suffix must also keep the
        # request readonly; the built-in path-upload exception is only for its catch-all handler.
        res_default_suffix_modify = cluster.instance.http_request(
            "test_dynamic_handler_default_query_put.CSV",
            method="PUT",
            data=modifying_query_body,
        )
        assert 200 != res_default_suffix_modify.status_code
        assert "Cannot execute query in readonly mode" in res_default_suffix_modify.content.decode()


def test_predefined_query_handler():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_predefined_query_handler"),
            "predefined_handler",
            "test_predefined_handler",
        )
    ) as cluster:
        assert (
            404
            == cluster.instance.http_request(
                "?max_threads=1", method="GET", headers={"XXX": "xxx"}
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_predefined_handler_get?max_threads=1",
                method="GET",
                headers={"XXX": "bad"},
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_predefined_handler_get?max_threads=1",
                method="POST",
                headers={"XXX": "xxx"},
            ).status_code
        )

        assert (
            400
            == cluster.instance.http_request(
                "test_predefined_handler_get?max_threads=1",
                method="GET",
                headers={"XXX": "xxx"},
            ).status_code
        )

        res1 = cluster.instance.http_request(
            "test_predefined_handler_get?max_threads=1&setting_name=max_threads",
            method="GET",
            headers={"XXX": "xxx"},
        )
        assert b"max_threads\t1\n" == res1.content
        assert (
            "text/tab-separated-values; charset=UTF-8" == res1.headers["content-type"]
        )

        res2 = cluster.instance.http_request(
            "query_param_with_url/max_threads?max_threads=1&max_final_threads=1",
            headers={"XXX": "max_final_threads"},
        )
        assert b"max_final_threads\t1\nmax_threads\t1\n" == res2.content
        assert "application/generic+one" == res2.headers["content-type"]
        assert "it works" == res2.headers["X-Test-Http-Response-Headers-Works"]
        assert (
            "also works" == res2.headers["X-Test-Http-Response-Headers-Even-Multiple"]
        )

        cluster.instance.query(
            "CREATE TABLE test_table (id UInt32, data String) Engine=TinyLog"
        )
        res3 = cluster.instance.http_request(
            "test_predefined_handler_post_body?id=100",
            method="POST",
            data="TEST".encode("utf8"),
        )
        assert res3.status_code == 200
        assert cluster.instance.query("SELECT * FROM test_table") == "100\tTEST\n"
        cluster.instance.query("DROP TABLE test_table")

        # `_request_body` is bound from the request body only. A capture group binding it would leave the body
        # unread, and the unread body would be appended to the handler's query, extending its SQL.
        res_capture = cluster.instance.http_request(
            "test_predefined_handler_request_body_capture/bob",
            method="POST",
            data="UNION ALL SELECT 1+1".encode("utf8"),
        )
        assert res_capture.status_code != 200
        assert b"BAD_ARGUMENTS" in res_capture.content

        # A `_request_body` left in a named session must not be used either: it would leave the body unread, and
        # the unread body would be appended to the handler's query. The parameter is bound from the current body.
        session_params = {"session_id": "test_predefined_handler_request_body_session"}
        res_set = cluster.instance.http_request(
            "test_predefined_handler_request_body_session_query",
            method="POST",
            params={**session_params, "query": "SET param__request_body = 'Stale'"},
        )
        assert res_set.status_code == 200, res_set.content
        res_session = cluster.instance.http_request(
            "test_predefined_handler_request_body",
            method="POST",
            params=session_params,
            headers={"Content-Type": "text/plain"},
            data=" UNION ALL SELECT 1+1".encode("utf8"),
        )
        assert res_session.status_code == 200, res_session.content
        assert res_session.content == b"Welcome,  UNION ALL SELECT 1+1\n"

        cluster.instance.http_request(
            "test_predefined_handler_get?max_threads=1&param_setting_name=max_threads",
            method="GET",
            headers={"XXX": "xxx"},
        )
        assert b"max_threads\t1\n" == res1.content

        # A query parameter used as a setting value inside the SETTINGS clause must be
        # discovered by analyzeReceiveQueryParams so that the handler accepts param_threads
        # and substitutes it into the setting.
        res_settings = cluster.instance.http_request(
            "test_predefined_handler_settings_param?param_threads=5",
            method="GET",
        )
        assert res_settings.status_code == 200
        assert b"5\n" == res_settings.content

        # A configuration-defined predefined handler executes server-owned query text. Request settings must not
        # lower the limits needed to parse that text. The stored query's nesting is kept modest on purpose: it is
        # parsed while the server starts, where a query deep enough to exceed the default limit of 1000 exhausts
        # the thread stack of a sanitizer build (`checkStackSize` fires long before the depth limit under TSan),
        # taking the whole server down instead of testing anything about handlers.
        for setting, value in (
            ("max_parser_depth", "1"),
            ("max_query_size", "10"),
        ):
            response = cluster.instance.http_request(
                f"test_predefined_handler_request_parser_limits?{setting}={value}",
                method="GET",
            )
            assert response.status_code == 200, response.content
            assert response.content == b"1\n"

        # This query shape exceeds a low backtracking limit, unlike the deeply parenthesized query above.
        response = cluster.instance.http_request(
            "test_predefined_handler_request_parser_backtracks?max_parser_backtracks=1",
            method="GET",
        )
        assert response.status_code == 200, response.content
        assert response.content == b"1\n"

        # The stored query is parsed without limits, but request-controlled construction settings still use the
        # caller's limits. Otherwise a predefined handler could let a request bypass parser restrictions.
        response = cluster.instance.http_request(
            "test_predefined_handler_request_parser_limits?max_parser_depth=1&filter=(((((1)))))",
            method="GET",
        )
        assert response.status_code == 500
        assert b"Maximum parse depth" in response.content

        # The stored query is server-owned, so it is parsed as ClickHouse SQL whatever `dialect` the request
        # names. A request that switches the dialect would otherwise feed the stored `SELECT ...` to the Trino,
        # KQL, PromQL, polyglot or JSON parser and make the handler uninvokable.
        for dialect_params in (
            "dialect=trino",
            "dialect=kusto",
            "dialect=promql",
            "dialect=polyglot",
            "dialect=clickhouse_json",
            "dialect=clickhouse_json&enable_json_ast_dialect=1",
        ):
            response = cluster.instance.http_request(
                f"test_predefined_handler_request_parser_limits?{dialect_params}",
                method="GET",
            )
            assert response.status_code == 200, (dialect_params, response.content)
            assert response.content == b"1\n", (dialect_params, response.content)

        # The handler is parsed while the server starts and when its configuration is reloaded. Both paths
        # must keep accepting it.
        cluster.instance.query("SYSTEM RELOAD CONFIG")
        response = cluster.instance.http_request(
            "test_predefined_handler_request_parser_limits", method="GET"
        )
        assert response.status_code == 200, response.content
        assert response.content == b"1\n"

        assert (
            cluster.instance.http_request("test_predefined_handler_auth_with_password")
            .content.strip()
            .decode()
            == "with_password"
        )
        assert (
            cluster.instance.http_request(
                "test_predefined_handler_auth_with_password_fail"
            ).status_code
            == 403
        )
        assert (
            cluster.instance.http_request(
                "test_predefined_handler_auth_without_password"
            )
            .content.strip()
            .decode()
            == "without_password"
        )

        # The request body is the data of an `INSERT` only; it never extends the stored query.
        for method, url in (
            ("POST", "test_predefined_handler_body_select"),
            ("GET", "test_predefined_handler_auth_without_password"),
        ):
            for body in (b" UNION ALL SELECT 'extended'", b" this-is-not-sql"):
                response = cluster.instance.http_request(
                    url,
                    method=method,
                    headers={"Content-Type": "text/plain"},
                    data=body,
                )
                assert response.status_code == 200, (method, url, body, response.content)
                assert response.content == b"without_password\n", (method, url, body, response.content)

        # A rule that does not read the body accepts a `POST` without `Content-Length`; a rule that reads it does not.
        def lengthless_post(url):
            return cluster.instance.exec_in_container(
                ["bash", "-c", f"curl -sS --max-time 30 -X POST -w '%{{http_code}}' http://localhost:8123/{url}"]
            )

        assert lengthless_post("test_predefined_handler_body_select") == "without_password\n200"
        for url in ("test_predefined_handler_request_body", "test_predefined_handler_body_insert"):
            output = lengthless_post(url)
            assert output.endswith("411") and "HTTP_LENGTH_REQUIRED" in output, (url, output)

        cluster.instance.query("CREATE TABLE test_table_body (s String) ENGINE = Memory")
        response = cluster.instance.http_request(
            "test_predefined_handler_body_insert",
            method="POST",
            data=b"hello\nworld\n",
        )
        assert response.status_code == 200, response.content
        assert cluster.instance.query("SELECT s FROM test_table_body ORDER BY s") == "hello\nworld\n"
        # A leading newline in the body is data, not skipped.
        cluster.instance.query("TRUNCATE TABLE test_table_body")
        response = cluster.instance.http_request(
            "test_predefined_handler_body_insert",
            method="POST",
            data=b"\nhello\n",
        )
        assert response.status_code == 200, response.content
        assert cluster.instance.query("SELECT s FROM test_table_body ORDER BY s") == "\nhello\n"
        cluster.instance.query("DROP TABLE test_table_body")

        # The body of an `INSERT ... SELECT ... FROM input(...)` is only the data of `input`, never SQL.
        cluster.instance.query("CREATE TABLE test_table_input (x UInt64) ENGINE = Memory")
        response = cluster.instance.http_request(
            "test_predefined_handler_body_input",
            method="POST",
            data=b"UNION ALL SELECT 99 FORMAT TSV\n1\n",
        )
        assert response.status_code != 200, response.content
        assert b"UNKNOWN_FORMAT" in response.content, response.content
        assert cluster.instance.query("SELECT count() FROM test_table_input") == "0\n"
        response = cluster.instance.http_request(
            "test_predefined_handler_body_input_format",
            method="POST",
            data=b"1\n2\n",
        )
        assert response.status_code == 200, response.content
        assert cluster.instance.query("SELECT x FROM test_table_input ORDER BY x") == "1\n2\n"
        cluster.instance.query("DROP TABLE test_table_input")


def test_predefined_query_handler_fixed_user():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_predefined_query_handler_fixed_user"),
            "predefined_handler_fixed_user",
            "test_predefined_handler",
        )
    ) as cluster:
        node = cluster.instance
        node.query("CREATE TABLE test_handler_data (id UInt32, marker String) ENGINE = Memory")
        node.query("INSERT INTO test_handler_data VALUES (1, 'stored')")
        node.query("CREATE TABLE test_handler_secret (s String) ENGINE = Memory")
        node.query("INSERT INTO test_handler_secret VALUES ('TOP-SECRET')")
        node.query("CREATE DATABASE test_handler_other")
        node.query("CREATE TABLE test_handler_other.test_handler_data (id UInt32, marker String) ENGINE = Memory")
        node.query("INSERT INTO test_handler_other.test_handler_data VALUES (1, 'other')")

        def request(handler, params=None, **kwargs):
            method = "POST" if "files" in kwargs else "GET"
            return node.http_request(
                f"test_predefined_handler_{handler}", method=method, params=params, **kwargs
            )

        secret = "(SELECT any(s) FROM test_handler_secret)"
        no_match = "(SELECT count() FROM test_handler_secret WHERE s LIKE 'NOPE%') > 0"

        # The rejected input, the request that has it, and the response of the same rule without `user`,
        # which shows that the input is valid and what it does. None: the input is an error there as well.
        cases = [
            ("select", {"params": {"select": secret}}, "TOP-SECRET\n"),
            ("filter", {"params": {"filter": no_match}}, ""),
            ("order", {"params": {"order": secret}}, "stored\n"),
            ("sort", {"params": {"sort": "marker"}}, "stored\n"),
            ("additional_result_filter", {"params": {"additional_result_filter": no_match}}, ""),
            (
                "additional_table_filters",
                {"params": {"additional_table_filters": "{'test_handler_data': 'id != 1'}"}},
                "",
            ),
            ("max_execution_time", {"params": {"max_execution_time": "10"}}, "stored\n"),
            ("profile", {"params": {"profile": "default"}}, "stored\n"),
            ("database", {"params": {"database": "test_handler_other"}}, "other\n"),
            ("database", {"headers": {"X-ClickHouse-Database": "test_handler_other"}}, "other\n"),
            ("session_id", {"params": {"session_id": "fixed_user_session"}}, "stored\n"),
            ("query_id", {"params": {"query_id": "fixed_user_query_1"}}, "stored\n"),
            ("X-ClickHouse-Query-Id", {"headers": {"X-ClickHouse-Query-Id": "fixed_user_query_2"}}, "stored\n"),
            ("quota_key", {"params": {"quota_key": "key"}}, "stored\n"),
            ("X-ClickHouse-Quota", {"headers": {"X-ClickHouse-Quota": "key"}}, "stored\n"),
            ("client_protocol_version", {"params": {"client_protocol_version": "54492"}}, "stored\n"),
            ("role", {"params": {"role": "some_role"}}, None),
            ("foo", {"params": {"foo": "1"}}, None),
            # A file part is an external table, which hides the table of the stored query.
            (
                "test_handler_data",
                {
                    "params": {"test_handler_data_structure": "id UInt32, marker String"},
                    "files": {"test_handler_data": ("data.tsv", "1\tuploaded\n")},
                },
                "uploaded\n",
            ),
        ]
        for name, kwargs, response_without_user in cases:
            kwargs = {**kwargs, "params": {"id": "1", **kwargs.get("params", {})}}

            response = request("fixed_user", **kwargs)
            assert response.status_code == 400, (name, response.text)
            assert f"does not accept `{name}`" in response.text
            assert "BAD_ARGUMENTS" in response.text
            assert "TOP-SECRET" not in response.text
            # The request is not authenticated, so the error does not tell the name of the user.
            assert "without_password" not in response.text

            response = request("no_user", **kwargs)
            if response_without_user is None:
                assert response.status_code != 200, (name, response.text)
                assert "does not accept" not in response.text
            else:
                assert response.status_code == 200, (name, response.text)
                assert response.text == response_without_user, name

        # A request can still bind the parameters of the query and choose the output format.
        for kwargs, expected in [
            ({"params": {"id": "1"}}, "stored\n"),
            ({"params": {"param_id": "1"}}, "stored\n"),
            ({"files": {"id": (None, "1")}}, "stored\n"),
            ({"params": {"id": "1", "default_format": "JSONEachRow"}}, '{"marker":"stored"}\n'),
            ({"params": {"id": "1", "output_format": "JSONEachRow"}}, '{"marker":"stored"}\n'),
            ({"params": {"id": "1"}, "headers": {"X-ClickHouse-Format": "JSONEachRow"}}, '{"marker":"stored"}\n'),
        ]:
            response = request("fixed_user", **kwargs)
            assert response.status_code == 200, (kwargs, response.text)
            assert response.text == expected, kwargs

        # The stored query can expose a setting with a query parameter.
        assert request("fixed_user_settings_param", {"threads": "5"}).text == "5\n"


def test_predefined_handler_absent_header():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_predefined_handler_absent_header"),
            "predefined_handler_absent_header",
            "test_predefined_handler_absent_header",
        )
    ) as cluster:

        def get(headers):
            return cluster.instance.http_request(
                "test_predefined_handler_absent_header", method="GET", headers=headers
            )

        # The header regex (?P<value_from_header>.*) matches any value, including the empty string, so
        # the rule matches even when header XXX is absent. The captured value is passed to the query as
        # the parameter value_from_header. A missing header must be treated as an empty string instead
        # of raising an exception after the rule has already matched.
        response = get({"XXX": "hello"})
        assert response.status_code == 200, response.content
        assert response.content == b"hello\n"

        # Header absent: the rule still matches and the captured parameter is empty.
        response = get({})
        assert response.status_code == 200, response.content
        assert response.content == b"\n"

        # Header present but empty: same as absent.
        response = get({"XXX": ""})
        assert response.status_code == 200, response.content
        assert response.content == b"\n"


def test_fixed_static_handler():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_fixed_static_handler"),
            "static_handler",
            "test_static_handler",
        )
    ) as cluster:
        assert (
            404
            == cluster.instance.http_request(
                "", method="GET", headers={"XXX": "xxx"}
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_get_fixed_static_handler", method="GET", headers={"XXX": "bad"}
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_get_fixed_static_handler", method="POST", headers={"XXX": "xxx"}
            ).status_code
        )

        assert (
            402
            == cluster.instance.http_request(
                "test_get_fixed_static_handler", method="GET", headers={"XXX": "xxx"}
            ).status_code
        )
        assert (
            "text/html; charset=UTF-8"
            == cluster.instance.http_request(
                "test_get_fixed_static_handler", method="GET", headers={"XXX": "xxx"}
            ).headers["Content-Type"]
        )
        assert (
            b"Test get static handler and fix content"
            == cluster.instance.http_request(
                "test_get_fixed_static_handler", method="GET", headers={"XXX": "xxx"}
            ).content
        )
        assert (
            "it works"
            == cluster.instance.http_request(
                "test_get_fixed_static_handler", method="GET", headers={"XXX": "xxx"}
            ).headers["X-Test-Http-Response-Headers-Works"]
        )
        assert (
            "also works"
            == cluster.instance.http_request(
                "test_get_fixed_static_handler", method="GET", headers={"XXX": "xxx"}
            ).headers["X-Test-Http-Response-Headers-Even-Multiple"]
        )


def test_config_static_handler():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_config_static_handler"),
            "static_handler",
            "test_static_handler",
        )
    ) as cluster:
        assert (
            404
            == cluster.instance.http_request(
                "", method="GET", headers={"XXX": "xxx"}
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_get_config_static_handler", method="GET", headers={"XXX": "bad"}
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_get_config_static_handler", method="POST", headers={"XXX": "xxx"}
            ).status_code
        )

        # check default status code
        assert (
            200
            == cluster.instance.http_request(
                "test_get_config_static_handler", method="GET", headers={"XXX": "xxx"}
            ).status_code
        )
        assert (
            "text/plain; charset=UTF-8"
            == cluster.instance.http_request(
                "test_get_config_static_handler", method="GET", headers={"XXX": "xxx"}
            ).headers["Content-Type"]
        )
        assert (
            b"Test get static handler and config content"
            == cluster.instance.http_request(
                "test_get_config_static_handler", method="GET", headers={"XXX": "xxx"}
            ).content
        )


def test_absolute_path_static_handler():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_absolute_path_static_handler"),
            "static_handler",
            "test_static_handler",
        )
    ) as cluster:
        cluster.instance.exec_in_container(
            [
                "bash",
                "-c",
                'echo "<html><body>Absolute Path File</body></html>" > /var/lib/clickhouse/user_files/absolute_path_file.html',
            ],
            privileged=True,
            user="root",
        )

        assert (
            404
            == cluster.instance.http_request(
                "", method="GET", headers={"XXX": "xxx"}
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_get_absolute_path_static_handler",
                method="GET",
                headers={"XXX": "bad"},
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_get_absolute_path_static_handler",
                method="POST",
                headers={"XXX": "xxx"},
            ).status_code
        )

        # check default status code
        assert (
            200
            == cluster.instance.http_request(
                "test_get_absolute_path_static_handler",
                method="GET",
                headers={"XXX": "xxx"},
            ).status_code
        )
        assert (
            "text/html; charset=UTF-8"
            == cluster.instance.http_request(
                "test_get_absolute_path_static_handler",
                method="GET",
                headers={"XXX": "xxx"},
            ).headers["Content-Type"]
        )
        assert (
            b"<html><body>Absolute Path File</body></html>\n"
            == cluster.instance.http_request(
                "test_get_absolute_path_static_handler",
                method="GET",
                headers={"XXX": "xxx"},
            ).content
        )


def test_relative_path_static_handler():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_relative_path_static_handler"),
            "static_handler",
            "test_static_handler",
        )
    ) as cluster:
        cluster.instance.exec_in_container(
            [
                "bash",
                "-c",
                'echo "<html><body>Relative Path File</body></html>" > /var/lib/clickhouse/user_files/relative_path_file.html',
            ],
            privileged=True,
            user="root",
        )

        assert (
            404
            == cluster.instance.http_request(
                "", method="GET", headers={"XXX": "xxx"}
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_get_relative_path_static_handler",
                method="GET",
                headers={"XXX": "bad"},
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_get_relative_path_static_handler",
                method="POST",
                headers={"XXX": "xxx"},
            ).status_code
        )

        # check default status code
        assert (
            200
            == cluster.instance.http_request(
                "test_get_relative_path_static_handler",
                method="GET",
                headers={"XXX": "xxx"},
            ).status_code
        )
        assert (
            "text/html; charset=UTF-8"
            == cluster.instance.http_request(
                "test_get_relative_path_static_handler",
                method="GET",
                headers={"XXX": "xxx"},
            ).headers["Content-Type"]
        )
        assert (
            b"<html><body>Relative Path File</body></html>\n"
            == cluster.instance.http_request(
                "test_get_relative_path_static_handler",
                method="GET",
                headers={"XXX": "xxx"},
            ).content
        )


def test_defaults_http_handlers():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_defaults_http_handlers"),
            "defaults_handlers",
            "test_defaults_handlers",
        )
    ) as cluster:
        assert 200 == cluster.instance.http_request("", method="GET").status_code
        assert (
            b"Default server response"
            == cluster.instance.http_request("", method="GET").content
        )

        assert 200 == cluster.instance.http_request("ping", method="GET").status_code
        assert b"Ok.\n" == cluster.instance.http_request("ping", method="GET").content

        assert (
            200
            == cluster.instance.http_request(
                "replicas_status", method="get"
            ).status_code
        )
        assert (
            b"Ok.\n"
            == cluster.instance.http_request("replicas_status", method="get").content
        )

        assert (
            200
            == cluster.instance.http_request(
                "replicas_status?verbose=1", method="get"
            ).status_code
        )
        assert (
            b""
            == cluster.instance.http_request(
                "replicas_status?verbose=1", method="get"
            ).content
        )

        assert (
            200
            == cluster.instance.http_request(
                "?query=SELECT+1", method="GET"
            ).status_code
        )
        assert (
            b"1\n"
            == cluster.instance.http_request("?query=SELECT+1", method="GET").content
        )

        assert (
            404
            == cluster.instance.http_request(
                "/nonexistent?query=SELECT+1", method="GET"
            ).status_code
        )


def test_defaults_http_handlers_config_order():
    def check_predefined_query_handler():
        assert (
            200
            == cluster.instance.http_request(
                "?query=SELECT+1", method="GET"
            ).status_code
        )
        assert (
            b"1\n"
            == cluster.instance.http_request("?query=SELECT+1", method="GET").content
        )
        response = cluster.instance.http_request(
            "test_predefined_handler_get?max_threads=1&setting_name=max_threads",
            method="GET",
            headers={"XXX": "xxx"},
        )
        assert b"max_threads\t1\n" == response.content
        assert (
            "text/tab-separated-values; charset=UTF-8"
            == response.headers["content-type"]
        )

    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(
                __file__, "test_defaults_http_handlers_config_order_first"
            ),
            "defaults_handlers_config_order_first",
            "test_defaults_handlers_config_order/defaults_first",
        )
    ) as cluster:
        check_predefined_query_handler()

    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(
                __file__, "test_defaults_http_handlers_config_order_last"
            ),
            "defaults_handlers_config_order_first",
            "test_defaults_handlers_config_order/defaults_last",
        )
    ) as cluster:
        check_predefined_query_handler()


def test_prometheus_handler():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_prometheus_handler"),
            "prometheus_handler",
            "test_prometheus_handler",
        )
    ) as cluster:
        assert (
            404
            == cluster.instance.http_request(
                "", method="GET", headers={"XXX": "xxx"}
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_prometheus", method="GET", headers={"XXX": "bad"}
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_prometheus", method="POST", headers={"XXX": "xxx"}
            ).status_code
        )

        assert (
            200
            == cluster.instance.http_request(
                "test_prometheus", method="GET", headers={"XXX": "xxx"}
            ).status_code
        )
        assert (
            b"ClickHouseProfileEvents_Query"
            in cluster.instance.http_request(
                "test_prometheus", method="GET", headers={"XXX": "xxx"}
            ).content
        )


def test_replicas_status_handler():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_replicas_status_handler"),
            "replicas_status_handler",
            "test_replicas_status_handler",
        )
    ) as cluster:
        assert (
            404
            == cluster.instance.http_request(
                "", method="GET", headers={"XXX": "xxx"}
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_replicas_status", method="GET", headers={"XXX": "bad"}
            ).status_code
        )

        assert (
            404
            == cluster.instance.http_request(
                "test_replicas_status", method="POST", headers={"XXX": "xxx"}
            ).status_code
        )

        assert (
            200
            == cluster.instance.http_request(
                "test_replicas_status", method="GET", headers={"XXX": "xxx"}
            ).status_code
        )
        assert (
            b"Ok.\n"
            == cluster.instance.http_request(
                "test_replicas_status", method="GET", headers={"XXX": "xxx"}
            ).content
        )


def test_headers_in_response():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_headers_in_response"),
            "headers_in_response",
            "test_headers_in_response",
        )
    ) as cluster:
        for endpoint in (
            "static",
            "ping",
            "replicas_status",
            "play",
            "dashboard",
            "binary",
            "merges",
            "metrics",
            "js/lz-string.js",
            "js/uplot.js",
            "?query=SELECT%201",
        ):
            response = cluster.instance.http_request(endpoint, method="GET")

            assert "X-My-Answer" in response.headers
            assert "X-My-Common-Header" in response.headers

            assert response.headers["X-My-Common-Header"] == "Common header present"

            if endpoint == "?query=SELECT%201":
                assert response.headers["X-My-Answer"] == "Iam dynamic"
            else:
                assert response.headers["X-My-Answer"] == f"Iam {endpoint}"

        # Handle predefined_query_handler separately because we need to pass headers there
        response_predefined = cluster.instance.http_request(
            "query_param_with_url", method="GET", headers={"PARAMS_XXX": "test_param"}
        )
        assert response_predefined.headers["X-My-Answer"] == "Iam predefined"
        assert (
            response_predefined.headers["X-My-Common-Header"] == "Common header present"
        )


def test_common_headers_without_per_handler():
    """Test that common_http_response_headers are present in responses from
    dynamic_query_handler and predefined_query_handler even when those handlers
    have no per-handler http_response_headers configured."""
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_common_headers_without_per_handler"),
            "common_headers_no_per_handler",
            "test_common_headers_without_per_handler",
        )
    ) as cluster:
        # dynamic_query_handler without per-handler headers
        response = cluster.instance.http_request("?query=SELECT%201", method="GET")
        assert response.status_code == 200
        assert (
            "X-My-Common-Header" in response.headers
        ), "common_http_response_headers missing from dynamic_query_handler without per-handler headers"
        assert response.headers["X-My-Common-Header"] == "Common header present"

        # predefined_query_handler without per-handler headers
        response_predefined = cluster.instance.http_request(
            "query_param_with_url", method="GET", headers={"PARAMS_XXX": "test_param"}
        )
        assert response_predefined.status_code == 200
        assert (
            "X-My-Common-Header" in response_predefined.headers
        ), "common_http_response_headers missing from predefined_query_handler without per-handler headers"
        assert (
            response_predefined.headers["X-My-Common-Header"] == "Common header present"
        )


def test_redirect_handler():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_redirect_handler"),
            "redirect_handler",
            "test_redirect_handler",
        )
    ) as cluster:

        def get(uri, *args, **kwargs):
            return cluster.instance.http_request(
                uri, method="GET", allow_redirects=False, *args, **kwargs
            )

        req = get("")
        assert req.status_code == 302
        assert req.headers["Location"] == "/play"

        req = get("/pla")
        assert req.status_code == 302
        assert req.headers["Location"] == "/play"

        req = get("/foo/pla")
        assert req.status_code == 404

        # Host does not match - no redirect, and we do not add defaults so, it will be 404
        req = get("/play")
        assert req.status_code == 404

        req = get("/dashboard")
        assert req.status_code == 302
        assert req.headers["Location"] == "/dashboard?from=http://:8123/dashboard"

        # Query string is not empty - no redirect, and we do not add defaults so, it will be 404
        req = get("/dashboard?foo=bar")
        assert req.status_code == 404


def test_predefined_handler_whitespace():
    """Test that predefined query handlers correctly trim whitespace from queries.

    This is a regression test for a bug where whitespace from XML indentation
    in the config file would be interpreted as binary data, causing parsing errors.
    """
    import struct

    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_predefined_handler_whitespace"),
            "predefined_handler_whitespace",
            "test_predefined_handler_whitespace",
        )
    ) as cluster:
        # Create test table
        cluster.instance.query(
            "CREATE TABLE test_table (id UInt64, value String) ENGINE = Memory"
        )

        # Prepare RowBinary data: a row with id=1 and value='test'
        # RowBinary format: UInt64 (8 bytes little-endian) + String (varint length + bytes)
        row_data = (
            struct.pack("<Q", 1) + b"\x04test"
        )  # 1 as UInt64 + "test" with length prefix

        # POST RowBinary data to the predefined handler
        # The handler has a query with leading/trailing whitespace in the config XML.
        # Without the fix, this whitespace would be interpreted as binary data.
        res = cluster.instance.http_request(
            "insert_rowbinary",
            method="POST",
            data=row_data,
        )
        assert res.status_code == 200, f"Insert failed: {res.content}"

        # Verify the data was inserted correctly
        result = cluster.instance.query("SELECT * FROM test_table")
        assert result.strip() == "1\ttest"

        cluster.instance.query("DROP TABLE test_table")


def test_url_prefix_handler():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_url_prefix_handler"),
            "url_prefix_handler",
            "test_url_prefix_handler",
        )
    ) as cluster:

        def get(path):
            return cluster.instance.http_request(path, method="GET")

        # The rule is <url_prefix>/test_prefix</url_prefix>: it must match the base path itself and
        # anything below it on a path-segment boundary, regardless of the query string.
        for matching in [
            "test_prefix",  # the base path itself
            "test_prefix/",  # the base path with a trailing slash
            "test_prefix/write",  # a sub-path
            "test_prefix/a/b/c",  # a deeper sub-path
            "test_prefix?param=value",  # query string is ignored
            "test_prefix/write?param=value",
        ]:
            response = get(matching)
            assert response.status_code == 200, f"{matching} -> {response.status_code}"
            assert response.content == b"prefix handler matched", matching

        # These must NOT match: a textual prefix that is not a path-segment boundary,
        # or a path that is not under the base at all.
        for not_matching in [
            "test_prefixbeta",  # not a segment boundary
            "test_prefixbeta/write",  # not a segment boundary
            "test_pre",  # not even a full prefix
            "other",  # unrelated path
            "",  # root
        ]:
            assert 404 == get(not_matching).status_code, not_matching


def test_url_regexp_handler():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_url_regexp_handler"),
            "url_regexp_handler",
            "test_url_regexp_handler",
        )
    ) as cluster:

        def get(path):
            return cluster.instance.http_request(path, method="GET")

        # The rule is <url_regexp>/test_regexp/[0-9]+</url_regexp>: the whole path must match the regular
        # expression, regardless of the query string.
        for matching in [
            "test_regexp/0",  # a single digit
            "test_regexp/123",  # several digits
            "test_regexp/123?param=value",  # query string is ignored
        ]:
            response = get(matching)
            assert response.status_code == 200, f"{matching} -> {response.status_code}"
            assert response.content == b"regex handler matched", matching

        # These must NOT match: the regex must match the whole path.
        for not_matching in [
            "test_regexp/abc",  # not digits
            "test_regexp/",  # no digits
            "test_regexp/123/extra",  # trailing segment is not part of the match
            "test_regexp",  # missing the digits segment
            "other",  # unrelated path
        ]:
            assert 404 == get(not_matching).status_code, not_matching


def test_headers_regexp_handler():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_headers_regexp_handler"),
            "headers_regexp_handler",
            "test_headers_regexp_handler",
        )
    ) as cluster:

        def get(headers):
            return cluster.instance.http_request(
                "test_headers_regex", method="GET", headers=headers
            )

        # The rule is <headers_regexp><XXX>[0-9]+</XXX></headers_regexp>: the value of header XXX must
        # match the regular expression as a whole.
        response = get({"XXX": "123"})
        assert response.status_code == 200
        assert response.content == b"headers regex handler matched"

        # These must NOT match: the header is absent, empty, or does not match the regex as a whole.
        for not_matching in [
            {},  # header absent
            {"XXX": ""},  # empty value
            {"XXX": "abc"},  # not digits
            {"XXX": "12a"},  # not digits as a whole
        ]:
            assert 404 == get(not_matching).status_code, not_matching


def test_catch_all_handler():
    with contextlib.closing(
        SimpleCluster(
            ClickHouseCluster(__file__, "test_catch_all_handler"),
            "catch_all_handler",
            "test_catch_all_handler",
        )
    ) as cluster:
        # The single rule has only <handler> and no match conditions, so it must match every request
        # (any path, with or without a query string) instead of throwing an exception.
        for path in [
            "",  # root
            "anything",
            "a/b/c",  # a nested path
            "anything?param=value",  # query string present
        ]:
            response = cluster.instance.http_request(path, method="GET")
            assert response.status_code == 200, f"{path} -> {response.status_code}"
            assert response.content == b"catch-all matched", path


def test_command_line_handlers_survive_reload():
    # The configuration file has no <http_handlers>: the rule comes only from the command line.
    cluster = ClickHouseCluster(__file__, "test_command_line_handlers_survive_reload")
    instance = cluster.add_instance(
        "command_line_handlers",
        user_configs=["users.d/users.yaml"],
        extra_args="--http_handlers.rule.url=/command_line "
        "--http_handlers.rule.handler.type=static "
        "--http_handlers.rule.handler.response_content=from_command_line",
    )
    try:
        cluster.start()
        instance.wait_for_log_line("Ready for connections")
        response = instance.http_request("command_line", method="GET")
        assert response.content == b"from_command_line"

        reloaded = "config.xml', performed update on configuration"
        loads = int(instance.count_in_log(reloaded))
        instance.query("SYSTEM RELOAD CONFIG")
        instance.query("SYSTEM RELOAD CONFIG")
        # The log is written asynchronously: wait until both reloads are in it.
        for _ in range(300):
            if int(instance.count_in_log(reloaded)) >= loads + 2:
                break
            time.sleep(0.1)
        assert int(instance.count_in_log(reloaded)) >= loads + 2

        # An unchanged configuration must not restart the listener.
        assert int(instance.count_in_log("Stopped listening for http://")) == 0
        response = instance.http_request("command_line", method="GET")
        assert response.content == b"from_command_line"
    finally:
        cluster.shutdown()
