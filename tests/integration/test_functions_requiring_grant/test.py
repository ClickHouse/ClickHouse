import os
from uuid import uuid4

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=["configs/functions_requiring_grant.xml"],
    user_configs=["configs/users.d/users.xml"],
    stay_alive=True,
)

EXECUTABLE_FUNCTIONS_CONFIG = """<clickhouse>
    <user_defined_executable_functions_config>/etc/clickhouse-server/functions/listed_executable_function.xml</user_defined_executable_functions_config>
</clickhouse>"""


def copy_dir_to_container(local_path, dist_path, container_id):
    os.system(
        f"docker cp {os.path.join(SCRIPT_DIR, local_path)}/. {container_id}:{dist_path}"
    )


def skip_test_msan():
    if instance.is_built_with_memory_sanitizer():
        pytest.skip("Memory Sanitizer cannot work with vfork")


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()

        copy_dir_to_container(
            "functions", "/etc/clickhouse-server/functions", instance.docker_id
        )
        copy_dir_to_container(
            "user_scripts", "/var/lib/clickhouse/user_scripts", instance.docker_id
        )
        instance.replace_config(
            "/etc/clickhouse-server/config.d/executable_functions.xml",
            EXECUTABLE_FUNCTIONS_CONFIG,
        )
        instance.restart_clickhouse()

        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def cleanup_after_test():
    try:
        yield
    finally:
        instance.query("DROP USER IF EXISTS A, B")
        instance.query("DROP TABLE IF EXISTS t")
        instance.query("DROP FUNCTION IF EXISTS wrap_hex")
        instance.query("DROP FUNCTION IF EXISTS listed_udf")


def test_unlisted_function_does_not_need_grant():
    instance.query("CREATE USER A")
    assert instance.query("SELECT plus(1, 2)", user="A") == "3\n"


@pytest.mark.parametrize(
    "function,query,expected",
    [
        ("hex", "SELECT hex('a')", "61\n"),
        (
            "JSONExtractString",
            """SELECT JSONExtractString('{"key":"value"}', 'key')""",
            "value\n",
        ),
    ],
)
def test_listed_function_requires_grant(function, query, expected):
    instance.query("CREATE USER A")

    assert "Not enough privileges" in instance.query_and_get_error(query, user="A")

    instance.query(f"GRANT FUNCTION ON {function} TO A")
    assert instance.query(query, user="A") == expected

    instance.query(f"REVOKE FUNCTION ON {function} FROM A")
    assert "Not enough privileges" in instance.query_and_get_error(query, user="A")


@pytest.mark.parametrize("name", ["rank", "DENSE_RANK"])
def test_window_function_rejected_in_config(name):
    config = f"/var/lib/clickhouse/user_files/window_{name}.xml"
    instance.replace_config(
        config,
        "<clickhouse><access_control_improvements><functions_requiring_grant>"
        f"<function>{name}</function>"
        "</functions_requiring_grant></access_control_improvements></clickhouse>",
    )
    with pytest.raises(Exception, match=f"window function '{name}' cannot be listed"):
        instance.exec_in_container(
            ["clickhouse", "local", "--config-file", config, "--query", "SELECT 1"]
        )


@pytest.mark.parametrize(
    "statement",
    [
        "GRANT FUNCTION ON hex('.*') TO A",
        "REVOKE EXECUTE FUNCTION ON hex('') FROM A",
        "GRANT READ, FUNCTION ON S3('path') TO A",
        "CHECK GRANT FUNCTION ON hex('.*')",
    ],
)
def test_reject_function_grant_filter(statement):
    instance.query("CREATE USER A")
    assert "SYNTAX_ERROR" in instance.http_query_and_get_error(statement, method="POST")


def test_grant_function_on_star():
    instance.query("CREATE USER A")
    instance.query("GRANT FUNCTION ON * TO A")
    assert instance.query("SELECT hex('a')", user="A") == "61\n"


def test_grant_all_includes_function():
    instance.query("CREATE USER A")
    instance.query("GRANT ALL ON *.* TO A")
    assert instance.query("SELECT hex('a')", user="A") == "61\n"


def test_stored_all_and_explicit_function_grants():
    instance.query("CREATE USER A, B")
    instance.query("GRANT ALL ON *.* TO A")
    instance.query("REVOKE SELECT ON db.t FROM A")
    instance.query("GRANT INSERT ON *.* TO A WITH GRANT OPTION")
    instance.query("GRANT FUNCTION ON * TO B WITH GRANT OPTION")

    before = {}
    for user in ("A", "B"):
        before[user] = instance.query(f"SHOW GRANTS FOR {user}")
        user_id = instance.query(
            f"SELECT id FROM system.users WHERE name = '{user}'"
        ).strip()
        stored = instance.exec_in_container(
            ["cat", f"/var/lib/clickhouse/access/{user_id}.sql"]
        )
        if user == "A":
            assert "GRANT ALL ON *.*" in stored
            assert "FUNCTION ON *" not in stored
        else:
            assert "GRANT FUNCTION ON *" in stored
            assert "GRANT ALL ON *.*" not in stored

    instance.restart_clickhouse()
    for user, grants in before.items():
        assert instance.query(f"SHOW GRANTS FOR {user}") == grants


def test_disable_function_grants_after_global_revoke():
    instance.query("CREATE USER A")
    instance.query("GRANT ALL ON *.* TO A WITH GRANT OPTION")
    instance.query("REVOKE SELECT ON *.* FROM A")
    instance.query("GRANT SELECT ON db.allowed TO A")
    instance.query("REVOKE GRANT OPTION FOR INSERT ON *.* FROM A")
    before = instance.query("SHOW GRANTS FOR A")

    override = "/etc/clickhouse-server/config.d/zz_disable_function_grants.xml"
    instance.replace_config(
        override,
        "<clickhouse><access_control_improvements>"
        '<functions_requiring_grant remove="1"/>'
        "</access_control_improvements></clickhouse>",
    )
    try:
        instance.restart_clickhouse()
        assert "SUPPORT_IS_DISABLED" in instance.query_and_get_error(
            "GRANT FUNCTION ON hex TO A"
        )
        grants = instance.query("SHOW GRANTS FOR A")
        assert grants == before
        assert "GRANT ALL ON *.* TO A WITH GRANT OPTION" in grants
        assert "REVOKE GRANT OPTION FOR INSERT ON *.* FROM A" in grants
        assert "FUNCTION ON" not in grants
        assert instance.query("CHECK GRANT SELECT ON db.allowed", user="A") == "1\n"
        assert instance.query("CHECK GRANT SELECT ON db.other", user="A") == "0\n"
    finally:
        instance.remove_file_from_container(override)
        instance.restart_clickhouse()

    assert instance.query("SELECT hex('a')", user="A") == "61\n"


def test_grant_for_another_function_is_not_enough():
    instance.query("CREATE USER A")
    instance.query("GRANT FUNCTION ON plus TO A")
    assert "Not enough privileges" in instance.query_and_get_error(
        "SELECT hex('a')", user="A"
    )


def test_udf_body_is_checked():
    instance.query("CREATE USER A")
    instance.query("CREATE FUNCTION wrap_hex AS (x) -> hex(x)")

    assert "Not enough privileges" in instance.query_and_get_error(
        "SELECT wrap_hex('a')", user="A"
    )

    instance.query("GRANT FUNCTION ON hex TO A")
    assert instance.query("SELECT wrap_hex('a')", user="A") == "61\n"


def test_listed_sql_udf_requires_grant():
    instance.query("CREATE USER A")
    instance.query("CREATE FUNCTION listed_udf AS (x) -> plus(x, 1)")

    assert "Not enough privileges" in instance.query_and_get_error(
        "SELECT listed_udf(1)", user="A"
    )
    assert instance.query("SELECT plus(1, 1)", user="A") == "2\n"

    instance.query("GRANT FUNCTION ON listed_udf TO A")
    assert instance.query("SELECT listed_udf(1)", user="A") == "2\n"

    instance.query("REVOKE FUNCTION ON listed_udf FROM A")
    assert "Not enough privileges" in instance.query_and_get_error(
        "SELECT listed_udf(1)", user="A"
    )


def test_lambda_alias_shadowing_listed_function():
    """A lambda alias and a lambda parameter have priority over the function `hex`. The analyzer
    only looks at it to find out what the name means, so no grant is needed."""
    instance.query("CREATE USER A")

    assert (
        instance.query("WITH x -> x + 1 AS hex SELECT arrayMap(hex, [1])", user="A")
        == "[2]\n"
    )
    assert (
        instance.query(
            "WITH hex > 0 AS p SELECT arrayFilter(hex -> p, [1, 2])", user="A"
        )
        == "[1,2]\n"
    )


def test_function_without_parentheses_requires_grant():
    """`currentUser` may be called without parentheses, which the analyzer resolves on a separate path."""
    instance.query("CREATE USER A")

    for query in [
        "SELECT currentUser()",
        "SELECT currentUser",
        "SELECT current_user",
        "WITH currentUser AS u SELECT u",
    ]:
        assert "Not enough privileges" in instance.query_and_get_error(
            query, user="A"
        ), query

    # A column with the same name takes priority, so the function is not called.
    assert (
        instance.query("SELECT currentUser FROM (SELECT 1 AS currentUser)", user="A")
        == "1\n"
    )

    instance.query("GRANT FUNCTION ON currentUser TO A")
    assert instance.query("SELECT currentUser", user="A") == "A\n"
    assert instance.query("SELECT current_user", user="A") == "A\n"


def test_values_expression_requires_grant():
    """Expressions in `VALUES` are evaluated by the legacy `ExpressionAnalyzer`, not by the
    analyzer. Sent over HTTP, because `clickhouse-client` would evaluate them itself, and without
    `async_insert`, which evaluates them later."""
    instance.query("CREATE TABLE t (s String) ENGINE = Memory")
    instance.query("CREATE USER A")
    instance.query("GRANT INSERT ON t TO A")

    query = "INSERT INTO t SETTINGS async_insert = 0 VALUES (hex('a'))"
    assert "Not enough privileges" in instance.http_query_and_get_error(
        query, method="POST", user="A"
    )

    instance.query("GRANT FUNCTION ON hex TO A")
    instance.http_query(query, method="POST", user="A")
    assert instance.query("SELECT s FROM t") == "61\n"


def test_function_selected_by_setting_requires_grant():
    """The grant is required for the function which is created for the query: under
    `use_legacy_to_time` it is `toTimeWithFixedDate` for a call of `toTime`."""
    instance.query("CREATE USER A")

    query = (
        "SELECT toTime(toDateTime('2026-01-01 12:00:00')) "
        "SETTINGS use_legacy_to_time = 1"
    )
    assert "Not enough privileges" in instance.query_and_get_error(query, user="A")

    instance.query("GRANT FUNCTION ON toTimeWithFixedDate TO A")
    assert instance.query(query, user="A") == instance.query(query)


def test_function_built_by_optimizer_requires_grant():
    """`optimize_rewrite_array_exists_to_has` replaces `arrayExists` with `has`, which the
    optimizer builds itself, not the function factory. Otherwise `has` is not called."""
    instance.query("CREATE USER A")

    query = (
        "SELECT arrayExists(x -> x = 1, [number]) FROM numbers(3) "
        "SETTINGS enable_analyzer = 1, optimize_rewrite_array_exists_to_has = {}"
    )
    assert "Not enough privileges" in instance.query_and_get_error(
        query.format(1), user="A"
    )
    assert instance.query(query.format(0), user="A") == "0\n1\n0\n"

    instance.query("GRANT FUNCTION ON has TO A")
    assert instance.query(query.format(1), user="A") == "0\n1\n0\n"


def test_plan_optimization_records_function_grant():
    instance.query("CREATE TABLE t (x UInt64, arr Array(UInt64)) ENGINE = Memory")
    instance.query("INSERT INTO t VALUES (1, []), (2, [42]), (3, [99])")
    instance.query("CREATE USER A")
    instance.query("GRANT SELECT ON t TO A")
    instance.query("GRANT FUNCTION ON getSubcolumn TO A")

    for enabled in (0, 1):
        query_id = str(uuid4())
        assert (
            instance.query(
                "SELECT arr FROM t ARRAY JOIN arr ORDER BY x LIMIT 1",
                settings={
                    "query_plan_top_k_through_array_join": enabled,
                    "log_queries": 1,
                },
                user="A",
                query_id=query_id,
            )
            == "42\n"
        )
        instance.query("SYSTEM FLUSH LOGS query_log")
        assert (
            instance.query(
                "SELECT has(used_privileges, 'FUNCTION ON getSubcolumn') FROM system.query_log "
                f"WHERE type = 'QueryFinish' AND query_id = '{query_id}'"
            )
            == f"{enabled}\n"
        )


@pytest.mark.parametrize("isolation", ["opaque", "transparent"])
def test_plan_optimization_uses_view_definer(isolation):
    instance.query("CREATE TABLE t (x UInt64, arr Array(UInt64)) ENGINE = Memory")
    instance.query("INSERT INTO t VALUES (1, []), (2, [42]), (3, [99])")
    instance.query(
        f"CREATE USER A SETTINGS sql_security_view_isolation = '{isolation}'"
    )
    instance.query("CREATE USER B SETTINGS sql_security_view_isolation = 'transparent'")
    instance.query("GRANT SELECT ON t TO A")
    instance.query("GRANT FUNCTION ON getSubcolumn TO A")
    instance.query(
        "CREATE VIEW v_top_k DEFINER = A SQL SECURITY DEFINER AS "
        "SELECT arr FROM t ARRAY JOIN arr ORDER BY x LIMIT 1"
    )
    try:
        instance.query("GRANT SELECT ON v_top_k TO B")
        # Inlining `B`'s view must preserve `A`'s identity inside the nested view.
        instance.query(
            "CREATE VIEW v_nested DEFINER = B SQL SECURITY DEFINER AS "
            "SELECT arr FROM v_top_k"
        )
        queries = [("v_top_k", "B"), ("v_nested", "default")]
        settings = {"query_plan_top_k_through_array_join": 1}
        for view, user in queries:
            assert (
                instance.query(f"SELECT arr FROM {view}", user=user, settings=settings)
                == "42\n"
            )

        instance.query("GRANT FUNCTION ON getSubcolumn TO B")
        instance.query("REVOKE FUNCTION ON getSubcolumn FROM A")
        for view, user in queries:
            assert "FUNCTION ON getSubcolumn" in instance.query_and_get_error(
                f"SELECT arr FROM {view}", user=user, settings=settings
            )
    finally:
        instance.query("DROP VIEW IF EXISTS v_nested")
        instance.query("DROP VIEW v_top_k")


@pytest.mark.parametrize("isolation", ["opaque", "transparent"])
@pytest.mark.parametrize(
    "function,key_type,join",
    [
        # A filter copied across a JOIN skips NULL keys before the throwing cast.
        (
            "isNotNull",
            "Nullable(UInt64)",
            "INNER JOIN t AS r ON l.k = r.k WHERE CAST(l.k, 'UInt64') > 5",
        ),
        # Under join_use_nulls the JOIN adds toNullable. Pushing down the filter
        # moves the cast past toDate and restores it below ifNull.
        (
            "toNullable",
            "UInt64",
            "LEFT JOIN t AS r ON l.k = r.k "
            "WHERE ifNull(toDate(r.d), toDate('2000-01-01')) = toDate('2026-01-04')",
        ),
        ("in", "UInt64", "INNER JOIN t AS r ON l.k = r.k WHERE l.k > 5"),
        ("__applyFilter", "UInt64", "INNER JOIN t AS r ON l.k = r.k WHERE l.k > 5"),
    ],
)
def test_join_functions_use_view_context(isolation, function, key_type, join):
    instance.query(
        f"CREATE TABLE t (k {key_type}, d DateTime('UTC')) ENGINE = MergeTree ORDER BY tuple()"
    )
    instance.query(
        "INSERT INTO t VALUES (1, '2026-01-01 12:00:00'), (6, '2026-01-04 12:00:00')"
    )
    instance.query(
        f"CREATE USER A SETTINGS sql_security_view_isolation = '{isolation}'"
    )
    instance.query("CREATE USER B")
    instance.query("GRANT SELECT ON t TO A")
    # The second query also builds `isNotNull` inside `ifNull`.
    if function == "toNullable":
        instance.query("GRANT FUNCTION ON isNotNull TO A, B")
    instance.query(f"GRANT FUNCTION ON {function} TO A")
    instance.query(
        "CREATE VIEW v_join DEFINER = A SQL SECURITY DEFINER AS "
        f"SELECT l.k AS id FROM t AS l {join}"
    )
    try:
        instance.query("GRANT SELECT ON v_join TO B")
        # A transparent view is optimized with the outer query's settings.
        query = (
            "SELECT id FROM v_join SETTINGS join_use_nulls = 1, query_plan_filter_push_down = 1, "
            "query_plan_convert_outer_join_to_inner_join = 1, query_plan_join_swap_table = 'false', "
            "optimize_move_to_prewhere = 0, join_algorithm = 'hash', join_runtime_filter_min_probe_rows = 0, "
            f"query_plan_convert_join_to_in = {int(function == 'in')}, "
            f"enable_join_runtime_filters = {int(function == '__applyFilter')}"
        )
        assert instance.query(query, user="B") == "6\n"

        instance.query(f"GRANT FUNCTION ON {function} TO B")
        instance.query(f"REVOKE FUNCTION ON {function} FROM A")
        assert f"FUNCTION ON {function}" in instance.query_and_get_error(
            query, user="B"
        )

        instance.query("GRANT SELECT ON t TO B")
        instance.query("ALTER TABLE v_join MODIFY SQL SECURITY INVOKER")
        assert instance.query(query, user="B") == "6\n"
        instance.query(f"REVOKE FUNCTION ON {function} FROM B")
        assert f"FUNCTION ON {function}" in instance.query_and_get_error(
            query, user="B"
        )
    finally:
        instance.query("DROP VIEW v_join")


def test_filter_from_reader_keeps_its_context_inside_transparent_view():
    instance.query("CREATE TABLE t (k Nullable(UInt64)) ENGINE = Memory")
    instance.query("INSERT INTO t VALUES (1), (6)")
    instance.query("CREATE USER A SETTINGS sql_security_view_isolation = 'transparent'")
    instance.query("CREATE USER B")
    instance.query("GRANT SELECT ON t TO A")
    instance.query("GRANT FUNCTION ON isNotNull TO A")
    instance.query(
        "CREATE VIEW v_join DEFINER = A SQL SECURITY DEFINER AS "
        "SELECT l.k AS id FROM t AS l INNER JOIN t AS r ON l.k = r.k"
    )
    try:
        instance.query("GRANT SELECT ON v_join TO B")
        # The optimizer adds `isNotNull` for the reader's cast, inside the view's join.
        query = (
            "SELECT id FROM v_join WHERE CAST(id, 'UInt64') > 5 "
            "SETTINGS join_use_nulls = 1, query_plan_filter_push_down = 1, "
            "query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0"
        )
        assert "FUNCTION ON isNotNull" in instance.query_and_get_error(query, user="B")
        instance.query("GRANT FUNCTION ON isNotNull TO B")
        instance.query("REVOKE FUNCTION ON isNotNull FROM A")
        assert instance.query(query, user="B") == "6\n"
    finally:
        instance.query("DROP VIEW v_join")


def test_system_functions_readable_without_grant():
    """Listing functions is not calling them, so it shows the listed ones in full to a user who
    cannot execute them."""
    instance.query("CREATE USER A")
    instance.query("GRANT SELECT ON system.functions TO A")
    instance.query("CREATE FUNCTION listed_udf AS (x) -> plus(x, 1)")

    assert (
        instance.query(
            "SELECT count() FROM system.functions WHERE name = 'listed_udf'", user="A"
        )
        == "1\n"
    )
    assert (
        instance.query(
            "SELECT deterministic FROM system.functions WHERE name = 'hex'", user="A"
        )
        == "1\n"
    )
    assert "listed_udf" in instance.query("SHOW FUNCTIONS ILIKE 'listed_udf'", user="A")


def test_higher_order_function_argument_requires_grant():
    """`arrayMap(hex, ...)` is rewritten into a lambda that calls `hex`, so the grant applies."""
    instance.query("CREATE USER A")

    assert "Not enough privileges" in instance.query_and_get_error(
        "SELECT arrayMap(hex, ['a'])", user="A"
    )

    instance.query("GRANT FUNCTION ON hex TO A")
    assert instance.query("SELECT arrayMap(hex, ['a'])", user="A") == "['61']\n"


def test_case_insensitive_spelling_requires_grant():
    instance.query("CREATE USER A")

    assert "Not enough privileges" in instance.query_and_get_error(
        "SELECT HEX('a')", user="A"
    )

    instance.query("GRANT FUNCTION ON hex TO A")
    assert instance.query("SELECT HEX('a')", user="A") == "61\n"


def test_case_sensitive_alias_requires_grant():
    """`isASCII` is a case-sensitive alias of the listed `isValidASCII`, and those are not covered
    by the case-insensitive name mapping, so they used to slip past the check."""
    instance.query("CREATE USER A")

    assert "Not enough privileges" in instance.query_and_get_error(
        "SELECT isASCII('a')", user="A"
    )

    instance.query("GRANT FUNCTION ON isValidASCII TO A")
    assert instance.query("SELECT isASCII('a')", user="A") == "1\n"


def test_alias_of_case_insensitive_function_requires_grant():
    """`fullHostName` is a case-sensitive alias of the case-insensitive `FQDN`."""
    instance.query("CREATE USER A")

    assert "Not enough privileges" in instance.query_and_get_error(
        "SELECT fullHostName()", user="A"
    )

    instance.query("GRANT FUNCTION ON FQDN TO A")
    assert instance.query("SELECT fullHostName() != ''", user="A") == "1\n"


def test_alias_listed_in_other_case_requires_grant():
    """`LCASE` in the config is a case-insensitive alias of `lower` written in another case,
    so it must protect `lower` and every spelling of the alias."""
    instance.query("CREATE USER A")

    for query in ["SELECT lower('A')", "SELECT lcase('A')", "SELECT LCASE('A')"]:
        assert "Not enough privileges" in instance.query_and_get_error(query, user="A")

    instance.query("GRANT FUNCTION ON lower TO A")
    assert instance.query("SELECT lower('A')", user="A") == "a\n"
    assert instance.query("SELECT LCASE('A')", user="A") == "a\n"


def test_grant_by_other_spelling_or_alias():
    """The name in GRANT and REVOKE is resolved like the checked call, so any spelling works."""
    instance.query("CREATE USER A")

    instance.query("GRANT FUNCTION ON HEX TO A")
    assert instance.query("SELECT hex('a')", user="A") == "61\n"
    assert instance.query("SHOW GRANTS FOR A") == TSV(["GRANT FUNCTION ON hex TO A"])
    assert instance.query("CHECK GRANT FUNCTION ON HEX", user="A") == "1\n"

    instance.query("REVOKE FUNCTION ON HEX FROM A")
    assert "Not enough privileges" in instance.query_and_get_error(
        "SELECT hex('a')", user="A"
    )

    instance.query("GRANT FUNCTION ON isASCII TO A")
    assert instance.query("SELECT isValidASCII('a')", user="A") == "1\n"
    assert instance.query("SHOW GRANTS FOR A") == TSV(
        ["GRANT FUNCTION ON isValidASCII TO A"]
    )

    # `EXECUTE FUNCTION` is an alias of the privilege.
    instance.query("REVOKE FUNCTION ON isValidASCII FROM A")
    instance.query("GRANT EXECUTE FUNCTION ON hex TO A")
    assert instance.query(
        "SELECT access_type, access_object FROM system.grants WHERE user_name = 'A'"
    ) == TSV([["FUNCTION", "hex"]])


def test_wildcard_grant_is_not_resolved():
    """A wildcard is a prefix of registered names: resolving `LCASE*` to `lower*` would grant
    other functions."""
    instance.query("CREATE USER A")

    instance.query("GRANT FUNCTION ON LCASE* TO A")
    assert instance.query("SHOW GRANTS FOR A") == TSV(["GRANT FUNCTION ON LCASE* TO A"])
    assert "Not enough privileges" in instance.query_and_get_error(
        "SELECT lower('A')", user="A"
    )

    instance.query("REVOKE FUNCTION ON LCASE* FROM A")
    instance.query("GRANT FUNCTION ON he* TO A")
    assert instance.query("SELECT hex('a')", user="A") == "61\n"


def test_authentication_grants_by_other_spelling_or_alias():
    """The GRANTS clause of an authentication method limits the rights of the user by intersection,
    so a function name in it must be resolved like in GRANT."""
    instance.query(
        "CREATE USER A IDENTIFIED WITH sha256_password BY 'p' "
        "GRANTS (FUNCTION ON HEX, FUNCTION ON isASCII)"
    )
    instance.query("GRANT FUNCTION ON HEX, FUNCTION ON isASCII TO A")

    assert instance.query("SELECT hex('a')", user="A", password="p") == "61\n"
    assert instance.query("SELECT isValidASCII('a')", user="A", password="p") == "1\n"


def test_listed_executable_udf_requires_grant():
    skip_test_msan()
    instance.query("CREATE USER A")

    assert "Not enough privileges" in instance.query_and_get_error(
        "SELECT listed_executable_udf(toUInt64(1))", user="A"
    )

    instance.query("GRANT FUNCTION ON listed_executable_udf TO A")
    assert (
        instance.query("SELECT listed_executable_udf(toUInt64(1))", user="A")
        == "Key 1\n"
    )


def test_stored_view_keeps_sql_udf_dependencies():
    instance.query("CREATE USER A")
    instance.query("CREATE FUNCTION listed_udf AS x -> x + 1")
    instance.query("CREATE FUNCTION wrap_hex AS x -> listed_udf(x)")
    try:
        instance.query(
            "CREATE VIEW grant_view SQL SECURITY INVOKER DEPENDS ON FUNCTION wrap_hex "
            "AS SELECT wrap_hex(41) AS result"
        )
        definition = instance.query("SHOW CREATE TABLE grant_view")
        assert "DEPENDS ON FUNCTION" in definition and "listed_udf" in definition
        instance.query("GRANT SELECT ON default.grant_view TO A")
        instance.query("GRANT FUNCTION ON listed_udf TO A")
        instance.query(
            "CREATE VIEW nested_grant_view SQL SECURITY INVOKER AS SELECT result FROM grant_view"
        )
        instance.query("GRANT SELECT ON default.nested_grant_view TO A")
        instance.query("ALTER TABLE grant_view MODIFY SQL SECURITY INVOKER")
        instance.query("DROP FUNCTION wrap_hex")
        instance.query("DROP FUNCTION listed_udf")
        instance.restart_clickhouse()
        for inline in (0, 1):
            settings = {"analyzer_inline_views": inline}
            assert (
                instance.query(
                    "SELECT result FROM nested_grant_view", user="A", settings=settings
                )
                == "42\n"
            )
            instance.query("REVOKE FUNCTION ON listed_udf FROM A")
            error = instance.query_and_get_error(
                "SELECT result FROM nested_grant_view", user="A", settings=settings
            )
            assert "FUNCTION ON listed_udf" in error
            instance.query("GRANT FUNCTION ON listed_udf TO A")
    finally:
        instance.query("DROP VIEW IF EXISTS nested_grant_view")
        instance.query("DROP VIEW IF EXISTS grant_view")


@pytest.mark.parametrize("pushdown", [0, 1])
def test_distributed_view_checks_udf_in_view_context(pushdown):
    instance.query("CREATE USER A")
    instance.query("CREATE FUNCTION listed_udf AS x -> x + 1")
    instance.query("CREATE TABLE t (x UInt64) ENGINE = Memory")
    instance.query("INSERT INTO t VALUES (41)")
    try:
        instance.query(
            "CREATE TABLE grant_dist AS t "
            "ENGINE = Distributed(grant_local, currentDatabase(), t)"
        )
        for security in ("NONE", "INVOKER"):
            instance.query(
                f"CREATE VIEW grant_{security} SQL SECURITY {security} "
                "AS SELECT listed_udf(x) AS result FROM grant_dist"
            )
        instance.query("GRANT SELECT ON default.* TO A")
        settings = {
            "optimize_trivial_view_pushdown_to_distributed": pushdown,
            "analyzer_inline_views": 0,
            "enable_parallel_replicas": 0,
            "prefer_localhost_replica": 0,
            "explain_query_plan_default": "legacy",
        }
        # A transparent `NONE` view can be pushed down. Both paths use the view's
        # own privileges even though the reader has no grant for `listed_udf`.
        query = "SELECT result FROM grant_NONE"
        plan = instance.query(f"EXPLAIN {query}", user="A", settings=settings)
        assert ("Convert VIEW subquery result" not in plan) == bool(pushdown), plan
        assert instance.query(query, user="A", settings=settings) == "42\n"

        query = "SELECT result FROM grant_INVOKER"
        error = instance.query_and_get_error(query, user="A", settings=settings)
        assert "FUNCTION ON listed_udf" in error
        instance.query("GRANT FUNCTION ON listed_udf TO A")
        assert instance.query(query, user="A", settings=settings) == "42\n"
    finally:
        instance.query("DROP VIEW IF EXISTS grant_NONE")
        instance.query("DROP VIEW IF EXISTS grant_INVOKER")
        instance.query("DROP TABLE IF EXISTS grant_dist")


def test_parameterized_view_keeps_sql_udf_dependencies():
    instance.query("CREATE USER A")
    instance.query("CREATE FUNCTION listed_udf AS x -> x + 1")
    try:
        instance.query(
            "CREATE VIEW grant_param_view SQL SECURITY INVOKER COMMENT 'parameterized' "
            "AS SELECT listed_udf({n:UInt64}) AS result"
        )
        definition = instance.query(
            "SELECT formatQueryFromJSON(parseQueryToJSON(create_table_query)) FROM system.tables "
            "WHERE database = currentDatabase() AND name = 'grant_param_view'"
        )
        assert "DEPENDS ON FUNCTION" in definition and "listed_udf" in definition
        assert "parameterized" in definition and "{n:UInt64}" in definition
        instance.query("GRANT SELECT ON default.grant_param_view TO A")
        instance.query("GRANT FUNCTION ON listed_udf TO A")
        read_view = "SELECT result FROM grant_param_view(n = 41)"
        assert instance.query(read_view, user="A") == "42\n"
        instance.query("REVOKE FUNCTION ON listed_udf FROM A")
        assert "FUNCTION ON listed_udf" in instance.query_and_get_error(
            read_view, user="A"
        )
    finally:
        instance.query("DROP VIEW IF EXISTS grant_param_view")
