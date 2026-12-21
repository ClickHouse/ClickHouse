import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

# Every instance gets a copy of the production `config.xml`, which sets both elements explicitly: `node_default` keeps
# it as it is, `node_on` removes both elements to run at the defaults an upgraded deployment has, and `node_off`
# disables them.
node_on = cluster.add_instance(
    "node_on",
    main_configs=[
        "configs/readonly_restricts_set_role_absent.xml",
        "configs/throw_on_ambiguous_user_or_role_names_absent.xml",
    ],
)
node_off = cluster.add_instance(
    "node_off",
    main_configs=[
        "configs/readonly_restricts_set_role_disabled.xml",
        "configs/throw_on_ambiguous_user_or_role_names_disabled.xml",
    ],
)
node_default = cluster.add_instance("node_default")


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()

        for node in (node_on, node_off, node_default):
            node.query(
                "CREATE ROLE ro_role, other_role;"
                "CREATE USER probe IDENTIFIED WITH plaintext_password BY 'x';"
                "GRANT ro_role, other_role TO probe;"
                "ALTER USER probe DEFAULT ROLE ro_role;"
                # A separate user for `SET DEFAULT ROLE`, so that the cases changing its default roles
                # do not affect the ones above, which expect `probe` to start with `ro_role`.
                "CREATE USER default_role_probe IDENTIFIED WITH plaintext_password BY 'x';"
                "GRANT ro_role, other_role TO default_role_probe;"
                "ALTER USER default_role_probe DEFAULT ROLE ro_role;"
            )

        yield cluster

    finally:
        cluster.shutdown()


def as_probe(node, sql, readonly):
    return node.query_and_get_answer_with_error(
        sql, user="probe", password="x", settings={"readonly": readonly}
    )


@pytest.mark.parametrize(
    "readonly, statement",
    [
        (1, "SET ROLE other_role"),
        # The other `ASTSetRoleQuery::Kind` reaching the check.
        (1, "SET ROLE DEFAULT"),
        # `readonly = 2` is what the HTTP execution path sets for safe methods.
        (2, "SET ROLE other_role"),
    ],
)
def test_set_role_refused_when_enabled(readonly, statement):
    _, error = as_probe(node_on, statement, readonly)
    assert "READONLY" in error


def test_set_role_allowed_without_readonly():
    answer, error = as_probe(node_on, "SET ROLE other_role; SELECT currentRoles()", 0)
    assert error == ""
    assert answer.strip() == "['other_role']"


def test_set_role_allowed_when_disabled():
    answer, error = as_probe(node_off, "SET ROLE other_role; SELECT currentRoles()", 1)
    assert error == ""
    assert answer.strip() == "['other_role']"


def in_session(node, session_id):
    # Every request is a POST so the HTTP method contributes no `readonly` of its own
    # (`setReadOnlyIfHTTPMethodIdempotent` exempts POST), leaving the session's own value as the
    # only source. Reading the roles back needs the same session, which is why this is HTTP.
    def post(sql):
        return node.http_query_and_get_answer_with_error(
            sql, method="POST", params={"session_id": session_id}, user="probe", password="x"
        )

    assert post("SET readonly = 1")[1] is None
    _, error = post("SET ROLE other_role")
    roles, roles_error = post("SELECT currentRoles()")
    assert roles_error is None
    return error, roles.strip()


def test_set_role_refused_mid_session():
    error, roles = in_session(node_on, "refused_mid_session")
    assert error and "READONLY" in error
    assert roles == "['ro_role']"


def test_set_role_allowed_mid_session_when_disabled():
    error, roles = in_session(node_off, "allowed_mid_session")
    assert error is None
    assert roles == "['other_role']"


def test_http_role_parameter_not_restricted_when_enabled():
    # The `role` URL parameter reaches `Context::setCurrentRoles` without passing through
    # `InterpreterSetRoleQuery`, so the restriction does not cover it.
    def post(sql, **extra):
        return node_on.http_query_and_get_answer_with_error(
            sql,
            method="POST",
            params={"session_id": "http_role_parameter", **extra},
            user="probe",
            password="x",
        )

    assert post("SET readonly = 1")[1] is None
    answer, error = post("SELECT currentRoles()", role="other_role")
    assert error is None
    assert answer.strip() == "['other_role']"
    # The parameter applies to one request, so the session keeps its default role.
    answer, error = post("SELECT currentRoles()")
    assert error is None
    assert answer.strip() == "['ro_role']"


def default_roles(node):
    return node.query(
        "SELECT default_roles_list FROM system.users WHERE name = 'default_role_probe'"
    ).strip()


@pytest.mark.parametrize(
    "readonly, statement",
    [
        # `TO CURRENT_USER` requires no grant, so it is not refused by the access check.
        (1, "SET DEFAULT ROLE other_role TO CURRENT_USER"),
        (1, "SET DEFAULT ROLE ALL TO CURRENT_USER"),
        (1, "SET DEFAULT ROLE ALL EXCEPT ro_role TO CURRENT_USER"),
        (1, "SET DEFAULT ROLE NONE TO CURRENT_USER"),
        (2, "SET DEFAULT ROLE other_role TO CURRENT_USER"),
    ],
)
def test_set_default_role_refused_when_enabled(readonly, statement):
    _, error = node_on.query_and_get_answer_with_error(
        statement, user="default_role_probe", password="x", settings={"readonly": readonly}
    )
    assert "READONLY" in error
    assert default_roles(node_on) == "['ro_role']"
    # The next session starts with the same role.
    answer = node_on.query(
        "SELECT currentRoles()", user="default_role_probe", password="x"
    )
    assert answer.strip() == "['ro_role']"


def test_set_default_role_allowed_when_disabled():
    _, error = node_off.query_and_get_answer_with_error(
        "SET DEFAULT ROLE other_role TO CURRENT_USER",
        user="default_role_probe",
        password="x",
        settings={"readonly": 1},
    )
    assert error == ""
    assert default_roles(node_off) == "['other_role']"


def test_ambiguous_name_refused_at_default():
    node_on.query("CREATE USER amb_name; CREATE ROLE amb_name")
    try:
        error = node_on.query_and_get_error("GRANT SELECT ON system.one TO amb_name")
        assert "BAD_ARGUMENTS" in error and "is ambiguous" in error
    finally:
        node_on.query("DROP USER amb_name; DROP ROLE amb_name")


def test_ambiguous_name_allowed_when_disabled():
    node_off.query("CREATE USER amb_name; CREATE ROLE amb_name")
    try:
        node_off.query("GRANT SELECT ON system.one TO amb_name")
        assert (
            node_off.query(
                "SELECT count() FROM system.grants WHERE user_name = 'amb_name'"
            ).strip()
            == "1"
        )
    finally:
        node_off.query("DROP USER amb_name; DROP ROLE amb_name")


def test_set_role_refused_with_production_config():
    _, error = as_probe(node_default, "SET ROLE other_role", 1)
    assert "READONLY" in error


def test_ambiguous_name_refused_with_production_config():
    node_default.query("CREATE USER amb_name; CREATE ROLE amb_name")
    try:
        error = node_default.query_and_get_error(
            "GRANT SELECT ON system.one TO amb_name"
        )
        assert "BAD_ARGUMENTS" in error and "is ambiguous" in error
    finally:
        node_default.query("DROP USER amb_name; DROP ROLE amb_name")
