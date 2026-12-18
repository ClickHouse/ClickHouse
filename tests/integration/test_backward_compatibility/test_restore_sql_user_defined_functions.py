"""RESTORE of `system.functions` accepts SQL user-defined functions created by an older version,
including those that the current `CREATE FUNCTION` rejects."""

import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
# 25.3 still accepts every definition in FUNCTIONS except STORED_FUNCTIONS.
node = cluster.add_instance(
    "node",
    main_configs=["configs/backups.xml"],
    image="clickhouse/clickhouse-server",
    tag="25.3",
    stay_alive=True,
    with_installed_binary=True,
)

# Only versions before 22.2 created these, so the test writes them to the old node's storage.
STORED_FUNCTIONS = {"udf_three_arguments": "lambda(tuple(x), x, 1)"}
LEGACY_FUNCTIONS = {
    "udf_not_lambda": "JSONExtractString((x, y), x)",
    "udf_identity_arguments": "lambda(identity(x), x)",
    "udf_parametric_arguments": "lambda(quantile(0.5)(x), x)",
    **STORED_FUNCTIONS,
}
FUNCTIONS = {
    **LEGACY_FUNCTIONS,
    "udf_dotted_argument": "(x.y) -> x.y",
    "udf_nested_dotted_argument": "x -> arrayMap(y.z -> (y.z + x), [1, 2])",
    "udf_lambda": "(x, y) -> (x + y)",
}
# No version created these: RESTORE refuses them.
INVALID_FUNCTIONS = {
    "udf_not_identifiers": "f(g(1), 2)",
    "udf_duplicate_arguments": "(x, x) -> x",
}

LIST_FUNCTIONS = "SELECT name, create_query FROM system.functions WHERE origin = 'SQLUserDefined' ORDER BY name"


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def cleanup():
    yield
    drop_functions()
    node.restart_with_original_version(clear_data_dir=True)


def drop_functions():
    for name in [*FUNCTIONS, *INVALID_FUNCTIONS]:
        node.query(f"DROP FUNCTION IF EXISTS {name}")


def store_function(name, definition):
    node.exec_in_container(
        [
            "bash",
            "-c",
            f"echo 'CREATE FUNCTION {name} AS {definition}' > /var/lib/clickhouse/user_defined/function_{name}.sql",
        ],
        user="root",
    )


def new_backup(prefix):
    return f"File('/var/lib/clickhouse/backups/{prefix}_{uuid.uuid4().hex}')"


def test_restore_functions_created_by_older_version(start_cluster):
    for name, definition in FUNCTIONS.items():
        if name not in STORED_FUNCTIONS:
            node.query(f"CREATE FUNCTION {name} AS {definition}")
    for name, definition in STORED_FUNCTIONS.items():
        store_function(name, definition)
    node.restart_clickhouse()
    old_backup = new_backup("old")
    node.query(f"BACKUP TABLE system.functions TO {old_backup}")

    node.restart_with_latest_version()

    expected = node.query(LIST_FUNCTIONS)
    assert [row.split("\t")[0] for row in expected.splitlines()] == sorted(FUNCTIONS)

    node.query(f"RESTORE TABLE system.functions FROM {old_backup}")
    assert node.query(LIST_FUNCTIONS) == expected

    drop_functions()
    node.query(f"RESTORE TABLE system.functions FROM {old_backup}")
    assert node.query(LIST_FUNCTIONS) == expected

    backup = new_backup("new")
    node.query(f"BACKUP TABLE system.functions TO {backup}")
    drop_functions()
    node.query(f"RESTORE TABLE system.functions FROM {backup}")
    assert node.query(LIST_FUNCTIONS) == expected

    assert node.query("SELECT udf_lambda(1, 2)") == "3\n"

    for name, definition in LEGACY_FUNCTIONS.items():
        assert "BAD_ARGUMENTS" in node.query_and_get_error(
            f"CREATE FUNCTION {name}_new AS {definition}"
        )

    for name, definition in INVALID_FUNCTIONS.items():
        store_function(name, definition)
        node.restart_clickhouse()
        invalid_backup = new_backup("invalid")
        node.query(f"BACKUP TABLE system.functions TO {invalid_backup}")
        drop_functions()
        assert "BAD_ARGUMENTS" in node.query_and_get_error(
            f"RESTORE TABLE system.functions FROM {invalid_backup}"
        )
        assert name not in node.query(LIST_FUNCTIONS)


def test_function_named_as_other_letter_case_of_builtin(start_cluster):
    # 25.3 accepts this name and uses the function instead of the built-in `upper`.
    node.query("CREATE FUNCTION UPPER AS x -> 'shadow'")
    assert node.query("SELECT UPPER('a')") == "shadow\n"
    node.query("CREATE FUNCTION ROW_NUMBER AS x -> 42")
    backup = new_backup("letter_case")
    node.query(f"BACKUP TABLE system.functions TO {backup}")

    node.restart_with_latest_version()

    count = "SELECT count() FROM system.functions WHERE name = 'UPPER' AND origin = 'SQLUserDefined'"
    assert node.query(count) == "1\n"
    assert node.query("SELECT UPPER('a')") == "A\n"
    assert "FUNCTION_ALREADY_EXISTS" in node.query_and_get_error(
        "CREATE OR REPLACE FUNCTION UPPER AS x -> 'again'"
    )
    row_number_count = "SELECT count() FROM system.functions WHERE name = 'ROW_NUMBER' AND origin = 'SQLUserDefined'"
    assert node.query(row_number_count) == "1\n"
    assert "window function" in node.query_and_get_error("SELECT ROW_NUMBER(1)")

    node.query("DROP FUNCTION UPPER")
    assert node.query(count) == "0\n"
    node.query("DROP FUNCTION ROW_NUMBER")
    assert node.query(row_number_count) == "0\n"

    node.query(f"RESTORE TABLE system.functions FROM {backup}")
    assert node.query(count) == "1\n"
    assert node.query("SELECT UPPER('a')") == "A\n"

    node.query("DROP FUNCTION UPPER")
    node.query("DROP FUNCTION ROW_NUMBER")
