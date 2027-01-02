import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/config.d/disable_access_control_improvements.xml"],
)


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        node.query("CREATE DATABASE test")
        yield cluster

    finally:
        cluster.shutdown()


def test_create_table_as_source_with_secrets():
    """With `inherit_table_secrets_requires_grant` turned off, `CREATE TABLE ... AS`
    needs `SELECT` on a source with secrets in its definition, and it is refused if
    a row policy hides rows of the source or of a table that a read of the source
    goes through."""
    settings = {"allow_experimental_time_series_table": 1}
    url_engine = "URL('http://user:password@127.0.0.1:1/', 'CSV')"
    key_columns = (
        "(s String, e String DEFAULT encrypt('aes-128-ecb', s, '0123456789abcdef'))"
    )
    # The source and the clauses of the copy.
    copies = [
        ("url_src", ""),
        ("mv_src", ""),
        ("ts_src", ""),
        ("key_src", ""),
        ("alias_src", "ENGINE = MergeTree ORDER BY s"),
    ]
    policies = "test.url_src, test.mv_src, test.key_src, test.alias_target"

    def create_copy_query(source, clauses):
        return f"CREATE TABLE test.copy_of_{source} AS test.{source} {clauses}"

    try:
        # The server does not contact the URLs, it only copies the definitions.
        node.query(
            f"""
            CREATE TABLE test.url_src (id UInt64) ENGINE = {url_engine};
            CREATE TABLE test.url_src_open (id UInt64) ENGINE = {url_engine};
            CREATE TABLE test.local_src (id UInt64) ENGINE = MergeTree ORDER BY id;
            CREATE MATERIALIZED VIEW test.mv_src ENGINE = {url_engine}
                AS SELECT id FROM test.local_src;
            CREATE TABLE test.ts_src ENGINE = TimeSeries
                METRIC FAMILIES ENGINE = {url_engine};
            CREATE TABLE test.key_src {key_columns} ENGINE = MergeTree ORDER BY s;
            CREATE TABLE test.alias_target {key_columns} ENGINE = MergeTree ORDER BY s;
            CREATE TABLE test.alias_src ENGINE = Alias('test', 'alias_target');
            """,
            settings=settings,
        )

        # The inner table of `ts_src` that holds the masked engine.
        ts_uuid = node.query(
            "SELECT uuid FROM system.tables WHERE database = 'test' AND name = 'ts_src'"
        ).strip()
        ts_inner = f"test.`.inner_id.metricfamilies.{ts_uuid}`"
        policies += f", {ts_inner}"

        node.query(
            """
            CREATE USER A;
            GRANT CREATE TABLE, SHOW COLUMNS ON test.* TO A;
            GRANT URL ON *.* TO A;
            """
        )

        # `INHERIT TABLE SECRETS` is not checked, so it does not replace `SELECT`.
        node.query("GRANT INHERIT TABLE SECRETS ON test.* TO A")
        assert (
            "necessary to have the grant SELECT ON test.url_src"
            in node.query_and_get_error(create_copy_query("url_src", ""), user="A")
        )
        node.query("GRANT SELECT ON test.* TO A")

        # The policy of `ts_src` is on its inner table, and the policy of `alias_src`
        # is on its target: a read of the source goes through them.
        node.query(
            f"""
            CREATE ROW POLICY p ON test.url_src, test.mv_src USING id = 1 TO A;
            CREATE ROW POLICY p ON test.key_src, test.alias_target USING s = 'a' TO A;
            CREATE ROW POLICY p ON {ts_inner} USING metric_family = 'visible' TO A;
            CREATE ROW POLICY p ON test.url_src_open USING 1 TO A;
            """
        )

        for source, clauses in copies:
            assert "a row policy applies to it" in node.query_and_get_error(
                create_copy_query(source, clauses), user="A", settings=settings
            )

        # This policy hides no rows.
        node.query(create_copy_query("url_src_open", ""), user="A")

        node.query(f"DROP ROW POLICY p ON {policies}")
        for source, clauses in copies:
            node.query(create_copy_query(source, clauses), user="A", settings=settings)
    finally:
        node.query(f"DROP ROW POLICY IF EXISTS p ON {policies}, test.url_src_open")
        node.query("DROP USER IF EXISTS A")
        copy_names = ", ".join(
            f"test.copy_of_{source}" for source, _ in copies + [("url_src_open", "")]
        )
        node.query(f"DROP TABLE IF EXISTS {copy_names}")
        node.query(
            "DROP TABLE IF EXISTS test.alias_src, test.alias_target, test.key_src, "
            "test.ts_src, test.mv_src, test.local_src, test.url_src_open, test.url_src"
        )
