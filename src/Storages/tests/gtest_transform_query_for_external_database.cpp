#include <gtest/gtest.h>
#include <base/scope_guard.h>

#include <optional>

#include <fmt/format.h>

#include <Storages/MemorySettings.h>
#include <Storages/TableNameOrQuery.h>
#include <Storages/transformQueryForExternalDatabase.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Parsers/ParserCreateFunctionQuery.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Interpreters/DatabaseAndTableWithAlias.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ParserSelectQuery.h>
#include <Parsers/parseQuery.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/TreeRewriter.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Databases/DatabaseMemory.h>
#include <Storages/StorageMemory.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>

#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/QueryTreePassManager.h>
#include <Planner/Utils.h>

using namespace DB;


/// TODO: use gtest fixture
struct State
{
    State(const State&) = delete;

    ContextMutablePtr context;

    static const State & instance()
    {
        static State state;
        return state;
    }

    [[nodiscard]] const NamesAndTypesList & getColumns(size_t idx = 0) const
    {
        return tables[idx].columns;
    }

    [[nodiscard]] std::vector<TableWithColumnNamesAndTypes> getTables(size_t num = 0) const
    {
        std::vector<TableWithColumnNamesAndTypes> res;
        for (size_t i = 0; i < std::min(num, tables.size()); ++i)
            res.push_back(tables[i]);
        return res;
    }

private:

    static DatabaseAndTableWithAlias createDBAndTable(String table_name, String database_name = "test")
    {
        DatabaseAndTableWithAlias res;
        res.database = std::move(database_name);
        res.table = std::move(table_name);
        return res;
    }

    const std::vector<TableWithColumnNamesAndTypes> tables{
        TableWithColumnNamesAndTypes(
            createDBAndTable("table"),
            {
                {"column", DB::make_intrusive<DataTypeUInt8>()},
                {"apply_id", DB::make_intrusive<DataTypeUInt64>()},
                {"apply_type", DB::make_intrusive<DataTypeUInt8>()},
                {"apply_status", DB::make_intrusive<DataTypeUInt8>()},
                {"create_time", DB::make_intrusive<DataTypeDateTime>()},
                {"field", DB::make_intrusive<DataTypeString>()},
                {"value", DB::make_intrusive<DataTypeString>()},
                {"a", DB::make_intrusive<DataTypeUInt8>()},
                {"b", DB::make_intrusive<DataTypeDate>()},
                {"foo", DB::make_intrusive<DataTypeString>()},
                {"is_value", DataTypeFactory::instance().get("Bool")},
                {"uuid_col", DB::make_intrusive<DataTypeUUID>()},
                {"lc_uuid_col", DB::make_intrusive<DataTypeLowCardinality>(DB::make_intrusive<DataTypeUUID>())},
                {"arr", DB::make_intrusive<DataTypeArray>(DB::make_intrusive<DataTypeUInt8>())},
                {"nullable_flag", DB::make_intrusive<DataTypeNullable>(DB::make_intrusive<DataTypeUInt8>())},
                {"nullable_id", DB::make_intrusive<DataTypeNullable>(DB::make_intrusive<DataTypeUInt64>())},
            }),
        TableWithColumnNamesAndTypes(
            createDBAndTable("table2"),
            {
                {"num", DB::make_intrusive<DataTypeUInt8>()},
                {"attr", DB::make_intrusive<DataTypeString>()},
            }),
        TableWithColumnNamesAndTypes(
            createDBAndTable("external_table"),
            {
                {"ttt", DB::make_intrusive<DataTypeUInt8>()},
            }),
    };

    explicit State()
        : context(Context::createCopy(getContext().context))
    {
        tryRegisterFunctions();
        tryRegisterAggregateFunctions();
        DatabasePtr database = std::make_shared<DatabaseMemory>("test", context);

        for (const auto & tab : tables)
        {
            const auto & table_name = tab.table.table;
            const auto & db_name = tab.table.database;
            database->attachTable(
                context,
                table_name,
                std::make_shared<StorageMemory>(
                    StorageID(db_name, table_name), ColumnsDescription{tab.columns}, ConstraintsDescription{}, String{}, MemorySettings{}), {});
        }
        DatabaseCatalog::instance().attachDatabase(database->getDatabaseName(), database);

        context->setCurrentDatabase("test");
    }
};

/// A filter that is applied locally, on top of the rows read from the external table, and is not a part
/// of the query AST - `additional_table_filters` is the user-facing way to get one. `SelectQueryInfo`
/// is normally filled in by the interpreter / planner, so in the test it is filled in manually.
static ASTPtr parseLocalFilter(const std::string & filter)
{
    if (filter.empty())
        return nullptr;
    ParserExpression parser;
    return parseQuery(parser, filter, 1000, 1000, 1000000);
}

static void checkOld(
    const State & state,
    size_t table_num,
    const std::string & query,
    const std::string & expected,
    LiteralEscapingStyle literal_escaping_style = LiteralEscapingStyle::Regular,
    const NameSet & local_only_columns = {},
    bool require_dialect_neutral_literals = false,
    const std::string & additional_filter = "",
    std::optional<size_t> limit = {},
    bool allow_limit_push_down = true)
{
    ParserSelectQuery parser;
    ASTPtr ast = parseQuery(parser, query, 1000, 1000, 1000000);
    SelectQueryInfo query_info;
    SelectQueryOptions select_options;
    /// The static table list of `State` carries no aliases, while the real old-analyzer pipeline builds
    /// them from the query (`JoinedTables::tablesWithColumns`). Do the same here, otherwise a query such as
    /// `test.table AS t ... WHERE t.apply_id = 1` cannot resolve its qualified names.
    auto tables_with_columns = state.getTables(table_num);
    if (const auto * select = ast->as<ASTSelectQuery>(); select && select->tables())
    {
        for (const auto & child : select->tables()->children)
        {
            const auto * element = child->as<ASTTablesInSelectQueryElement>();
            const auto * table_expression
                = element && element->table_expression ? element->table_expression->as<ASTTableExpression>() : nullptr;
            if (!table_expression || !table_expression->database_and_table_name)
                continue;
            const DatabaseAndTableWithAlias db_and_table(*table_expression, "test");
            if (db_and_table.alias.empty())
                continue;
            for (auto & table : tables_with_columns)
                if (table.table.table == db_and_table.table)
                    table.table.alias = db_and_table.alias;
        }
    }
    query_info.syntax_analyzer_result
        = TreeRewriter(state.context).analyzeSelect(ast, DB::TreeRewriterResult(state.getColumns(0)), select_options, tables_with_columns);
    query_info.query = ast;
    if (auto additional_filter_ast = parseLocalFilter(additional_filter))
    {
        query_info.additional_filter_ast = additional_filter_ast;
        query_info.filter_asts.push_back(additional_filter_ast);
    }
    std::string transformed_query = transformQueryForExternalDatabase(
        query_info,
        query_info.syntax_analyzer_result->requiredSourceColumns(),
        state.getColumns(0), IdentifierQuotingStyle::DoubleQuotesPostgreSQL,
        literal_escaping_style, "test", "table", StorageID("test", "table"), state.context, limit, {}, local_only_columns,
        require_dialect_neutral_literals, allow_limit_push_down);

    EXPECT_EQ(transformed_query, expected) << query;
}

/// Required for transformQueryForExternalDatabase. In real life table expression is calculated via planner.
/// But in tests we can just find it in JOIN TREE.
static QueryTreeNodePtr findTableExpression(const QueryTreeNodePtr & node, const String & table_name)
{
    if (node->getNodeType() == QueryTreeNodeType::TABLE)
    {
        if (node->as<TableNode>()->getStorageID().table_name == table_name)
            return node;
    }

    if (node->getNodeType() == QueryTreeNodeType::JOIN)
    {
        if (auto res = findTableExpression(node->as<JoinNode>()->getLeftTableExpressionNode(), table_name))
            return res;
        if (auto res = findTableExpression(node->as<JoinNode>()->getRightTableExpressionNode(), table_name))
            return res;
    }
    return nullptr;
}

/// `column_names` - Normally it's passed to query plan step. But in test we do it manually.
static void checkNewAnalyzer(
    const State & state,
    const Names & column_names,
    const std::string & query,
    const std::string & expected,
    LiteralEscapingStyle literal_escaping_style = LiteralEscapingStyle::Regular,
    const NameSet & local_only_columns = {},
    bool require_dialect_neutral_literals = false,
    const std::string & additional_filter = "",
    std::optional<size_t> limit = {},
    bool allow_limit_push_down = true)
{
    ParserSelectQuery parser;
    ASTPtr ast = parseQuery(parser, query, 1000, 1000, 1000000);

    SelectQueryOptions select_query_options;
    auto query_tree = buildQueryTree(ast, state.context);
    QueryTreePassManager query_tree_pass_manager(state.context);
    addQueryTreePasses(query_tree_pass_manager);
    query_tree_pass_manager.run(query_tree);

    InterpreterSelectQueryAnalyzer interpreter(query_tree, state.context, select_query_options);
    interpreter.getQueryPlan();

    auto planner_context = interpreter.getPlanner().getPlannerContext();
    SelectQueryInfo query_info = buildSelectQueryInfo(query_tree, planner_context);
    const auto * query_node = query_info.query_tree->as<QueryNode>();
    if (!query_node)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "QueryNode expected");

    query_info.table_expression = static_pointer_cast<ITableExpressionNode>(findTableExpression(query_node->getJoinTreeNode(), "table"));
    query_info.additional_filter_ast = parseLocalFilter(additional_filter);

    std::string transformed_query = transformQueryForExternalDatabase(
        query_info, column_names, state.getColumns(0), IdentifierQuotingStyle::DoubleQuotesPostgreSQL,
        literal_escaping_style, "test", "table", StorageID("test", "table"), state.context, limit, {}, local_only_columns,
        require_dialect_neutral_literals, allow_limit_push_down);

    EXPECT_EQ(transformed_query, expected) << query;
}

static void check(
    const State & state,
    size_t table_num,
    const Names & column_names,
    const std::string & query,
    const std::string & expected,
    const std::string & expected_new = "",
    LiteralEscapingStyle literal_escaping_style = LiteralEscapingStyle::Regular,
    const NameSet & local_only_columns = {},
    bool require_dialect_neutral_literals = false,
    const std::string & additional_filter = "",
    std::optional<size_t> limit = {},
    bool allow_limit_push_down = true)
{
    {
        SCOPED_TRACE("Old analyzer");
        checkOld(state, table_num, query, expected, literal_escaping_style, local_only_columns, require_dialect_neutral_literals,
                 additional_filter, limit, allow_limit_push_down);
    }
    {
        SCOPED_TRACE("Analyzer");
        checkNewAnalyzer(state, column_names, query, expected_new.empty() ? expected : expected_new, literal_escaping_style,
                         local_only_columns, require_dialect_neutral_literals, additional_filter, limit, allow_limit_push_down);
    }
}

static void checkNewAnalyzer(
    const State & state,
    [[maybe_unused]] size_t table_num,
    const Names & column_names,
    const std::string & query,
    const std::string & expected,
    const std::string & expected_new = "",
    LiteralEscapingStyle literal_escaping_style = LiteralEscapingStyle::Regular,
    const NameSet & local_only_columns = {},
    bool require_dialect_neutral_literals = false,
    const std::string & additional_filter = "",
    std::optional<size_t> limit = {},
    bool allow_limit_push_down = true)
{
    SCOPED_TRACE("Analyzer");
    checkNewAnalyzer(state, column_names, query, expected_new.empty() ? expected : expected_new, literal_escaping_style,
                        local_only_columns, require_dialect_neutral_literals, additional_filter, limit, allow_limit_push_down);
}

/// `StorageXDBC` does not know which database is behind the bridge, so it asks for dialect-neutral
/// literals only: a string that `Regular` escaping writes differently from a standard-conforming
/// database is filtered by ClickHouse instead of being compared against different bytes remotely.
TEST(TransformQueryForExternalDatabase, DialectNeutralLiteralsOnly)
{
    const State & state = State::instance();

    /// A string every dialect reads the same way is still pushed down.
    check(state, 1, {"field"},
          "SELECT field FROM test.table WHERE field = 'plain'",
          R"(SELECT "field" FROM "test"."table" WHERE "field" = 'plain')",
          "",
          LiteralEscapingStyle::Regular, {}, true);

    /// A backslash, a quote and a control character are all written differently by the dialects.
    for (const char * literal : {R"('a\\b')", R"('it\'s')", R"('a\nb')"})
    {
        const std::string query = fmt::format("SELECT field FROM test.table WHERE field = {}", literal);
        check(state, 1, {"field"},
              query,
              R"(SELECT "field" FROM "test"."table")",
              "",
              LiteralEscapingStyle::Regular, {}, true);

        /// Without the flag the very same predicate is pushed down (this is what MySQL gets).
        SCOPED_TRACE(query);
        checkOld(state, 1, query, fmt::format(R"(SELECT "field" FROM "test"."table" WHERE "field" = {})", literal));
    }

    /// Only the branch over the unsafe literal stays local; a conjunction keeps the rest.
    check(state, 1, {"field", "column"},
          R"(SELECT field, column FROM test.table WHERE column = 1 AND field = 'a\\b')",
          R"(SELECT "column", "field" FROM "test"."table" WHERE "column" = 1)",
          R"(SELECT "field", "column" FROM "test"."table" WHERE "column" = 1)",
          LiteralEscapingStyle::Regular, {}, true);

    /// A nested literal in an IN set is covered too.
    check(state, 1, {"field"},
          R"(SELECT field FROM test.table WHERE field IN ('plain', 'a\\b'))",
          R"(SELECT "field" FROM "test"."table")",
          "",
          LiteralEscapingStyle::Regular, {}, true);
}

TEST(TransformQueryForExternalDatabase, InWithSingleElement)
{
    const State & state = State::instance();

    check(state, 1, {"column"},
          "SELECT column FROM test.table WHERE 1 IN (1)",
          R"(SELECT "column" FROM "test"."table" WHERE 1 = 1)",
          R"(SELECT "column" FROM "test"."table")");

    check(state, 1, {"column"},
          "SELECT column FROM test.table WHERE column IN (1, 2)",
          R"(SELECT "column" FROM "test"."table" WHERE "column" IN (1, 2))");

    check(state, 1, {"field"},
          "SELECT field FROM test.table WHERE field NOT IN ('hello', 'world')",
          R"(SELECT "field" FROM "test"."table" WHERE "field" NOT IN ('hello', 'world'))");
}

TEST(TransformQueryForExternalDatabase, InWithMultipleColumns)
{
    const State & state = State::instance();

    check(state, 1, {"column"},
          "SELECT column FROM test.table WHERE (1,1) IN ((1,1))",
          R"(SELECT "column" FROM "test"."table" WHERE 1 = 1)",
          R"(SELECT "column" FROM "test"."table")");
    check(state, 1, {"field", "value"},
          "SELECT field, value FROM test.table WHERE (field, value) IN (('foo', 'bar'))",
          R"(SELECT "field", "value" FROM "test"."table" WHERE ("field", "value") IN (('foo', 'bar')))");
    check(state, 1, {"field", "value"},
          "SELECT field, value FROM test.table WHERE (field, value) IN (('foo', 'bar'), ('qux', 'baz'))",
          R"(SELECT "field", "value" FROM "test"."table" WHERE ("field", "value") IN (('foo', 'bar'), ('qux', 'baz')))");
    /// The same single-row set carried by an explicit `tuple` call instead of the parser's
    /// fast-path `ASTLiteral(Tuple)` must keep its outer parentheses too.
    check(state, 1, {"field", "value"},
          "SELECT field, value FROM test.table WHERE tuple(field, value) IN (tuple('foo', 'bar'))",
          R"(SELECT "field", "value" FROM "test"."table" WHERE ("field", "value") IN (('foo', 'bar')))");
    check(state, 1, {"field", "value"},
          "SELECT field, value FROM test.table WHERE tuple(field, value) IN tuple('foo', 'bar')",
          R"(SELECT "field", "value" FROM "test"."table" WHERE ("field", "value") IN (('foo', 'bar')))");
    check(state, 1, {"field", "value"},
          "SELECT field, value FROM test.table WHERE tuple(field, value) IN (tuple(tuple('foo', 'bar'), tuple('qux', 'baz')))",
          R"(SELECT "field", "value" FROM "test"."table" WHERE ("field", "value") IN (('foo', 'bar'), ('qux', 'baz')))");
}

TEST(TransformQueryForExternalDatabase, InWithTable)
{
    const State & state = State::instance();

    check(state, 1, {"column"},
          "SELECT column FROM test.table WHERE 1 IN external_table",
          R"(SELECT "column" FROM "test"."table")");
    check(state, 1, {"column"},
          "WITH x as (SELECT * FROM external_table) SELECT column FROM test.table WHERE 1 IN (x)",
          R"(SELECT "column" FROM "test"."table")");
    check(state, 1, {"column", "field", "value"},
          "SELECT column, field, value FROM test.table WHERE column IN (1, 2)",
          R"(SELECT "column", "field", "value" FROM "test"."table" WHERE "column" IN (1, 2))");
    check(state, 1, {"column"},
          "SELECT column FROM test.table WHERE column NOT IN external_table AND column = 123",
          R"(SELECT "column" FROM "test"."table" WHERE "column" = 123)");
}

TEST(TransformQueryForExternalDatabase, Like)
{
    const State & state = State::instance();

    check(state, 1, {"field"},
          "SELECT field FROM test.table WHERE field LIKE '%hello%'",
          R"(SELECT "field" FROM "test"."table" WHERE "field" LIKE '%hello%')");
    check(state, 1, {"field"},
          "SELECT field FROM test.table WHERE field NOT LIKE 'w%rld'",
          R"(SELECT "field" FROM "test"."table" WHERE "field" NOT LIKE 'w%rld')");
}

TEST(TransformQueryForExternalDatabase, Substring)
{
    const State & state = State::instance();

    check(state, 1, {"field"},
          "SELECT field FROM test.table WHERE left(field, 10) = RIGHT(field, 10) AND SUBSTRING(field FROM 1 FOR 2) = 'Hello'",
          R"(SELECT "field" FROM "test"."table")");
}

TEST(TransformQueryForExternalDatabase, MultipleAndSubqueries)
{
    const State & state = State::instance();

    check(
        state,
        1,
        {"column"},
        "SELECT column FROM test.table WHERE 1 = 1 AND toString(column) = '42' AND column = 42 AND left(toString(column), 10) = "
        "RIGHT(toString(column), 10) AND column IN (1, 42) AND SUBSTRING(toString(column) FROM 1 FOR 2) = 'Hello' AND column != 4",
        R"(SELECT "column" FROM "test"."table" WHERE (1 = 1) AND ("column" = 42) AND ("column" IN (1, 42)) AND ("column" != 4))",
        R"(SELECT "column" FROM "test"."table" WHERE (1 = 1) AND ("column" = 42) AND ("column" IN (1, 42)))");
    check(state, 1, {"column"},
          "SELECT column FROM test.table WHERE toString(column) = '42' AND left(toString(column), 10) = RIGHT(toString(column), 10) AND column = 42",
          R"(SELECT "column" FROM "test"."table" WHERE "column" = 42)");
}

TEST(TransformQueryForExternalDatabase, Issue7245)
{
    const State & state = State::instance();

    check(state, 1, {"apply_id", "apply_type", "apply_status", "create_time"},
          "SELECT apply_id FROM test.table WHERE apply_type = 2 AND create_time > addDays(toDateTime('2019-01-01 01:02:03', 'UTC'),-7) AND apply_status IN (3,4)",
          R"(SELECT "apply_id", "apply_type", "apply_status", "create_time" FROM "test"."table" WHERE ("apply_type" = 2) AND ("create_time" > '2018-12-25 01:02:03') AND ("apply_status" IN (3, 4)))");
}

TEST(TransformQueryForExternalDatabase, Aliases)
{
    const State & state = State::instance();

    check(state, 1, {"field"},
          "SELECT field AS value, field AS display FROM table WHERE field NOT IN ('') AND display LIKE '%test%'",
          R"(SELECT "field" FROM "test"."table" WHERE ("field" NOT IN ('')) AND ("field" LIKE '%test%'))");
}

TEST(TransformQueryForExternalDatabase, ForeignColumnInWhere)
{
    const State & state = State::instance();

    check(state, 2, {"column", "apply_id"},
          "SELECT column FROM test.table "
          "JOIN test.table2 AS table2 ON (test.table.apply_id = table2.num) "
          "WHERE column > 2 AND apply_id = 1 AND table2.num = 1 AND table2.attr != ''",
          R"(SELECT "column", "apply_id" FROM "test"."table" WHERE ("column" > 2) AND ("apply_id" = 1))");
    check(state, 2, {"column", "apply_id"},
          "SELECT t.column FROM test.table AS t "
          "JOIN test.table2 AS table2 ON (t.apply_id = table2.num) "
          "WHERE t.apply_id = 1 AND table2.num = 1",
          R"(SELECT "column", "apply_id" FROM "test"."table" WHERE "apply_id" = 1)");
}

TEST(TransformQueryForExternalDatabase, ForeignColumnInWhereOr)
{
    const State & state = State::instance();

    check(state, 2, {"column", "apply_id"},
          "SELECT column FROM test.table "
          "JOIN test.table2 AS table2 ON (test.table.apply_id = table2.num) "
          "WHERE apply_id = 1 AND (column > 2 OR table2.num = 1)",
          R"(SELECT "column", "apply_id" FROM "test"."table" WHERE "apply_id" = 1)");
    check(state, 2, {"column"},
          "SELECT column FROM test.table "
          "JOIN test.table2 AS table2 ON (test.table.apply_id = table2.num) "
          "WHERE column > 2 OR table2.num = 1",
          R"(SELECT "column", "apply_id" FROM "test"."table")",
          R"(SELECT "column" FROM "test"."table")");
}

TEST(TransformQueryForExternalDatabase, NegationOverPrunedConjunction)
{
    const State & state = State::instance();

    check(state, 2, {"column", "apply_id"},
          "SELECT column FROM test.table "
          "JOIN test.table2 AS table2 ON (test.table.apply_id = table2.num) "
          "WHERE apply_id = 1 AND NOT (column > 2 AND table2.num = 1)",
          R"(SELECT "column", "apply_id" FROM "test"."table" WHERE "apply_id" = 1)");
}

TEST(TransformQueryForExternalDatabase, LocalOnlyColumns)
{
    const State & state = State::instance();
    state.context->setSetting("external_table_strict_query", false);

    check(state, 1, {"column", "apply_id"},
          "SELECT column FROM table WHERE column = 44 OR apply_id = 2",
          R"(SELECT "column", "apply_id" FROM "test"."table")",
          "",
          LiteralEscapingStyle::Regular,
          {"column"});
    check(state, 1, {"column", "apply_id"},
          "SELECT column FROM table WHERE apply_id = 2 AND NOT (column = 44 AND apply_id = 1)",
          R"(SELECT "column", "apply_id" FROM "test"."table" WHERE "apply_id" = 2)",
          "",
          LiteralEscapingStyle::Regular,
          {"column"});

    state.context->setSetting("external_table_strict_query", true);
    EXPECT_THROW(
        check(state, 1, {"column", "apply_id"},
              "SELECT column FROM table WHERE column = 44 OR apply_id = 2", "", "", LiteralEscapingStyle::Regular, {"column"}),
        Exception);
    state.context->setSetting("external_table_strict_query", false);
}

TEST(TransformQueryForExternalDatabase, TupleSurroundPredicates)
{
    const State & state = State::instance();

    check(
        state,
        1,
        {"column", "field", "a"},
        "SELECT column, field, a FROM table WHERE ((column > 10) AND (length(field) > 0)) AND a > 0",
        R"(SELECT "column", "field", "a" FROM "test"."table" WHERE ("a" > 0) AND ("column" > 10))");
}

TEST(TransformQueryForExternalDatabase, NoStrict)
{
    const State & state = State::instance();

    check(state, 1, {"field"},
          "SELECT field FROM table WHERE field IN (SELECT attr FROM table2)",
          R"(SELECT "field" FROM "test"."table")");
}

TEST(TransformQueryForExternalDatabase, Strict)
{
    const State & state = State::instance();
    state.context->setSetting("external_table_strict_query", true);

    check(state, 1, {"field"},
          "SELECT field FROM table WHERE field = '1'",
          R"(SELECT "field" FROM "test"."table" WHERE "field" = '1')");
    check(state, 1, {"field"},
          "SELECT field FROM table WHERE field IN ('1', '2')",
          R"(SELECT "field" FROM "test"."table" WHERE "field" IN ('1', '2'))");
    check(state, 1, {"field"},
          "SELECT field FROM table WHERE field LIKE '%test%'",
          R"(SELECT "field" FROM "test"."table" WHERE "field" LIKE '%test%')");

    /// A filter on a joined source is evaluated by the outer query and does not make the
    /// predicate on this external source non-pushdownable.
    check(state, 2, {"column", "apply_id"},
          "SELECT column FROM test.table "
          "JOIN test.table2 AS table2 ON test.table.apply_id = table2.num "
          "WHERE column > 2 AND apply_id = 1 AND table2.num = 1",
          R"(SELECT "column", "apply_id" FROM "test"."table" WHERE ("column" > 2) AND ("apply_id" = 1))");

    /// removeUnknownSubexpressionsFromWhere() takes place
    EXPECT_THROW(check(state, 1, {"field"}, "SELECT field FROM table WHERE field IN (SELECT attr FROM table2)", ""), Exception);
    /// !isCompatible() takes place
    EXPECT_THROW(check(state, 1, {"column"}, "SELECT column FROM test.table WHERE left(column, 10) = RIGHT(column, 10) AND SUBSTRING(column FROM 1 FOR 2) = 'Hello'", ""), Exception);
}

TEST(TransformQueryForExternalDatabase, QueryBackedExternalSourceStrictOldAnalyzer)
{
    const State & state = State::instance();
    state.context->setSetting("external_table_strict_query", true);

    ParserSelectQuery parser;
    ASTPtr ast = parseQuery(
        parser,
        "SELECT column FROM test.table JOIN test.table2 AS table2 ON test.table.apply_id = table2.num WHERE table2.num = 1",
        1000,
        1000,
        1000000);
    SelectQueryInfo query_info;
    SelectQueryOptions select_options;
    query_info.syntax_analyzer_result
        = TreeRewriter(state.context).analyzeSelect(ast, DB::TreeRewriterResult(state.getColumns(0)), select_options, state.getTables(2));
    query_info.query = ast;

    /// An outer filter that belongs only to a joined source is not a filter on the query-backed external source.
    EXPECT_NO_THROW(rejectOuterFilterForQueryBackedExternalSourceIfStrict(query_info, state.getColumns(0), state.context, StorageID("test", "table")));

    ast = parseQuery(
        parser,
        "SELECT column FROM test.table JOIN test.table2 AS table2 ON test.table.apply_id = table2.num WHERE 1 AND table2.num = 1",
        1000,
        1000,
        1000000);
    query_info.syntax_analyzer_result
        = TreeRewriter(state.context).analyzeSelect(ast, DB::TreeRewriterResult(state.getColumns(0)), select_options, state.getTables(2));
    query_info.query = ast;

    /// Pruning a foreign predicate may leave a true literal, which is not a filter on the source.
    EXPECT_NO_THROW(rejectOuterFilterForQueryBackedExternalSourceIfStrict(query_info, state.getColumns(0), state.context, StorageID("test", "table")));

    ast = parseQuery(
        parser,
        "SELECT column FROM test.table JOIN test.table2 AS table2 ON test.table.apply_id = table2.num PREWHERE table2.num = 1",
        1000,
        1000,
        1000000);
    query_info.syntax_analyzer_result
        = TreeRewriter(state.context).analyzeSelect(ast, DB::TreeRewriterResult(state.getColumns(0)), select_options, state.getTables(2));
    query_info.query = ast;

    /// A foreign-table `PREWHERE` must likewise not be treated as a filter on the query-backed source.
    EXPECT_NO_THROW(rejectOuterFilterForQueryBackedExternalSourceIfStrict(query_info, state.getColumns(0), state.context, StorageID("test", "table")));

    state.context->setSetting("external_table_strict_query", false);
}

TEST(TransformQueryForExternalDatabase, Null)
{
    const State & state = State::instance();

    check(state, 1, {"field"},
          "SELECT field FROM table WHERE field IS NULL",
          R"(SELECT "field" FROM "test"."table" WHERE "field" IS NULL)",
          R"(SELECT "field" FROM "test"."table" WHERE 1 = 0)");
    check(state, 1, {"field"},
          "SELECT field FROM table WHERE field IS NOT NULL",
          R"(SELECT "field" FROM "test"."table" WHERE "field" IS NOT NULL)",
          R"(SELECT "field" FROM "test"."table")");

    check(state, 1, {"field"},
          "SELECT field FROM table WHERE isNull(field)",
          R"(SELECT "field" FROM "test"."table" WHERE "field" IS NULL)",
          R"(SELECT "field" FROM "test"."table" WHERE 1 = 0)");
    check(state, 1, {"field"},
          "SELECT field FROM table WHERE isNotNull(field)",
          R"(SELECT "field" FROM "test"."table" WHERE "field" IS NOT NULL)",
          R"(SELECT "field" FROM "test"."table")");
}

TEST(TransformQueryForExternalDatabase, ToDate)
{
    const State & state = State::instance();

    check(state, 1, {"a", "b", "foo"},
        "SELECT foo FROM table WHERE a=10 AND b=toDate('2019-10-05', 'UTC')",
        R"(SELECT "a", "b", "foo" FROM "test"."table" WHERE ("a" = 10) AND ("b" = '2019-10-05'))");
}

TEST(TransformQueryForExternalDatabase, Analyzer)
{
    const State & state = State::instance();

    check(state, 1, {"field"},
        "SELECT count() FROM table WHERE field LIKE '%name_%'",
        R"(SELECT "field" FROM "test"."table" WHERE "field" LIKE '%name_%')");

    check(state, 1, {"column"},
        "SELECT 1 FROM table",
        R"(SELECT "column" FROM "test"."table")");

    check(state, 1, {"column"},
        "SELECT sleepEachRow(1) FROM table",
        R"(SELECT "column" FROM "test"."table")");

    check(state, 1, {"column", "apply_id", "apply_type", "apply_status", "create_time", "field", "value", "a", "b", "foo", "uuid_col", "lc_uuid_col", "arr"},
        "SELECT * EXCEPT (is_value, nullable_flag, nullable_id) FROM table WHERE (column) IN (1)",
        R"(SELECT "column", "apply_id", "apply_type", "apply_status", "create_time", "field", "value", "a", "b", "foo", "uuid_col", "lc_uuid_col", "arr" FROM "test"."table" WHERE ("column") IN (1))",
        R"(SELECT "column", "apply_id", "apply_type", "apply_status", "create_time", "field", "value", "a", "b", "foo", "uuid_col", "lc_uuid_col", "arr" FROM "test"."table" WHERE "column" IN (1))");

    check(state, 1, {"is_value"},
        "SELECT is_value FROM table WHERE is_value = true",
        R"(SELECT "is_value" FROM "test"."table" WHERE "is_value" = true)");

    check(state, 1, {"is_value"},
        "SELECT is_value FROM table WHERE is_value = 1",
        R"(SELECT "is_value" FROM "test"."table" WHERE "is_value" = 1)");
}

TEST(TransformQueryForExternalDatabase, Limit)
{
    const State & state = State::instance();

    check(state, 1, {"column"},
        "SELECT column FROM table LIMIT 10",
        R"(SELECT "column" FROM "test"."table" LIMIT 10)");

    /// The OFFSET is applied locally, so the rows it skips still have to be read from the
    /// external table: the pushed-down limit is `offset + length`.
    check(state, 1, {"column"},
        "SELECT column FROM table LIMIT 10 OFFSET 5",
        R"(SELECT "column" FROM "test"."table" LIMIT 15)");
    check(state, 1, {"column"},
        "SELECT column FROM table LIMIT 5, 10",
        R"(SELECT "column" FROM "test"."table" LIMIT 15)");

    /// An `OFFSET` without a `LIMIT` gives nothing to push down.
    check(state, 1, {"column"},
        "SELECT column FROM table OFFSET 5",
        R"(SELECT "column" FROM "test"."table")");

    /// `offset + length` must not overflow.
    check(state, 1, {"column"},
        "SELECT column FROM table LIMIT 18446744073709551615 OFFSET 1",
        R"(SELECT "column" FROM "test"."table")");

    check(state, 1, {"column"},
        "SELECT column FROM table LIMIT 10 BY column",
        R"(SELECT "column" FROM "test"."table")");

    check(state, 2, {"column", "apply_id"},
        "SELECT column FROM test.table "
        "JOIN test.table2 AS table2 ON (test.table.apply_id = test.table2.num) "
        "WHERE column > 2 AND apply_id = 1 AND table2.num = 1 AND table2.attr != '' LIMIT 10",
        R"(SELECT "column", "apply_id" FROM "test"."table" WHERE ("column" > 2) AND ("apply_id" = 1))");

    check(state, 2, {"column", "apply_id"},
        "SELECT column FROM test.table "
        "JOIN test.table2 AS table2 ON (test.table.apply_id = test.table2.num) LIMIT 10",
        R"(SELECT "column", "apply_id" FROM "test"."table")");

    /// Modifiers that are applied locally and change which rows the query returns must
    /// disable the push-down, including those that are not children of `ASTSelectQuery`
    /// (e.g. DISTINCT is just a flag): limiting remotely could return wrong results.
    check(state, 1, {"column"},
        "SELECT DISTINCT column FROM table LIMIT 10",
        R"(SELECT "column" FROM "test"."table")");

    /// SHUFFLE must sample before applying LIMIT.
    checkNewAnalyzer(state, {"column"},
        "SELECT column FROM table SHUFFLE LIMIT 10",
        R"(SELECT "column" FROM "test"."table")");

    checkNewAnalyzer(state, {"column"},
        "SELECT column FROM table SHUFFLE LIMIT 10 OFFSET 5",
        R"(SELECT "column" FROM "test"."table")");

    check(state, 1, {"column"},
        "SELECT column FROM table ORDER BY column LIMIT 10",
        R"(SELECT "column" FROM "test"."table")");

    check(state, 1, {"column"},
        "SELECT column FROM table ORDER BY column LIMIT 10 WITH TIES",
        R"(SELECT "column" FROM "test"."table")");

    check(state, 1, {"column"},
        "SELECT column FROM table GROUP BY column LIMIT 10",
        R"(SELECT "column" FROM "test"."table")");

    check(state, 1, {"column"},
        "SELECT column FROM table GROUP BY ALL LIMIT 10",
        R"(SELECT "column" FROM "test"."table")");

    /// The SELECT list is evaluated locally and the LIMIT is applied to its result, so expressions
    /// that do not map one source row to one result row must disable the push-down as well.
    check(state, 1, {"column"},
        "SELECT sum(column) FROM table LIMIT 1",
        R"(SELECT "column" FROM "test"."table")");

    check(state, 1, {"column"},
        "SELECT sum(column) + 1 FROM table LIMIT 1",
        R"(SELECT "column" FROM "test"."table")");

    checkNewAnalyzer(state, 1, {"column"},
        "SELECT sum(column) OVER () FROM table LIMIT 10",
        R"(SELECT "column" FROM "test"."table")");

    check(state, 1, {"column"},
        "SELECT arrayJoin(range(column)) FROM table LIMIT 10",
        R"(SELECT "column" FROM "test"."table")");

    /// `unnest` is a case-insensitive alias of `arrayJoin`. `TreeRewriter` normally rewrites it to the
    /// canonical name before this code runs, but not when `normalize_function_names` is disabled (and
    /// not for a secondary query of a distributed one), so the alias must be resolved here as well.
    check(state, 1, {"column"},
        "SELECT unnest(range(column)) FROM table LIMIT 10",
        R"(SELECT "column" FROM "test"."table")");

    state.context->setSetting("normalize_function_names", false);
    check(state, 1, {"column"},
        "SELECT unnest(range(column)) FROM table LIMIT 10",
        R"(SELECT "column" FROM "test"."table")");

    check(state, 1, {"column"},
        "SELECT UNNEST(range(column)) FROM table LIMIT 10",
        R"(SELECT "column" FROM "test"."table")");
    state.context->setSetting("normalize_function_names", true);

    /// A plain projection expression does not change the number of rows, so it is still pushed down.
    check(state, 1, {"column"},
        "SELECT column + 1 FROM table LIMIT 10",
        R"(SELECT "column" FROM "test"."table" LIMIT 10)");

    /// `arrayJoin` hidden inside the body of a SQL UDF. The UDF is inlined before the query reaches
    /// this code, but the verdict must not depend on that: the body is inspected as well.
    {
        const String udf_name = "test_transform_external_udf_array_join";
        ParserCreateFunctionQuery udf_parser;
        ASTPtr create_udf = parseQuery(udf_parser,
            "CREATE FUNCTION " + udf_name + " AS x -> arrayJoin(x)", 1000, 1000, 1000000);
        UserDefinedSQLFunctionFactory::instance().registerFunction(state.context, udf_name, create_udf, true, false);
        SCOPE_EXIT({ UserDefinedSQLFunctionFactory::instance().unregisterFunction(state.context, udf_name, true); });

        check(state, 1, {"column"},
            "SELECT " + udf_name + "(range(column)) FROM table LIMIT 10",
            R"(SELECT "column" FROM "test"."table")");

        /// The query AST as it is when the UDF has not been inlined into it.
        ParserSelectQuery parser;
        ASTPtr ast = parseQuery(parser, "SELECT " + udf_name + "(range(column)) FROM table LIMIT 10", 1000, 1000, 1000000);
        ASTPtr analyzed_ast = ast->clone();
        SelectQueryInfo query_info;
        query_info.syntax_analyzer_result = TreeRewriter(state.context).analyzeSelect(
            analyzed_ast, DB::TreeRewriterResult(state.getColumns(0)), SelectQueryOptions{}, state.getTables(1));
        query_info.query = ast;
        EXPECT_EQ(
            transformQueryForExternalDatabase(
                query_info, query_info.syntax_analyzer_result->requiredSourceColumns(), state.getColumns(0),
                IdentifierQuotingStyle::DoubleQuotes, LiteralEscapingStyle::Regular, "test", "table",
                StorageID("test", "table"), state.context, {}, {}, {}, false, true),
            R"(SELECT "column" FROM "test"."table")");
    }

    /// When the WHERE clause is copied to the external query only partially,
    /// the rest of it is applied locally, so the LIMIT must not be pushed down either.
    /// (Range comparisons on UUID columns are not compatible with external databases.)
    state.context->setSetting("external_table_strict_query", false);
    check(state, 1, {"column", "uuid_col"},
        "SELECT column FROM table WHERE column > 2 AND uuid_col > toUUID('12345678-1234-1234-1234-123456789012') LIMIT 10",
        R"(SELECT "column", "uuid_col" FROM "test"."table" WHERE "column" > 2)");

    /// The SETTINGS clause does not change the data, so it does not prevent the push-down.
    check(state, 1, {"column"},
        "SELECT column FROM table LIMIT 10 SETTINGS max_threads = 1",
        R"(SELECT "column" FROM "test"."table" LIMIT 10)");

    /// A filter that is applied locally on top of the rows read from the external table - here an
    /// `additional_table_filters` entry - is not a part of the rewritten query, but it runs before the
    /// LIMIT. Pushing the LIMIT down would truncate the remote result before that filter is applied and
    /// could return fewer rows than the query should.
    check(state, 1, {"column"},
        "SELECT column FROM table LIMIT 10",
        R"(SELECT "column" FROM "test"."table")",
        /*expected_new=*/"",
        /*literal_escaping_style=*/LiteralEscapingStyle::Regular,
        /*local_only_columns=*/{},
        /*require_dialect_neutral_literals=*/false,
        /*additional_filter=*/"column > 100");

    /// The same, with a WHERE clause that is fully pushed down: the local filter alone still blocks it.
    check(state, 1, {"column"},
        "SELECT column FROM table WHERE column > 2 LIMIT 10",
        R"(SELECT "column" FROM "test"."table" WHERE "column" > 2)",
        /*expected_new=*/"",
        /*literal_escaping_style=*/LiteralEscapingStyle::Regular,
        /*local_only_columns=*/{},
        /*require_dialect_neutral_literals=*/false,
        /*additional_filter=*/"column > 100");

    /// With the analyzer, a custom-key parallel-replicas predicate is installed as a planner filter
    /// instead of being retained in `SelectQueryInfo`. It is still local and runs before `LIMIT`.
    state.context->setSetting("allow_experimental_parallel_reading_from_replicas", String("1"));
    state.context->setSetting("max_parallel_replicas", String("2"));
    state.context->setSetting("parallel_replicas_count", String("2"));
    state.context->setSetting("parallel_replicas_mode", String("custom_key_sampling"));
    state.context->setSetting("parallel_replicas_custom_key", String("column"));
    check(state, 1, {"column"},
        "SELECT column FROM table LIMIT 10",
        R"(SELECT "column" FROM "test"."table")");
    state.context->setSetting("allow_experimental_parallel_reading_from_replicas", String("0"));
    state.context->setSetting("max_parallel_replicas", String("1"));
    state.context->setSetting("parallel_replicas_count", String("1"));

    /// `external_storage_push_down_limit = false` disables pushing the LIMIT down (previous behavior).
    state.context->setSetting("external_storage_push_down_limit", String("0"));
    check(state, 1, {"column"},
        "SELECT column FROM table LIMIT 10",
        R"(SELECT "column" FROM "test"."table")");

    /// An explicit limit supplied by `StoragePostgreSQL` must be disabled too.
    check(state, 1, {"column"},
        "SELECT column FROM table",
        R"(SELECT "column" FROM "test"."table")",
        /*expected_new=*/"",
        /*literal_escaping_style=*/LiteralEscapingStyle::Regular,
        /*local_only_columns=*/{},
        /*require_dialect_neutral_literals=*/false,
        /*additional_filter=*/"",
        /*limit=*/10);
    state.context->setSetting("external_storage_push_down_limit", String("1"));

    /// Generic ODBC/JDBC bridges only report identifier quoting. Until they also report
    /// LIMIT syntax support, they must retain the historical local LIMIT evaluation.
    check(state, 1, {"column"},
        "SELECT column FROM table LIMIT 10",
        R"(SELECT "column" FROM "test"."table")",
        /*expected_new=*/"",
        /*literal_escaping_style=*/LiteralEscapingStyle::Regular,
        /*local_only_columns=*/{},
        /*require_dialect_neutral_literals=*/false,
        /*additional_filter=*/"",
        /*limit=*/{},
        /*allow_limit_push_down=*/false);
}

TEST(TransformQueryForExternalDatabase, UUIDColumn)
{
    const State & state = State::instance();
    /// The State context is shared between tests; make sure strict mode (set by the Strict test)
    /// is off here, so non-compatible predicates are dropped rather than throwing.
    state.context->setSetting("external_table_strict_query", false);

    /// ClickHouse and external databases sort UUIDs differently, so range comparisons on a UUID
    /// column must not be pushed down - the predicate would compare against a different ordering
    /// and silently drop rows. It is applied locally instead, leaving the external query without it.
    /// See https://github.com/ClickHouse/ClickHouse/issues/105558.
    check(state, 1, {"uuid_col"},
          "SELECT uuid_col FROM table WHERE uuid_col >= toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0')",
          R"(SELECT "uuid_col" FROM "test"."table")");
    check(state, 1, {"uuid_col"},
          "SELECT uuid_col FROM table WHERE uuid_col < toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0')",
          R"(SELECT "uuid_col" FROM "test"."table")");

    /// The UUID column may be nested inside a tuple/row comparison; that must not be pushed down either.
    /// (The pushed-down query lists columns in table-definition order, so "a" precedes "uuid_col".)
    check(state, 1, {"a", "uuid_col"},
          "SELECT a, uuid_col FROM table WHERE (uuid_col, a) > (toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0'), 0)",
          R"(SELECT "a", "uuid_col" FROM "test"."table")");

    /// A LowCardinality(UUID) column is still UUID-backed, so its range comparisons must stay local too.
    check(state, 1, {"lc_uuid_col"},
          "SELECT lc_uuid_col FROM table WHERE lc_uuid_col > toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0')",
          R"(SELECT "lc_uuid_col" FROM "test"."table")");

    /// Equality does not depend on ordering, so it remains pushed down.
    check(state, 1, {"uuid_col"},
          "SELECT uuid_col FROM table WHERE uuid_col = toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0')",
          R"(SELECT "uuid_col" FROM "test"."table" WHERE "uuid_col" = '61f0c404-5cb3-11e7-907b-a6006ad3dba0')");

    /// In a conjunction, the equality is still pushed down while the range predicate stays local.
    check(state, 1, {"uuid_col"},
          "SELECT uuid_col FROM table WHERE uuid_col = toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0') AND uuid_col > toUUID('12345678-1234-1234-1234-123456789012')",
          R"(SELECT "uuid_col" FROM "test"."table" WHERE "uuid_col" = '61f0c404-5cb3-11e7-907b-a6006ad3dba0')");
}

TEST(TransformQueryForExternalDatabase, ArrayLiteral)
{
    const State & state = State::instance();
    /// The State context is shared between tests; make sure strict mode (set by the Strict test)
    /// is off here, so non-compatible predicates are dropped rather than throwing.
    state.context->setSetting("external_table_strict_query", false);

    /// External databases do not understand ClickHouse `[...]` array syntax, so predicates with
    /// Array literals must not be pushed down - they are evaluated locally instead. A top-level
    /// Array literal has been rejected since long ago:
    check(state, 1, {"arr"},
          "SELECT arr FROM table WHERE arr = [1, 2]",
          R"(SELECT "arr" FROM "test"."table")");

    /// But an Array literal nested inside an IN tuple must be rejected too, both for a
    /// single-row set (the pushed-down query lists columns in table-definition order):
    check(state, 1, {"a", "arr"},
          "SELECT a, arr FROM table WHERE (a, arr) IN ((1, [1, 2]))",
          R"(SELECT "a", "arr" FROM "test"."table")");

    /// ... and for a multi-row set:
    check(state, 1, {"a", "arr"},
          "SELECT a, arr FROM table WHERE (a, arr) IN ((1, [1, 2]), (3, [4]))",
          R"(SELECT "a", "arr" FROM "test"."table")");

    /// In a conjunction, the compatible predicate is still pushed down while the one with the
    /// nested Array literal stays local.
    check(state, 1, {"a", "arr"},
          "SELECT a, arr FROM table WHERE (a, arr) IN ((1, [1, 2])) AND a > 0",
          R"(SELECT "a", "arr" FROM "test"."table" WHERE "a" > 0)");
}

TEST(TransformQueryForExternalDatabase, RowValueOutsideComparison)
{
    const State & state = State::instance();
    /// The State context is shared between tests; make sure strict mode (set by the Strict test)
    /// is off here, so non-compatible predicates are dropped rather than throwing.
    state.context->setSetting("external_table_strict_query", false);

    /// A multi-column tuple is written as the row value `("field", "value")`, which MySQL and
    /// SQLite accept only next to a comparison or `IN`. As the argument of `IS NOT NULL` it is a
    /// syntax error there (SQLite: "row value misused"), so the predicate must not be pushed down
    /// - it is evaluated by ClickHouse instead. (Under the analyzer it folds away entirely,
    /// because a tuple of non-Nullable columns is never NULL.)
    check(state, 1, {"field", "value"},
          "SELECT field, value FROM table WHERE (field, value) IS NOT NULL",
          R"(SELECT "field", "value" FROM "test"."table")");
    check(state, 1, {"field", "value"},
          "SELECT field, value FROM table WHERE isNull((field, value))",
          R"(SELECT "field", "value" FROM "test"."table")",
          R"(SELECT "field", "value" FROM "test"."table" WHERE 1 = 0)");

    /// In a conjunction only the tuple predicate stays local.
    check(state, 1, {"field", "value", "a"},
          "SELECT field, value, a FROM table WHERE ((field, value) IS NOT NULL) AND (a > 0)",
          R"(SELECT "field", "value", "a" FROM "test"."table" WHERE ("a" > 0))",
          R"(SELECT "field", "value", "a" FROM "test"."table" WHERE (1 = 1) AND ("a" > 0))");

    /// A row value is still pushed down where the external database accepts it: as the left-hand
    /// side of `IN` (a tuple comparison is rewritten into per-column comparisons before the
    /// pushdown, so `IN` is the case that actually reaches the external database as a row value).
    check(state, 1, {"field", "value"},
          "SELECT field, value FROM table WHERE (field, value) IN (('foo', 'bar'))",
          R"(SELECT "field", "value" FROM "test"."table" WHERE ("field", "value") IN (('foo', 'bar')))");
    check(state, 1, {"field", "value"},
          "SELECT field, value FROM table WHERE (field, value) IN (('foo', 'bar'), ('x', 'y'))",
          R"(SELECT "field", "value" FROM "test"."table" WHERE ("field", "value") IN (('foo', 'bar'), ('x', 'y')))");

    /// In PostgreSQL a row constructor is an ordinary value expression, so there the same
    /// `IS NOT NULL` predicate is pushed down.
    checkOld(state, 1,
             "SELECT field, value FROM table WHERE (field, value) IS NOT NULL",
             R"(SELECT "field", "value" FROM "test"."table" WHERE ("field", "value") IS NOT NULL)",
             LiteralEscapingStyle::PostgreSQL);

    /// A tuple used as the whole condition is never valid SQL for the external database (not even
    /// for PostgreSQL, where `WHERE` requires a boolean and not a record); such a tuple is a list
    /// of predicates in ClickHouse, so it is pushed down as a conjunction instead. Only the old
    /// analyzer accepts a tuple as a filter at all.
    checkOld(state, 1,
             "SELECT a, column FROM table WHERE (a > 0, column > 10)",
             R"(SELECT "column", "a" FROM "test"."table" WHERE ("a" > 0) AND ("column" > 10))");
    checkOld(state, 1,
             "SELECT a, column FROM table WHERE (a > 0, column > 10)",
             R"(SELECT "column", "a" FROM "test"."table" WHERE ("a" > 0) AND ("column" > 10))",
             LiteralEscapingStyle::PostgreSQL);
}

/// A `boolean` column of PostgreSQL is read as `UInt8`, and PostgreSQL does not compare a `boolean` with
/// an integer, so 0 and 1 compared with a `UInt8` column are written quoted: PostgreSQL gives such a
/// literal the type of the column, whether that is a `boolean` or a number.
TEST(TransformQueryForExternalDatabase, ZeroAndOneComparedWithUInt8ColumnForPostgreSQL)
{
    const State & state = State::instance();

    auto check_postgresql = [&](const Names & column_names, const std::string & query, const std::string & expected)
    {
        check(state, 1, column_names, query, expected, /*expected_new=*/"", LiteralEscapingStyle::PostgreSQL);
    };

    /// A `Nullable` column: a `NULL` of PostgreSQL stays a `NULL`, and the comparison with it selects the
    /// row neither in ClickHouse nor in PostgreSQL.
    check_postgresql({"nullable_flag"},
        "SELECT nullable_flag FROM table WHERE nullable_flag = 1",
        R"(SELECT "nullable_flag" FROM "test"."table" WHERE "nullable_flag" = '1')");
    check_postgresql({"nullable_flag"},
        "SELECT nullable_flag FROM table WHERE nullable_flag = 0",
        R"(SELECT "nullable_flag" FROM "test"."table" WHERE "nullable_flag" = '0')");
    check_postgresql({"nullable_flag"},
        "SELECT nullable_flag FROM table WHERE nullable_flag != 1",
        R"(SELECT "nullable_flag" FROM "test"."table" WHERE "nullable_flag" != '1')");
    check_postgresql({"nullable_flag"},
        "SELECT nullable_flag FROM table WHERE 1 = nullable_flag",
        R"(SELECT "nullable_flag" FROM "test"."table" WHERE '1' = "nullable_flag")");
    check_postgresql({"nullable_flag"},
        "SELECT nullable_flag FROM table WHERE nullable_flag IN (0, 1)",
        R"(SELECT "nullable_flag" FROM "test"."table" WHERE "nullable_flag" IN ('0', '1'))");
    check_postgresql({"nullable_flag"},
        "SELECT nullable_flag FROM table WHERE nullable_flag NOT IN (0, 1)",
        R"(SELECT "nullable_flag" FROM "test"."table" WHERE "nullable_flag" NOT IN ('0', '1'))");
    check_postgresql({"nullable_flag"},
        "SELECT nullable_flag FROM table WHERE nullable_flag IN (1)",
        R"(SELECT "nullable_flag" FROM "test"."table" WHERE "nullable_flag" IN ('1'))");
    check_postgresql({"nullable_flag"},
        "SELECT nullable_flag FROM table WHERE NOT (nullable_flag = 1)",
        R"(SELECT "nullable_flag" FROM "test"."table" WHERE NOT ("nullable_flag" = '1'))");
    check_postgresql({"apply_id", "nullable_flag"},
        "SELECT nullable_flag, apply_id FROM table WHERE (nullable_flag = 1 OR nullable_flag = 0) AND apply_id != 0",
        R"(SELECT "apply_id", "nullable_flag" FROM "test"."table" WHERE (("nullable_flag" = '1') OR ("nullable_flag" = '0')) AND ("apply_id" != 0))");

    /// A column that is not `Nullable` reads a `NULL` of PostgreSQL as 0, so a comparison that is true for 0
    /// selects such a row in ClickHouse: the rows with `NULL` are added to it.
    check_postgresql({"column"},
        "SELECT column FROM table WHERE column = 0",
        R"(SELECT "column" FROM "test"."table" WHERE ("column" = '0') OR ("column" IS NULL))");
    check_postgresql({"column"},
        "SELECT column FROM table WHERE column != 1",
        R"(SELECT "column" FROM "test"."table" WHERE ("column" != '1') OR ("column" IS NULL))");
    check_postgresql({"column"},
        "SELECT column FROM table WHERE column IN (0, 1)",
        R"(SELECT "column" FROM "test"."table" WHERE ("column" IN ('0', '1')) OR ("column" IS NULL))");
    /// A comparison that is false for 0 does not select them, as in PostgreSQL.
    check_postgresql({"column"},
        "SELECT column FROM table WHERE column = 1",
        R"(SELECT "column" FROM "test"."table" WHERE "column" = '1')");
    check_postgresql({"column"},
        "SELECT column FROM table WHERE 1 = column",
        R"(SELECT "column" FROM "test"."table" WHERE '1' = "column")");
    check_postgresql({"column"},
        "SELECT column FROM table WHERE column NOT IN (0, 1)",
        R"(SELECT "column" FROM "test"."table" WHERE "column" NOT IN ('0', '1'))");
    check_postgresql({"column"},
        "SELECT column FROM table WHERE column IN (1)",
        R"(SELECT "column" FROM "test"."table" WHERE "column" IN ('1'))");
    /// Under a `NOT` it is the other way round: the comparison has to be false, not unknown, for a `NULL`.
    check_postgresql({"column"},
        "SELECT column FROM table WHERE NOT (column = 1)",
        R"(SELECT "column" FROM "test"."table" WHERE NOT (("column" = '1') AND ("column" IS NOT NULL)))");
    check_postgresql({"column"},
        "SELECT column FROM table WHERE NOT (column = 0)",
        R"(SELECT "column" FROM "test"."table" WHERE NOT ("column" = '0'))");
    check_postgresql({"column", "apply_id"},
        "SELECT column, apply_id FROM table WHERE (column = 1 OR column = 0) AND apply_id != 0",
        R"(SELECT "column", "apply_id" FROM "test"."table" WHERE (("column" = '1') OR (("column" = '0') OR ("column" IS NULL))) AND ("apply_id" != 0))");

    /// A `Bool` column is a `UInt8` column. A `Bool` literal is already written as PostgreSQL reads it.
    check_postgresql({"is_value"},
        "SELECT is_value FROM table WHERE is_value = 1",
        R"(SELECT "is_value" FROM "test"."table" WHERE "is_value" = '1')");
    check_postgresql({"is_value"},
        "SELECT is_value FROM table WHERE is_value = 0",
        R"(SELECT "is_value" FROM "test"."table" WHERE ("is_value" = '0') OR ("is_value" IS NULL))");
    check_postgresql({"is_value"},
        "SELECT is_value FROM table WHERE is_value = true",
        R"(SELECT "is_value" FROM "test"."table" WHERE "is_value" = true)");

    /// A constant of a signed type is 0 or 1 as well.
    check_postgresql({"nullable_flag"},
        "SELECT nullable_flag FROM table WHERE nullable_flag = toInt64(1)",
        R"(SELECT "nullable_flag" FROM "test"."table" WHERE "nullable_flag" = '1')");
    check_postgresql({"column"},
        "SELECT column FROM table WHERE column = toInt64(0)",
        R"(SELECT "column" FROM "test"."table" WHERE ("column" = '0') OR ("column" IS NULL))");

    /// The filter selects the rows that ClickHouse selects, so the LIMIT is pushed down with it as before.
    check_postgresql({"column"},
        "SELECT column FROM table WHERE column = 1 LIMIT 10",
        R"(SELECT "column" FROM "test"."table" WHERE "column" = '1' LIMIT 10)");
    check_postgresql({"column"},
        "SELECT column FROM table WHERE column = 0 LIMIT 10",
        R"(SELECT "column" FROM "test"."table" WHERE ("column" = '0') OR ("column" IS NULL) LIMIT 10)");

    /// Only 0 and 1 have a reading as a `boolean`; another number in the same list stays a number.
    check_postgresql({"column"},
        "SELECT column FROM table WHERE column = 2",
        R"(SELECT "column" FROM "test"."table" WHERE "column" = 2)");
    check_postgresql({"column"},
        "SELECT column FROM table WHERE column IN (1, 2)",
        R"(SELECT "column" FROM "test"."table" WHERE "column" IN ('1', 2))");

    /// A list with an element that is not an integer: ClickHouse converts it to the type of the column, so
    /// for a column that is not `Nullable` it is not known here whether the list has 0, and whether the rows
    /// with `NULL` have to be kept. Such a list is left as it is; for a `Nullable` column it does not matter.
    check_postgresql({"column"},
        "SELECT column FROM table WHERE column IN (1, '0')",
        R"(SELECT "column" FROM "test"."table" WHERE "column" IN (1, '0'))");
    check_postgresql({"nullable_flag"},
        "SELECT nullable_flag FROM table WHERE nullable_flag IN (1, '0')",
        R"(SELECT "nullable_flag" FROM "test"."table" WHERE "nullable_flag" IN ('1', '0'))");

    /// In a multi-column `IN` the positions of the `UInt8` columns are rewritten in every row, if every
    /// column of the left side is `Nullable`.
    check_postgresql({"nullable_flag", "nullable_id"},
        "SELECT nullable_flag, nullable_id FROM table WHERE (nullable_flag, nullable_id) IN ((0, 1), (1, 2))",
        R"(SELECT "nullable_flag", "nullable_id" FROM "test"."table" WHERE ("nullable_flag", "nullable_id") IN (('0', 1), ('1', 2)))");
    check_postgresql({"nullable_flag", "nullable_id"},
        "SELECT nullable_flag, nullable_id FROM table WHERE (nullable_flag, nullable_id) IN ((1, 5))",
        R"(SELECT "nullable_flag", "nullable_id" FROM "test"."table" WHERE ("nullable_flag", "nullable_id") IN (('1', 5)))");
    /// It is left as it is if a column of the left side is not `Nullable`, whether it is the `UInt8` one or
    /// another one, and when it is negated: the rows that ClickHouse selects by a value it reads a `NULL` as,
    /// or by the negation, cannot be kept.
    check_postgresql({"column", "apply_id"},
        "SELECT column, apply_id FROM table WHERE (column, apply_id) IN ((0, 1), (1, 2))",
        R"(SELECT "column", "apply_id" FROM "test"."table" WHERE ("column", "apply_id") IN ((0, 1), (1, 2)))");
    check_postgresql({"apply_id", "nullable_flag"},
        "SELECT nullable_flag, apply_id FROM table WHERE (nullable_flag, apply_id) IN ((0, 0), (1, 2))",
        R"(SELECT "apply_id", "nullable_flag" FROM "test"."table" WHERE ("nullable_flag", "apply_id") IN ((0, 0), (1, 2)))");
    check_postgresql({"nullable_flag", "nullable_id"},
        "SELECT nullable_flag, nullable_id FROM table WHERE (nullable_flag, nullable_id) NOT IN ((0, 1), (1, 2))",
        R"(SELECT "nullable_flag", "nullable_id" FROM "test"."table" WHERE ("nullable_flag", "nullable_id") NOT IN ((0, 1), (1, 2)))");

    /// The other comparisons, the columns of other types and the other databases are not changed.
    check_postgresql({"column"},
        "SELECT column FROM table WHERE column > 0",
        R"(SELECT "column" FROM "test"."table" WHERE "column" > 0)");
    check_postgresql({"apply_id"},
        "SELECT apply_id FROM table WHERE apply_id = 1",
        R"(SELECT "apply_id" FROM "test"."table" WHERE "apply_id" = 1)");
    check(state, 1, {"column"},
        "SELECT column FROM table WHERE column = 0",
        R"(SELECT "column" FROM "test"."table" WHERE "column" = 0)");
}

/// Parse a user-provided `(SELECT ...)` table argument of an external database engine / table
/// function and re-serialize it for the external database, the way `StorageMySQL`,
/// `StoragePostgreSQL` and `StorageSQLite` do for a query-backed source.
static String formatQueryTableArgument(
    const State & state,
    const std::string & argument,
    IdentifierQuotingStyle identifier_quoting_style,
    LiteralEscapingStyle literal_escaping_style,
    IdentifierQuotingRule identifier_quoting_rule = IdentifierQuotingRule::WhenNecessary)
{
    ParserSubquery parser;
    ASTPtr ast = parseQuery(parser, argument, 1000, 1000, 1000000);
    auto query = tryGetExternalDatabaseQuery(
        ast, state.context, identifier_quoting_style, literal_escaping_style, identifier_quoting_rule);
    EXPECT_TRUE(query.has_value()) << argument;
    return query.value_or("");
}

TEST(TransformQueryForExternalDatabase, QueryTableArgumentIdentifierQuotingForPostgreSQL)
{
    const State & state = State::instance();

    /// PostgreSQL folds an unquoted identifier to lower case and matches a quoted one case-sensitively,
    /// so the re-serialization of a `(SELECT ...)` source must keep a name that contains upper-case
    /// characters unquoted (`Foo` keeps resolving to the column `foo`), while a name without upper-case
    /// characters is quoted: PostgreSQL resolves `"where"` to the very same column as the bare `where`,
    /// which it rejects as a syntax error, being a reserved word.
    EXPECT_EQ(
        formatQueryTableArgument(state,
            R"((SELECT "where", Foo FROM "group"))",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL,
            IdentifierQuotingRule::AlwaysUnlessUpperCase),
        R"(SELECT "where", Foo FROM "group")");

    /// The quoting of a lower-case name does not change how PostgreSQL resolves it, and a mixed-case name
    /// is left to the ordinary folding.
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field, Value FROM test.table)",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL,
            IdentifierQuotingRule::AlwaysUnlessUpperCase),
        R"(SELECT "field", Value FROM "test"."table")");

    /// `ParserIdentifier` does not record whether an identifier was quoted, so a name the user quoted only
    /// to preserve its mixed-case spelling is the very same parsed identifier as the bare one and is emitted
    /// unquoted - PostgreSQL folds it to lower case. This is not a property of `AlwaysUnlessUpperCase`: the
    /// `WhenNecessary` rule it replaced produces byte-identical output here, which is what this comparison
    /// pins. A case-sensitive mixed-case object has to be addressed through the `query('...')` form, which is
    /// passed to the external database verbatim.
    const char * quoted_mixed_case = R"((SELECT "CamelCase" FROM "MixedCase"))";
    EXPECT_EQ(
        formatQueryTableArgument(state,
            quoted_mixed_case,
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL,
            IdentifierQuotingRule::AlwaysUnlessUpperCase),
        formatQueryTableArgument(state,
            quoted_mixed_case,
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL,
            IdentifierQuotingRule::WhenNecessary));
    EXPECT_EQ(
        formatQueryTableArgument(state,
            quoted_mixed_case,
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL,
            IdentifierQuotingRule::AlwaysUnlessUpperCase),
        "SELECT CamelCase FROM MixedCase");
}

TEST(TransformQueryForExternalDatabase, QueryTableArgumentForMySQL)
{
    const State & state = State::instance();

    /// The `(SELECT ...)` table argument is re-serialized from the parsed AST and sent to the
    /// external database as is, so ClickHouse-only syntax must not leak into it for MySQL
    /// (`Regular` escaping) either: an explicit `tuple(a, b)` call becomes the row value `(a, b)`,
    /// and a single-row multi-column `IN` set keeps its outer parentheses, exactly as for
    /// PostgreSQL / SQLite.
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field, value FROM test.table WHERE tuple(field, value) IN (tuple('foo', 'bar')))",
            IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular),
        "SELECT field, value FROM test.`table` WHERE (field, value) IN (('foo', 'bar'))");
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field, value FROM test.table WHERE tuple(field, value) IN (('foo', 'bar')))",
            IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular),
        "SELECT field, value FROM test.`table` WHERE (field, value) IN (('foo', 'bar'))");
    /// The same normalization for PostgreSQL, for parity.
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field, value FROM test.table WHERE tuple(field, value) IN (tuple('foo', 'bar')))",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL),
        R"(SELECT field, value FROM test."table" WHERE (field, value) IN (('foo', 'bar')))");
    /// A row value is also valid as an operand of a comparison.
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field FROM test.table WHERE (field, value) = ('foo', 'bar'))",
            IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular),
        "SELECT field FROM test.`table` WHERE (field, value) = ('foo', 'bar')");
    /// ... including MySQL's NULL-safe equality `<=>` (`isNotDistinctFrom`).
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field FROM test.table WHERE tuple(field, value) <=> tuple('foo', 'bar'))",
            IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular),
        "SELECT field FROM test.`table` WHERE (field, value) <=> ('foo', 'bar')");
    /// The internal `_CAST(literal, 'Type')` wrapper that `ConstantNode::toAST` puts around
    /// literals whose type does not survive the text round trip (the analyzer re-serializes the
    /// subquery argument from its query tree) is unwrapped back to the literal instead of being
    /// sent to the external database, which does not know the function.
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field FROM test.table WHERE (field, value) = _CAST(('foo', 'bar'), 'Tuple(String, String)'))",
            IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular),
        "SELECT field FROM test.`table` WHERE (field, value) = ('foo', 'bar')");

    /// Outside a comparison / IN, SQLite and MySQL do not accept the row value `(a, b)` (SQLite
    /// reports "row value misused" for `SELECT (1, 2)`), so a tuple in such a position is rejected
    /// instead of being sent as broken SQL - whether it is an explicit `tuple` call, the
    /// parenthesized form, or the literal the parser folds into a `Tuple` field.
    EXPECT_ANY_THROW(formatQueryTableArgument(state,
        "(SELECT tuple(field, value) FROM test.table)",
        IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular));
    EXPECT_ANY_THROW(formatQueryTableArgument(state,
        "(SELECT (field, value) FROM test.table)",
        IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular));
    EXPECT_ANY_THROW(formatQueryTableArgument(state,
        "(SELECT ('foo', 'bar') FROM test.table)",
        IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular));
    /// PostgreSQL row constructors are ordinary value expressions, valid in any expression
    /// position - the SELECT list, `IS [NOT] NULL` - so for PostgreSQL such tuples are sent
    /// through as row values instead of being rejected.
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT (field, value) FROM test.table)",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL),
        R"(SELECT (field, value) FROM test."table")");
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT ('foo', 'bar') FROM test.table)",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL),
        R"(SELECT ('foo', 'bar') FROM test."table")");
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field FROM test.table WHERE (field, value) IS NOT NULL)",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL),
        R"(SELECT field FROM test."table" WHERE (field, value) IS NOT NULL)");

    /// Expressions with no MySQL text form are rejected instead of being sent as broken SQL:
    /// `array` / `map` calls and `tuple` with fewer than two arguments ...
    EXPECT_ANY_THROW(formatQueryTableArgument(state,
        "(SELECT field FROM test.table WHERE field IN array('foo', 'bar'))",
        IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular));
    EXPECT_ANY_THROW(formatQueryTableArgument(state,
        "(SELECT field FROM test.table WHERE map('k', 'v') = map('k', 'v'))",
        IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular));
    EXPECT_ANY_THROW(formatQueryTableArgument(state,
        "(SELECT field FROM test.table WHERE tuple(field) IN (('foo', 'bar')))",
        IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular));
    /// ... as well as the equivalent literals, which the parser folds into `Array` / `Tuple`
    /// fields of a single `ASTLiteral` (for PostgreSQL / SQLite these are rejected at format
    /// time by the dialect field visitors, but the `Regular` style formats them in ClickHouse
    /// syntax without complaint).
    EXPECT_ANY_THROW(formatQueryTableArgument(state,
        "(SELECT field FROM test.table WHERE field IN ['foo', 'bar'])",
        IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular));
    EXPECT_ANY_THROW(formatQueryTableArgument(state,
        "(SELECT a, arr FROM test.table WHERE (a, arr) IN ((1, [1, 2])))",
        IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular));
}

/// The bugfix validation CI job compiles this test against the merge-base sources, where
/// `LiteralEscapingStyle::MySQL` does not exist yet, so the reference to it depends on a template parameter.
template <typename Style = LiteralEscapingStyle>
static std::optional<LiteralEscapingStyle> literalEscapingStyleOfMySQL()
{
    if constexpr (requires { Style::MySQL; })
        return Style::MySQL;
    else
        return std::nullopt;
}

TEST(TransformQueryForExternalDatabase, FormFeedForMySQL)
{
    const State & state = State::instance();
    state.context->setSetting("external_table_strict_query", false);

    const auto mysql = literalEscapingStyleOfMySQL();
    ASSERT_TRUE(mysql.has_value());

    /// MySQL reads `\f` as the letter `f`, so a form feed is sent as is in a pushed-down predicate ...
    check(state, 1, {"field"},
          R"(SELECT field FROM test.table WHERE field = 'a\fb')",
          "SELECT \"field\" FROM \"test\".\"table\" WHERE \"field\" = 'a\fb'",
          "",
          *mysql);
    check(state, 1, {"field"},
          R"(SELECT field FROM test.table WHERE field IN ('\f', 'plain'))",
          "SELECT \"field\" FROM \"test\".\"table\" WHERE \"field\" IN ('\f', 'plain')",
          "",
          *mysql);
    /// ... and in a query passed as the table argument.
    EXPECT_EQ(
        formatQueryTableArgument(state,
            R"((SELECT field FROM test.table WHERE field = 'a\fb'))",
            IdentifierQuotingStyle::BackticksMySQL, *mysql),
        "SELECT field FROM test.`table` WHERE field = 'a\fb'");

    /// The other escape sequences are the ones MySQL reads back, a NUL byte included: such a predicate is
    /// still pushed down, unlike for PostgreSQL and SQLite.
    check(state, 1, {"field"},
          R"(SELECT field FROM test.table WHERE field = 'it\'s\0a\\b\n')",
          R"(SELECT "field" FROM "test"."table" WHERE "field" = 'it\'s\0a\\b\n')",
          "",
          *mysql);

    /// A literal with no MySQL text form is rejected in a query passed as the table argument, as before.
    EXPECT_ANY_THROW(formatQueryTableArgument(state,
        "(SELECT field FROM test.table WHERE field IN ['foo', 'bar'])",
        IdentifierQuotingStyle::BackticksMySQL, *mysql));
}

TEST(TransformQueryForExternalDatabase, QueryTableArgumentForSQLite)
{
    const State & state = State::instance();

    /// SQLite parses ClickHouse's unquoted `inf` and `nan` spellings as identifiers. A query
    /// table argument is sent to SQLite as is, so reject non-finite literals instead of emitting
    /// invalid remote SQL. This also covers nested literals in an `IN` tuple.
    EXPECT_THROW(formatQueryTableArgument(state,
        "(SELECT field FROM test.table WHERE field = inf)",
        IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::SQLite), Exception);
    EXPECT_THROW(formatQueryTableArgument(state,
        "(SELECT field FROM test.table WHERE field IN (inf, 1.5))",
        IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::SQLite), Exception);

    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field FROM test.table WHERE field = 1.5)",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::SQLite),
        R"(SELECT field FROM test."table" WHERE field = 1.5)");
}

TEST(TransformQueryForExternalDatabase, QueryTableArgumentBooleanPredicate)
{
    const State & state = State::instance();

    /// A tuple in a boolean position - the `WHERE` / `HAVING` of the subquery, or an operand of
    /// `AND` / `OR` / `NOT` - is ClickHouse's list-of-predicates form, not a row value, and no
    /// external database accepts a row value as a condition anyway (PostgreSQL: "argument of
    /// WHERE must be type boolean, not type record"). It is lowered to a conjunction, the same
    /// way the predicate-pushdown path rewrites `WHERE (a > 0, b > 10)`.
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field, value FROM test.table WHERE (a > 0, value > 10))",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL),
        R"(SELECT field, value FROM test."table" WHERE (a > 0) AND (value > 10))");
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field, value FROM test.table WHERE tuple(a > 0, value > 10))",
            IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular),
        "SELECT field, value FROM test.`table` WHERE (a > 0) AND (value > 10)");
    /// ... including nested in `AND` / `OR` / `NOT` operands and in `HAVING`.
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field FROM test.table WHERE (field = 'foo') OR ((a > 0, value > 10)))",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL),
        R"(SELECT field FROM test."table" WHERE (field = 'foo') OR ((a > 0) AND (value > 10)))");
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field FROM test.table GROUP BY field HAVING (count() > 1, a > 0))",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL),
        R"(SELECT field FROM test."table" GROUP BY field HAVING (count() > 1) AND (a > 0))");
    /// A single-predicate `tuple` call is unwrapped to the predicate itself.
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field FROM test.table WHERE tuple(a > 0))",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL),
        R"(SELECT field FROM test."table" WHERE a > 0)");
    /// The folded `Tuple` literal carrier (a tuple of constants) is not a list of predicates the
    /// external database could evaluate - it is rejected for every dialect, including PostgreSQL,
    /// whose row constructors are otherwise valid anywhere but not as a condition.
    EXPECT_ANY_THROW(formatQueryTableArgument(state,
        "(SELECT field FROM test.table WHERE ('foo', 'bar'))",
        IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL));
    /// A genuine row value next to a comparison inside the lowered conjunction still works.
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field, value FROM test.table WHERE (a > 0, (field, value) = ('foo', 'bar')))",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL),
        R"(SELECT field, value FROM test."table" WHERE (a > 0) AND ((field, value) = ('foo', 'bar')))");
}

TEST(TransformQueryForExternalDatabase, QueryTableArgumentPrewhere)
{
    const State & state = State::instance();

    /// `PREWHERE` is ClickHouse-only syntax that no external database can parse; for the external
    /// database it is an ordinary filter, so it is lowered into `WHERE` ...
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field FROM test.table PREWHERE field = 'foo')",
            IdentifierQuotingStyle::BackticksMySQL, LiteralEscapingStyle::Regular),
        "SELECT field FROM test.`table` WHERE field = 'foo'");
    /// ... merging with an existing `WHERE` via `AND` ...
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field FROM test.table PREWHERE field = 'foo' WHERE value = 'bar')",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL),
        R"(SELECT field FROM test."table" WHERE (field = 'foo') AND (value = 'bar'))");
    /// ... and the lowered filter is a boolean position: a tuple-of-predicates `PREWHERE`
    /// becomes a conjunction, the same way it does in `WHERE`.
    EXPECT_EQ(
        formatQueryTableArgument(state,
            "(SELECT field, value FROM test.table PREWHERE (a > 0, value > 10))",
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL),
        R"(SELECT field, value FROM test."table" WHERE (a > 0) AND (value > 10))");
}

TEST(TransformQueryForExternalDatabase, SubqueryColumnProjectionQuotesForTheDialect)
{
    /// The projected column names of a `query('...')` / `(SELECT ...)` table argument are quoted by
    /// `quoteExternalIdentifier`, a separate if-chain whose fallback is ClickHouse backticks.
    EXPECT_EQ(
        buildQueryForExternalDatabaseSubquery("SELECT 1", {R"(a"b)"}, IdentifierQuotingStyle::DoubleQuotesPostgreSQL),
        R"(SELECT "a""b" FROM (SELECT 1)" "\n) AS __subquery");
    EXPECT_EQ(
        buildQueryForExternalDatabaseSubquery("SELECT 1", {R"(a"b)"}, IdentifierQuotingStyle::DoubleQuotes),
        R"(SELECT "a\"b" FROM (SELECT 1)" "\n) AS __subquery");
}
