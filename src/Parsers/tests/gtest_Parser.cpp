#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTCopyQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTRenameQuery.h>
#include <Parsers/Access/ASTCreateUserQuery.h>
#include <Parsers/Access/ParserCreateUserQuery.h>
#include <Parsers/Access/ASTCreateMaskingPolicyQuery.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <Parsers/Access/ParserCreateMaskingPolicyQuery.h>
#include <Parsers/Access/ASTAuthenticationData.h>
#include <Parsers/ParserAlterQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ParserOptimizeQuery.h>
#include <Parsers/ParserRenameQuery.h>
#include <Parsers/ParserAttachAccessEntity.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/ParserQueryWithOutput.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTShowTablesQuery.h>
#include <Parsers/ASTSystemQuery.h>
#include <Parsers/stripQuerySettings.h>
#include <Parsers/Lexer.h>
#include <Parsers/parseQuery.h>
#include <Parsers/PRQL/ParserPRQLQuery.h>
#include "config.h"
#include <Common/re2.h>
#include <span>
#include <string_view>
#include <unordered_set>
#include <gtest/gtest.h>
#include <Parsers/tests/gtest_common.h>
#include <Interpreters/ReplaceQueryParameterVisitor.h>
#include <boost/algorithm/string/replace.hpp>


namespace
{
using namespace DB;
using namespace std::literals;
}

[[maybe_unused]] static std::ostream & operator<<(std::ostream & ostr, const std::shared_ptr<IParser> & parser)
{
    return ostr << "Parser: " << parser->getName();
}

static std::ostream & operator<<(std::ostream & ostr, const ParserTestCase & test_case)
{
    // New line characters are removed because at the time of writing this the unit test results are parsed from the
    // command line output, and multi-line string representations are breaking the parsing logic.
    std::string input_text{test_case.input_text};
    boost::replace_all(input_text, "\n", "\\n");
    return ostr << "ParserTestCase input: " << input_text;
}

TEST(Lexer, NullInputWithMaxQuerySize)
{
    Lexer lexer(nullptr, nullptr, 262144);
    Token token = lexer.nextToken();
    EXPECT_EQ(TokenType::EndOfStream, token.type);
}

TEST(ParserCopyQuery, FormattingPreservesTableCopy)
{
    struct TestCase
    {
        String query;
        String formatted;
    };

    const std::vector<TestCase> test_cases = {
        {"COPY t TO STDOUT", "COPY t TO STDOUT"},
        {"COPY t TO STDOUT;", "COPY t TO STDOUT"},
        {"COPY t FROM STDIN", "COPY t FROM STDIN"},
        {"COPY db.t (a, b) TO STDOUT", "COPY db.t (a, b) TO STDOUT"},
        {"COPY db.t (a, b) FROM STDIN", "COPY db.t (a, b) FROM STDIN"},
        {
            R"(COPY "db name"."table name" ("first col", second) TO STDOUT)",
            "COPY `db name`.`table name` (`first col`, second) TO STDOUT",
        },
        {"COPY t TO STDOUT WITH (FORMAT csv)", "COPY t TO STDOUT WITH (FORMAT CSV)"},
        {"COPY t TO STDOUT WITH FORMAT csv", "COPY t TO STDOUT WITH (FORMAT CSV)"},
        {"COPY t TO STDOUT (FORMAT csv)", "COPY t TO STDOUT WITH (FORMAT CSV)"},
        {"COPY t TO STDOUT (FORMAT csv);", "COPY t TO STDOUT WITH (FORMAT CSV)"},
        {"COPY t TO STDOUT WITH (FORMAT csv, HEADER)", "COPY t TO STDOUT WITH (FORMAT CSV, HEADER)"},
        {"COPY t FROM STDIN (FORMAT csv, HEADER)", "COPY t FROM STDIN WITH (FORMAT CSV, HEADER)"},
        {"COPY t FROM STDIN (FORMAT csv, HEADER);", "COPY t FROM STDIN WITH (FORMAT CSV, HEADER)"},
        {"COPY t FROM STDIN WITH (HEADER)", "COPY t FROM STDIN WITH (HEADER)"},
        {"COPY t TO STDOUT WITH (FORMAT binary)", "COPY t TO STDOUT WITH (FORMAT Binary)"},
        {"COPY t TO STDOUT (FORMAT binary)", "COPY t TO STDOUT WITH (FORMAT Binary)"},
        {"COPY t TO STDOUT WITH (FORMAT text)", "COPY t TO STDOUT"},
        {"COPY t FROM STDIN (FORMAT text)", "COPY t FROM STDIN"},
        {"COPY t TO STDOUT WITH CSV HEADER", "COPY t TO STDOUT WITH (FORMAT CSV, HEADER)"},
        {"COPY t TO STDOUT CSV", "COPY t TO STDOUT WITH (FORMAT CSV)"},
        {"COPY t TO STDOUT CSV HEADER", "COPY t TO STDOUT WITH (FORMAT CSV, HEADER)"},
        {"COPY t TO STDOUT CSV HEADER;", "COPY t TO STDOUT WITH (FORMAT CSV, HEADER)"},
        {"COPY t FROM STDIN CSV HEADER", "COPY t FROM STDIN WITH (FORMAT CSV, HEADER)"},
        {"COPY t FROM STDIN CSV HEADER;", "COPY t FROM STDIN WITH (FORMAT CSV, HEADER)"},
        {"copy t from stdin csv header", "COPY t FROM STDIN WITH (FORMAT CSV, HEADER)"},
        {"COPY t TO STDOUT CSV HEADER false", "COPY t TO STDOUT WITH (FORMAT CSV)"},
        {"COPY t TO STDOUT BINARY", "COPY t TO STDOUT WITH (FORMAT Binary)"},
        {"COPY t FROM STDIN BINARY", "COPY t FROM STDIN WITH (FORMAT Binary)"},
        {"COPY t TO STDOUT CSV DELIMITER AS ','", "COPY t TO STDOUT WITH (FORMAT CSV)"},
    };

    for (const auto & test_case : test_cases)
    {
        ParserQuery parser(test_case.query.data() + test_case.query.size());
        ASTPtr ast = parseQuery(parser, test_case.query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << test_case.query;

        const auto * before = ast->as<ASTCopyQuery>();
        ASSERT_NE(nullptr, before) << "query: " << test_case.query;

        const String formatted = ast->formatWithSecretsOneLine();
        EXPECT_EQ(test_case.formatted, formatted) << "query: " << test_case.query;

        ParserQuery reparser(formatted.data() + formatted.size());
        ASTPtr reparsed = parseQuery(reparser, formatted, "", 0, 0, 0);
        ASSERT_NE(nullptr, reparsed) << "formatted query: " << formatted;

        const auto * after = reparsed->as<ASTCopyQuery>();
        ASSERT_NE(nullptr, after) << "formatted query: " << formatted;

        EXPECT_EQ(before->type, after->type) << "query: " << test_case.query;
        EXPECT_EQ(before->table_name, after->table_name) << "query: " << test_case.query;
        EXPECT_EQ(before->column_names, after->column_names) << "query: " << test_case.query;
        EXPECT_EQ(before->format, after->format) << "query: " << test_case.query;
        EXPECT_EQ(before->header, after->header) << "query: " << test_case.query;
    }
}

/// The parser does not throw for options it cannot serve: it records the reason in `unsupported_option`,
/// and the PostgreSQL handler answers with an `ErrorResponse`. This holds without `WITH` as well.
TEST(ParserCopyQuery, RecordsUnsupportedOptionsWithoutWith)
{
    const std::vector<String> queries = {
        "COPY t TO STDOUT (FORMAT csv, HEADER csv)",
        "COPY t TO STDOUT CSV DELIMITER ';'",
        "COPY t FROM STDIN CSV QUOTE '|'",
        "COPY t TO STDOUT CSV ENCODING 'UTF8'",
        "COPY t TO STDOUT (FORMAT csv, ENCODING 'UTF8')",
        "COPY t TO STDOUT (FORMAT parquet)",
    };

    for (const auto & query : queries)
    {
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;
        const auto * copy_query = ast->as<ASTCopyQuery>();
        ASSERT_NE(nullptr, copy_query) << "query: " << query;
        EXPECT_FALSE(copy_query->unsupported_option.empty()) << "query: " << query;
    }
}

/// The inner query of `COPY (query) TO STDOUT` is the only child of the node, also after `clone`.
TEST(ParserCopyQuery, SubqueryIsTheOnlyChild)
{
    const String query = "COPY (SELECT a, b FROM db.t WHERE x = 1) TO STDOUT WITH (FORMAT csv)";
    const String formatted = "COPY (SELECT a, b FROM db.t WHERE x = 1) TO STDOUT WITH (FORMAT CSV)";

    ParserQuery parser(query.data() + query.size());
    ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
    ASSERT_NE(nullptr, ast);

    const auto * copy_query = ast->as<ASTCopyQuery>();
    ASSERT_NE(nullptr, copy_query);
    EXPECT_EQ("SELECT a, b FROM db.t WHERE x = 1", copy_query->subquery);
    ASSERT_NE(nullptr, copy_query->subquery_ast.get());
    ASSERT_EQ(1u, copy_query->children.size());
    EXPECT_EQ(copy_query->subquery_ast.get(), copy_query->children[0].get());
    EXPECT_EQ(formatted, ast->formatWithSecretsOneLine());

    ASTPtr cloned = ast->clone();
    const auto * cloned_copy_query = cloned->as<ASTCopyQuery>();
    ASSERT_NE(nullptr, cloned_copy_query);
    ASSERT_EQ(1u, cloned_copy_query->children.size());
    EXPECT_EQ(cloned_copy_query->subquery_ast.get(), cloned_copy_query->children[0].get());
    EXPECT_NE(copy_query->subquery_ast.get(), cloned_copy_query->subquery_ast.get());
    EXPECT_EQ(copy_query->subquery, cloned_copy_query->subquery);
    EXPECT_EQ(formatted, cloned->formatWithSecretsOneLine());
    EXPECT_EQ(ast->getTreeHash(/*ignore_aliases=*/ false), cloned->getTreeHash(/*ignore_aliases=*/ false));
}

/// The output-option children (INTO OUTFILE, COMPRESSION, FORMAT, SETTINGS) must end up
/// in the same canonical order whether the AST is freshly parsed, cloned, or obtained by
/// a format+reparse roundtrip. Otherwise the tree hash differs across these paths, which
/// trips the `Inconsistent AST formatting` consistency check. See
/// `ASTQueryWithOutput::output_option_members`.
TEST(ParserQueryWithOutput, OutputOptionChildOrderIsCanonical)
{
    const std::vector<String> queries = {
        "SELECT 1 INTO OUTFILE 'x' COMPRESSION 'gz' FORMAT JSONEachRow",
        "SELECT 1 INTO OUTFILE 'x' COMPRESSION 'gz' FORMAT JSONEachRow SETTINGS max_threads = 1",
        "SELECT 1 INTO OUTFILE 'x' COMPRESSION 'gz' SETTINGS max_threads = 1 FORMAT JSONEachRow",
        "SELECT 1 FORMAT JSONEachRow SETTINGS max_threads = 1",
        "SELECT 1 SETTINGS max_threads = 1 FORMAT JSONEachRow",
    };

    for (const auto & query : queries)
    {
        ParserQueryWithOutput parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        /// A clone must have the same tree hash as the original.
        ASTPtr cloned = ast->clone();
        EXPECT_EQ(ast->getTreeHash(false), cloned->getTreeHash(false)) << "clone of: " << query;

        /// A format+reparse roundtrip must reproduce the same tree hash.
        String formatted = ast->formatWithSecretsOneLine();
        ASTPtr reparsed = parseQuery(parser, formatted, "", 0, 0, 0);
        ASSERT_NE(nullptr, reparsed) << "reparse of: " << formatted;
        EXPECT_EQ(ast->getTreeHash(false), reparsed->getTreeHash(false)) << "roundtrip of: " << query;
    }
}

/// `ASTExplainQuery` also carries its own EXPLAIN-level settings, which `ParserExplainQuery`
/// parses *before* the explained query (so `children = [ast_settings, query]`). The clone must
/// re-add the children in the same order, otherwise it gets a different `getTreeHash` than a
/// freshly parsed AST. See `ASTExplainQuery::clone`.
TEST(ParserExplainQuery, ExplainSettingsChildOrderIsCanonical)
{
    const std::vector<String> queries = {
        "EXPLAIN header = 1 SELECT 1",
        "EXPLAIN PLAN actions = 1, indexes = 1 SELECT 1",
        "EXPLAIN AST optimize = 1 SELECT 1",
        "EXPLAIN header = 1 SELECT 1 FORMAT JSONEachRow",
    };

    for (const auto & query : queries)
    {
        ParserQueryWithOutput parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        ASTPtr cloned = ast->clone();
        EXPECT_EQ(ast->getTreeHash(false), cloned->getTreeHash(false)) << "clone of: " << query;

        String formatted = ast->formatWithSecretsOneLine();
        ASTPtr reparsed = parseQuery(parser, formatted, "", 0, 0, 0);
        ASSERT_NE(nullptr, reparsed) << "reparse of: " << formatted;
        EXPECT_EQ(ast->getTreeHash(false), reparsed->getTreeHash(false)) << "roundtrip of: " << query;
    }
}

/// `ASTExecuteAsQuery` is another `ASTQueryWithOutput` carrier, but it is parsed outside
/// `ParserQueryWithOutput`: `ParserExecuteAsQuery` hoists the subquery output options to the
/// outer query. The hoisting appends them to `children` after the subquery and in the canonical
/// `output_option_members` order, so that a freshly parsed `EXECUTE AS ... <output options>` and
/// its clone share the same child order (and therefore the same tree hash).
TEST(ParserExecuteAsQuery, OutputOptionChildOrderIsCanonical)
{
    const std::vector<String> queries = {
        "EXECUTE AS u SELECT 1 INTO OUTFILE 'x' COMPRESSION 'gz' FORMAT JSONEachRow",
        "EXECUTE AS u SELECT 1 FORMAT JSONEachRow SETTINGS max_threads = 1",
        "EXECUTE AS u SELECT 1 INTO OUTFILE 'x' FORMAT JSONEachRow",
    };

    for (const auto & query : queries)
    {
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        ASTPtr cloned = ast->clone();
        EXPECT_EQ(ast->getTreeHash(false), cloned->getTreeHash(false)) << "clone of: " << query;

        String formatted = ast->formatWithSecretsOneLine();
        ASTPtr reparsed = parseQuery(parser, formatted, "", 0, 0, 0);
        ASSERT_NE(nullptr, reparsed) << "reparse of: " << formatted;
        EXPECT_EQ(ast->getTreeHash(false), reparsed->getTreeHash(false)) << "roundtrip of: " << query;
    }
}

/// `IAST`'s copy constructor copies `children` as-is, so a `clone()` built on `make_intrusive<T>(*this)`
/// has to clear them before re-adding: otherwise the clone keeps pointing at the original's nodes and
/// mutating one is visible through the other. The AST fuzzer reports that as
/// `IAST::clone() is broken for some AST node`. See `ASTDropQuery::clone`.
TEST(ParserQueryWithOutput, CloneOwnsItsChildren)
{
    const std::vector<String> queries = {
        "DROP TABLE db.t",
        "DROP TABLE t1, t2, t3",
        "DROP TABLE IF EXISTS db.t SYNC FORMAT JSONEachRow",
        "TRUNCATE TABLE db.t",
        "DETACH TABLE db.t PERMANENTLY",
        "UNDROP TABLE db.t",
        "UNDROP TABLE db.t FORMAT JSONEachRow",
        "DESCRIBE FILESYSTEM CACHE 'cache'",
        "DESCRIBE FILESYSTEM CACHE 'cache' FORMAT JSONEachRow",
    };

    const auto collect = [](const IAST & ast, auto & self) -> std::unordered_set<const IAST *>
    {
        std::unordered_set<const IAST *> nodes{&ast};
        for (const auto & child : ast.children)
            nodes.merge(self(*child, self));
        return nodes;
    };

    for (const auto & query : queries)
    {
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        ASTPtr cloned = ast->clone();
        const auto original_nodes = collect(*ast, collect);
        for (const auto * node : collect(*cloned, collect))
            EXPECT_FALSE(original_nodes.contains(node)) << "clone shares a node with the original: " << query;

        /// The clone must also reproduce the child order a fresh parse produces, so that a query
        /// and its clone hash the same.
        EXPECT_EQ(ast->getTreeHash(false), cloned->getTreeHash(false)) << "clone of: " << query;
    }
}

/// In implicit-SELECT mode (no `SELECT` keyword, e.g. `clickhouse-local`'s `1 + 2`), the very
/// first element of the SELECT expression list starts at the very first token of the whole
/// query, i.e. there is no previous token at all. `ExpressionLayer`'s trailing-comma-before-alias
/// lookahead used to decrement a copy of the token iterator without checking for this,
/// underflowing `TokenIterator::index` (an unsigned `size_t`) to `SIZE_MAX` and corrupting the
/// shared token cache used to compute where the statement ends - which broke splitting
/// multi-statement input. This must parse cleanly, not hang or misparse.
TEST(ParserQuery, ImplicitSelectTrailingCommaDoesNotUnderflow)
{
    const std::vector<String> queries = {
        "1 AS from",
        "1 AS from, FROM numbers(1)",
    };

    for (const auto & query : queries)
    {
        ParserQuery parser(query.data() + query.size(), /*allow_settings_after_format_in_insert*/ false, /*implicit_select*/ true);
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        String formatted = ast->formatWithSecretsOneLine();
        ASTPtr reparsed = parseQuery(parser, formatted, "", 0, 0, 0);
        ASSERT_NE(nullptr, reparsed) << "reparse of: " << formatted;
        EXPECT_EQ(ast->getTreeHash(false), reparsed->getTreeHash(false)) << "roundtrip of: " << query;
    }
}

/// The underflow corrupted the shared token cache used to compute where a statement ends, which
/// is exactly what `splitMultipartQuery` relies on to find the boundary between two statements
/// in multi-query input. Exercise that path directly rather than just parsing a single statement
/// in isolation, matching the original bug report (`1 AS from; upper('Hello')` merged into one
/// oversized "statement" and was rejected as "Multi-statements are not allowed").
TEST(ParserQuery, ImplicitSelectTrailingCommaDoesNotCorruptMultiStatementSplit)
{
    const String queries_text = "1 AS from; upper('Hello')";
    std::vector<String> queries_list;
    auto parse_res = splitMultipartQuery(queries_text, queries_list, 0, 0, 0, false, true);

    ASSERT_TRUE(parse_res.second) << "failed to fully split: " << queries_text;
    ASSERT_EQ(2, queries_list.size());
    EXPECT_EQ("1 AS from;", queries_list[0]);
    EXPECT_EQ("upper('Hello')", queries_list[1]);
}

TEST(ParserShowTablesQuery, PreserveEmptyLike)
{
    const std::vector<String> queries = {
        "SHOW TABLES LIKE ''",
        "SHOW TABLES NOT ILIKE ''",
        "SHOW DATABASES LIKE ''",
        "SHOW CLUSTERS ILIKE ''",
        "SHOW MERGES NOT LIKE ''",
        "SHOW SETTINGS LIKE ''",
        "SHOW CHANGED SETTINGS ILIKE ''",
    };

    for (const auto & query : queries)
    {
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;
        EXPECT_EQ(query, ast->formatWithSecretsOneLine()) << "query: " << query;
    }
}

TEST(ParserShowTablesQuery, CloneOwnsWhereAndLimit)
{
    const String query = "SHOW TABLES WHERE name = 'x' LIMIT 1";
    ParserQuery parser(query.data() + query.size());
    ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
    ASSERT_NE(nullptr, ast);

    ASTPtr cloned = ast->clone();
    const auto & original = ast->as<ASTShowTablesQuery &>();
    const auto & copy = cloned->as<ASTShowTablesQuery &>();

    ASSERT_NE(nullptr, original.where_expression);
    ASSERT_NE(nullptr, copy.where_expression);
    EXPECT_NE(original.where_expression.get(), copy.where_expression.get());

    ASSERT_NE(nullptr, original.limit_length);
    ASSERT_NE(nullptr, copy.limit_length);
    EXPECT_NE(original.limit_length.get(), copy.limit_length.get());

    EXPECT_EQ(ast->getTreeHash(false), cloned->getTreeHash(false));
}

TEST(ParserShowFunctionsQuery, PreserveEmptyLike)
{
    const std::vector<String> queries = {
        "SHOW FUNCTIONS LIKE ''",
        "SHOW FUNCTIONS ILIKE ''",
    };

    for (const auto & query : queries)
    {
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;
        EXPECT_EQ(query, ast->formatWithSecretsOneLine()) << "query: " << query;
    }
}

/// A query built without a roles set (the parser never makes one for `CREATE` and `ATTACH`) applies to
/// nobody, and a missing `TO` is read back as `ALL`, so it has to be formatted as `TO NONE`.
/// A role or user named like a keyword of a roles list must stay quoted when its name comes from a query parameter
/// too: `executeDDLQueryOnCluster` sends the formatted query to the other hosts, which would read a bare `NONE` as
/// the keyword and grant to nobody.
TEST(ParserRolesOrUsersSet, SubstitutedKeywordNameStaysQuoted)
{
    const std::string query = "GRANT USAGE ON *.* TO {target:Identifier}";

    ParserQuery parser(query.data() + query.size());
    ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
    ASSERT_NE(nullptr, ast);
    EXPECT_EQ("GRANT USAGE ON *.* TO {target:Identifier}", ast->formatWithSecretsOneLine());

    for (const auto & [name, expected] : std::vector<std::pair<String, String>>{
             {"NONE", "GRANT USAGE ON *.* TO `NONE`"},
             {"all", "GRANT USAGE ON *.* TO `all`"},
             {"Except", "GRANT USAGE ON *.* TO `Except`"},
             {"r1", "GRANT USAGE ON *.* TO r1"}})
    {
        ASTPtr substituted = ast->clone();
        ReplaceQueryParameterVisitor(NameToNameMap{{"target", name}}).visit(substituted);
        EXPECT_EQ(expected, substituted->formatWithSecretsOneLine()) << "name: " << name;
    }

    /// With a host, the user name is checked without it, and the whole name is quoted: a bare `NONE` would end the list before `@`.
    const std::string query_with_host = "GRANT USAGE ON *.* TO {target:Identifier}@localhost";
    ParserQuery parser_with_host(query_with_host.data() + query_with_host.size());
    ASTPtr ast_with_host = parseQuery(parser_with_host, query_with_host, "", 0, 0, 0);
    ASSERT_NE(nullptr, ast_with_host);

    for (const auto & [name, expected] : std::vector<std::pair<String, String>>{
             {"NONE", "GRANT USAGE ON *.* TO `NONE@localhost`"},
             {"r1", "GRANT USAGE ON *.* TO r1@'localhost'"}})
    {
        ASTPtr substituted = ast_with_host->clone();
        ReplaceQueryParameterVisitor(NameToNameMap{{"target", name}}).visit(substituted);
        EXPECT_EQ(expected, substituted->formatWithSecretsOneLine()) << "name: " << name;
    }
}

TEST(ParserCreateMaskingPolicyQuery, FormatWithoutRolesKeepsToNone)
{
    struct Case
    {
        String query;
        bool attach_mode;
        String expected;
    };

    const std::vector<Case> cases = {
        {"CREATE MASKING POLICY p ON db.t UPDATE email = '***' TO ALL", false, "CREATE MASKING POLICY p ON db.t UPDATE email = '***' TO NONE"},
        {"ATTACH MASKING POLICY p ON db.t TO ALL", true, "ATTACH MASKING POLICY p ON db.t TO NONE"},
        {"ALTER MASKING POLICY p ON db.t UPDATE email = '***' TO ALL", false, "ALTER MASKING POLICY p ON db.t UPDATE email = '***'"},
    };

    for (const auto & test_case : cases)
    {
        ParserCreateMaskingPolicy parser;
        if (test_case.attach_mode)
            parser.useAttachMode();

        ASTPtr ast = parseQuery(parser, test_case.query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << test_case.query;
        IAST::mutateInPlace(ast).as<ASTCreateMaskingPolicyQuery &>().roles = nullptr;

        const String formatted = ast->formatWithSecretsOneLine();
        EXPECT_EQ(test_case.expected, formatted) << "query: " << test_case.query;

        ASTPtr parsed_back = parseQuery(parser, formatted, "", 0, 0, 0);
        ASSERT_NE(nullptr, parsed_back) << "query: " << formatted;
        const auto & roles = parsed_back->as<ASTCreateMaskingPolicyQuery &>().roles;
        if (roles)
            EXPECT_TRUE(roles->empty()) << "query: " << formatted;
    }
}

TEST(ParserCheckQuery, RejectEmptyPartName)
{
    const String query = "CHECK TABLE t PART ''";
    ParserQuery parser(query.data() + query.size());
    EXPECT_THROW(parseQuery(parser, query, "", 0, 0, 0), DB::Exception);
}
/// `ASTIndexDeclaration` carries a `part_of_create_index_query` flag that switches its formatting
/// between the `CREATE INDEX` form (`(expr) TYPE ...`, with the extra wrapper this PR restores for
/// parenthesized expressions) and the column-list form (`name expr TYPE ...`). `clone()` must carry
/// that flag over, otherwise `clone()->format()` diverges from `format()`. Assert on the formatted
/// string rather than `getTreeHash`, because the tree hash does not include the flag.
TEST(ParserCreateIndexQuery, ClonePreservesCreateIndexFormatting)
{
    const std::vector<String> queries = {
        "CREATE INDEX i ON t ((a())) TYPE a GRANULARITY 1",
        "CREATE INDEX i ON t ((a, b).1) TYPE minmax GRANULARITY 1",
        "CREATE INDEX i ON t ((a, b) -> a) TYPE minmax GRANULARITY 1",
        "CREATE INDEX i ON t ((a + b) * a) TYPE minmax GRANULARITY 1",
        "CREATE INDEX i ON t ((SELECT 1)) TYPE minmax GRANULARITY 1",
        "CREATE INDEX i ON t ((1, 2)) TYPE minmax GRANULARITY 1",
        "CREATE INDEX i ON t (a, b) TYPE minmax GRANULARITY 1",
        "CREATE INDEX i ON t ON CLUSTER c ((a, b).1) TYPE minmax GRANULARITY 1",
        "CREATE INDEX i ON t ON CLUSTER c ((SELECT 1)) TYPE minmax GRANULARITY 1",
        "CREATE INDEX i ON t ON CLUSTER c ((1, 2)) TYPE minmax GRANULARITY 1",
        "CREATE HYPOTHETICAL INDEX i ON t ((a, b).1) TYPE minmax GRANULARITY 1",
    };

    for (const auto & query : queries)
    {
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        /// A clone must format identically to the original (this is what the distributed-DDL clone
        /// path relies on). The tree hash omits the flag, so compare the rendered text.
        ASTPtr cloned = ast->clone();
        EXPECT_EQ(ast->formatWithSecretsOneLine(), cloned->formatWithSecretsOneLine()) << "clone of: " << query;

        /// And the original must survive a format+reparse+format round trip, and the reparsed AST
        /// must be identical to the original. The AST-equality check is what catches the tuple
        /// literal `(1, 2)`: without the extra wrapper the string round-trips but the reparse
        /// rebuilds it as a `tuple(...)` function, so `executeQueryImpl`'s tree-hash comparison
        /// (which runs before the string comparison) still trips `Inconsistent AST formatting`.
        String formatted = ast->formatWithSecretsOneLine();
        ParserQuery reparse_parser(formatted.data() + formatted.size());
        ASTPtr reparsed = parseQuery(reparse_parser, formatted, "", 0, 0, 0);
        ASSERT_NE(nullptr, reparsed) << "reparse of: " << formatted;
        EXPECT_EQ(formatted, reparsed->formatWithSecretsOneLine()) << "roundtrip of: " << query;
        EXPECT_EQ(ast->getTreeHash(false), reparsed->getTreeHash(false)) << "AST roundtrip of: " << query;
    }
}

TEST_P(ParserTest, parseQuery)
{
    const auto & parser = std::get<0>(GetParam());
    const auto & [input_text, expected_ast] = std::get<1>(GetParam());

    ASSERT_NE(nullptr, parser);

    if (expected_ast)
    {
        if (std::string(expected_ast).starts_with("throws"))
        {
            EXPECT_THROW(parseQuery(*parser, input_text.data(), input_text.data() + input_text.size(), 0, 0, 0), DB::Exception); /// NOLINT(bugprone-suspicious-stringview-data-usage)
        }
        else
        {
            ASTPtr ast;
            ASSERT_NO_THROW(ast = parseQuery(*parser, input_text.data(), input_text.data() + input_text.size(), 0, 0, 0)); /// NOLINT(bugprone-suspicious-stringview-data-usage)
            if (std::string("CREATE USER or ALTER USER query") != parser->getName()
                    && std::string("ATTACH access entity query") != parser->getName())
            {
                ASTPtr ast_clone = ast->clone();
                {
                    String formatted_ast = ast_clone->formatWithSecretsMultiLine();
                    EXPECT_EQ(expected_ast, formatted_ast);
                }

                ASTPtr ast_clone2 = ast_clone->clone();
                /// Break `ast_clone2`, it should not affect `ast_clone` if `clone()` implemented properly.
                /// The children are modified in place, without copy-on-write:
                /// a child that is shared with `ast_clone` has to be noticed.
                for (const auto & child : ast_clone2->children)
                {
                    if (auto * identifier = dynamic_cast<ASTIdentifier *>(&child->assumeMutableRef()))
                        identifier->setShortName("new_name");
                }

                {
                    String formatted_ast = ast_clone->formatWithSecretsMultiLine();
                    EXPECT_EQ(expected_ast, formatted_ast);
                }
            }
            else
            {
                if (input_text.starts_with("ATTACH"))
                {
                    auto salt = (dynamic_cast<const ASTCreateUserQuery *>(ast.get())->authentication_methods.back())->getSalt().value_or("");
                    EXPECT_TRUE(re2::RE2::FullMatch(salt, expected_ast));
                }
                else
                {
                    String formatted_ast = ast->clone()->formatWithSecretsMultiLine();
                    EXPECT_TRUE(re2::RE2::FullMatch(formatted_ast, expected_ast));
                }
            }
        }
    }
    else
    {
        ASSERT_THROW(parseQuery(*parser, input_text.data(), input_text.data() + input_text.size(), 0, 0, 0), DB::Exception); /// NOLINT(bugprone-suspicious-stringview-data-usage)
    }
}

INSTANTIATE_TEST_SUITE_P(ParserOptimizeQuery, ParserTest,
    ::testing::Combine(
        ::testing::Values(std::make_shared<ParserOptimizeQuery>()),
        ::testing::ValuesIn(std::initializer_list<ParserTestCase>
        {
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY COLUMNS('a, b')",
                "OPTIMIZE TABLE table_name DEDUPLICATE BY COLUMNS('a, b')"
            },
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY COLUMNS('[a]')",
                "OPTIMIZE TABLE table_name DEDUPLICATE BY COLUMNS('[a]')"
            },
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY COLUMNS('[a]') EXCEPT b",
                "OPTIMIZE TABLE table_name DEDUPLICATE BY COLUMNS('[a]') EXCEPT b"
            },
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY COLUMNS('[a]') EXCEPT (a, b)",
                "OPTIMIZE TABLE table_name DEDUPLICATE BY COLUMNS('[a]') EXCEPT (a, b)"
            },
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY a, b, c",
                "OPTIMIZE TABLE table_name DEDUPLICATE BY a, b, c"
            },
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY *",
                "OPTIMIZE TABLE table_name DEDUPLICATE BY *"
            },
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY * EXCEPT a",
                "OPTIMIZE TABLE table_name DEDUPLICATE BY * EXCEPT a"
            },
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY * EXCEPT (a, b)",
                "OPTIMIZE TABLE table_name DEDUPLICATE BY * EXCEPT (a, b)"
            }
        }
)));

INSTANTIATE_TEST_SUITE_P(ParserOptimizeQuery_FAIL, ParserTest,
    ::testing::Combine(
        ::testing::Values(std::make_shared<ParserAlterCommand>(false)),
        ::testing::ValuesIn(std::initializer_list<ParserTestCase>
        {
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY",
            },
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY COLUMNS('[a]') APPLY(x)",
            },
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY COLUMNS('[a]') REPLACE(y)",
            },
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY * APPLY(x)",
            },
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY * REPLACE(y)",
            },
            {
                "OPTIMIZE TABLE table_name DEDUPLICATE BY db.a, db.b, db.c",
            }
        }
)));


INSTANTIATE_TEST_SUITE_P(ParserAlterCommand_MODIFY_COMMENT, ParserTest,
    ::testing::Combine(
        ::testing::Values(std::make_shared<ParserAlterCommand>(false)),
        ::testing::ValuesIn(std::initializer_list<ParserTestCase>
        {
            {
                // Empty comment value
                "MODIFY COMMENT ''",
                "(MODIFY COMMENT '')",
            },
            {
                // Non-empty comment value
                "MODIFY COMMENT 'some comment value'",
                "(MODIFY COMMENT 'some comment value')",
            }
        }
)));

INSTANTIATE_TEST_SUITE_P(ParserAlterCommand_MODIFY_COMMENT_WITH_PARENS, ParserTest,
    ::testing::Combine(
        ::testing::Values(std::make_shared<ParserAlterCommand>(true)),
        ::testing::ValuesIn(std::initializer_list<ParserTestCase>
        {
            {
                // Empty comment value
                "(MODIFY COMMENT '')",
                "(MODIFY COMMENT '')",
            },
            {
                // Non-empty comment value
                "(MODIFY COMMENT 'some comment value')",
                "(MODIFY COMMENT 'some comment value')",
            }
        }
)));


INSTANTIATE_TEST_SUITE_P(ParserCreateQuery_DICTIONARY_WITH_COMMENT, ParserTest,
    ::testing::Combine(
        ::testing::Values(std::make_shared<ParserCreateQuery>()),
        ::testing::ValuesIn(std::initializer_list<ParserTestCase>{
        {
            R"sql(CREATE DICTIONARY 2024_dictionary_with_comment
(
    id UInt64,
    value String
)
PRIMARY KEY id
SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() TABLE 'source_table'))
LAYOUT(FLAT())
LIFETIME(MIN 0 MAX 1000)
COMMENT 'Test dictionary with comment';
)sql",
        R"sql(CREATE DICTIONARY `2024_dictionary_with_comment`
(
    `id` UInt64,
    `value` String
)
PRIMARY KEY id
SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() TABLE 'source_table'))
LIFETIME(MIN 0 MAX 1000)
LAYOUT(FLAT())
COMMENT 'Test dictionary with comment')sql"
    }}
)));

INSTANTIATE_TEST_SUITE_P(ParserCreateDatabaseQuery, ParserTest,
    ::testing::Combine(
        ::testing::Values(std::make_shared<ParserCreateQuery>()),
        ::testing::ValuesIn(std::initializer_list<ParserTestCase>{
        {
            "CREATE DATABASE db ENGINE=Foo TABLE OVERRIDE `tbl` (), TABLE OVERRIDE a (COLUMNS (_created DateTime MATERIALIZED now())), TABLE OVERRIDE b (PARTITION BY rand())",
            "CREATE DATABASE db\nENGINE = Foo\nTABLE OVERRIDE tbl\n(\n\n),\nTABLE OVERRIDE a\n(\n    COLUMNS\n    (\n        `_created` DateTime MATERIALIZED now()\n    )\n),\nTABLE OVERRIDE b\n(\n    PARTITION BY rand()\n)"
        },
        {
            "CREATE DATABASE db TABLE OVERRIDE tbl (COLUMNS (INDEX foo foo TYPE minmax GRANULARITY 1) PARTITION BY if(_staged = 1, 'staging', toYYYYMM(created)))",
            "CREATE DATABASE db\nTABLE OVERRIDE tbl\n(\n    COLUMNS\n    (\n        INDEX foo foo TYPE minmax GRANULARITY 1\n    )\n    PARTITION BY if(_staged = 1, 'staging', toYYYYMM(created))\n)"
        },
        {
            "CREATE DATABASE db TABLE OVERRIDE t1 (TTL inserted + INTERVAL 1 MONTH DELETE), TABLE OVERRIDE t2 (TTL `inserted` + INTERVAL 2 MONTH DELETE)",
            "CREATE DATABASE db\nTABLE OVERRIDE t1\n(\n    TTL inserted + toIntervalMonth(1)\n),\nTABLE OVERRIDE t2\n(\n    TTL inserted + toIntervalMonth(2)\n)"
        },
        {
            "CREATE DATABASE db TABLE OVERRIDE tbl (PARTITION BY toYYYYMM(created) COLUMNS (created DateTime CODEC(Delta)))",
            "CREATE DATABASE db\nTABLE OVERRIDE tbl\n(\n    COLUMNS\n    (\n        `created` DateTime CODEC(Delta)\n    )\n    PARTITION BY toYYYYMM(created)\n)"
        },
        {
            "CREATE DATABASE db ENGINE = Foo() SETTINGS a = 1",
            "CREATE DATABASE db\nENGINE = Foo\nSETTINGS a = 1"
        },
        {
            "CREATE DATABASE db ENGINE = Foo() SETTINGS a = 1, b = 2",
            "CREATE DATABASE db\nENGINE = Foo\nSETTINGS a = 1, b = 2"
        },
        {
            "CREATE DATABASE db ENGINE = Foo() SETTINGS a = 1, b = 2 TABLE OVERRIDE a (ORDER BY (id, version))",
            "CREATE DATABASE db\nENGINE = Foo\nSETTINGS a = 1, b = 2\nTABLE OVERRIDE a\n(\n    ORDER BY (id, version)\n)"
        },
        {
            "CREATE DATABASE db ENGINE = Foo() SETTINGS a = 1, b = 2 COMMENT 'db comment' TABLE OVERRIDE a (ORDER BY (id, version))",
            "CREATE DATABASE db\nENGINE = Foo\nSETTINGS a = 1, b = 2\nTABLE OVERRIDE a\n(\n    ORDER BY (id, version)\n)\nCOMMENT 'db comment'"
        }
})));

INSTANTIATE_TEST_SUITE_P(ParserCreateTableQuery_SQL_SECURITY, ParserTest,
    ::testing::Combine(
        ::testing::Values(std::make_shared<ParserCreateQuery>()),
        ::testing::ValuesIn(std::initializer_list<ParserTestCase>{
        {
            "CREATE TABLE t (x UInt8) ENGINE = Memory SQL SECURITY INVOKER",
            "CREATE TABLE t\n(\n    `x` UInt8\n)\nENGINE = Memory\nSQL SECURITY INVOKER"
        },
        {
            "CREATE TABLE t (x UInt8) ENGINE = Memory SQL SECURITY NONE",
            "CREATE TABLE t\n(\n    `x` UInt8\n)\nENGINE = Memory\nSQL SECURITY NONE"
        },
        {
            "CREATE TABLE t (x UInt8) ENGINE = Memory DEFINER = alice SQL SECURITY DEFINER",
            "CREATE TABLE t\n(\n    `x` UInt8\n)\nENGINE = Memory\nDEFINER = alice SQL SECURITY DEFINER"
        },
        {
            "CREATE TABLE t (x UInt8) ENGINE = Memory DEFINER = CURRENT_USER",
            "CREATE TABLE t\n(\n    `x` UInt8\n)\nENGINE = Memory\nDEFINER = CURRENT_USER SQL SECURITY DEFINER"
        },
        {
            "CREATE TABLE t (x UInt8) ENGINE = Memory SQL SECURITY DEFINER",
            "CREATE TABLE t\n(\n    `x` UInt8\n)\nENGINE = Memory\nDEFINER = CURRENT_USER SQL SECURITY DEFINER"
        },
        {
            "CREATE TABLE db.t ON CLUSTER c (x UInt8) ENGINE = MergeTree ORDER BY x SQL SECURITY INVOKER",
            "CREATE TABLE db.t ON CLUSTER c\n(\n    `x` UInt8\n)\nENGINE = MergeTree\nORDER BY x\nSQL SECURITY INVOKER"
        },
        {
            "ATTACH TABLE t UUID '123e4567-e89b-12d3-a456-426614174000' (x UInt8) ENGINE = Memory SQL SECURITY INVOKER",
            "ATTACH TABLE t UUID '123e4567-e89b-12d3-a456-426614174000'\n(\n    `x` UInt8\n)\nENGINE = Memory\nSQL SECURITY INVOKER"
        },
        {
            "CREATE TABLE t\n(\n    `x` UInt8\n)\nENGINE = Memory\nDEFINER = alice SQL SECURITY DEFINER",
            "CREATE TABLE t\n(\n    `x` UInt8\n)\nENGINE = Memory\nDEFINER = alice SQL SECURITY DEFINER"
        }
})));

INSTANTIATE_TEST_SUITE_P(ParserCreateUserQuery, ParserTest,
    ::testing::Combine(
        ::testing::Values(std::make_shared<ParserCreateUserQuery>()),
        ::testing::ValuesIn(std::initializer_list<ParserTestCase>{
        {
            "CREATE USER user1 IDENTIFIED WITH sha256_password BY 'qwe123'",
            "CREATE USER user1 IDENTIFIED WITH sha256_password BY 'qwe123'"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH scram_sha256_password BY 'qwe123'",
            "CREATE USER user1 IDENTIFIED WITH scram_sha256_password BY 'qwe123'"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH no_password",
            "CREATE USER user1 IDENTIFIED WITH no_password"
        },
        {
            "CREATE USER user1",
            "CREATE USER user1"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'abc123', plaintext_password BY 'def123', sha256_password BY 'ghi123'",
            "CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'abc123', plaintext_password BY 'def123', sha256_password BY 'ghi123'"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH sha256_hash BY '7A37B85C8918EAC19A9089C0FA5A2AB4DCE3F90528DCDEEC108B23DDF3607B99' SALT 'salt'",
            "CREATE USER user1 IDENTIFIED WITH sha256_hash BY '7A37B85C8918EAC19A9089C0FA5A2AB4DCE3F90528DCDEEC108B23DDF3607B99' SALT 'salt'"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH scram_sha256_hash BY '04e7a70338d7af7bb6142fe7e19fef46d9b605f3e78b932a60e8200ef9154976' SALT ''",
            "CREATE USER user1 IDENTIFIED WITH scram_sha256_hash BY '04e7a70338d7af7bb6142fe7e19fef46d9b605f3e78b932a60e8200ef9154976' SALT ''"
        },
        {
            "ALTER USER user1 IDENTIFIED WITH sha256_password BY 'qwe123'",
            "ALTER USER user1 IDENTIFIED WITH sha256_password BY 'qwe123'"
        },
        {
            "ALTER USER user1 IDENTIFIED WITH plaintext_password BY 'abc123', plaintext_password BY 'def123', sha256_password BY 'ghi123'",
            "ALTER USER user1 IDENTIFIED WITH plaintext_password BY 'abc123', plaintext_password BY 'def123', sha256_password BY 'ghi123'"
        },
        {
            "ALTER USER user1 IDENTIFIED WITH sha256_hash BY '7A37B85C8918EAC19A9089C0FA5A2AB4DCE3F90528DCDEEC108B23DDF3607B99' SALT 'salt'",
            "ALTER USER user1 IDENTIFIED WITH sha256_hash BY '7A37B85C8918EAC19A9089C0FA5A2AB4DCE3F90528DCDEEC108B23DDF3607B99' SALT 'salt'"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH sha256_password BY 'qwe123' SALT 'EFFD7F6B03B3EA68B8F86C1E91614DD50E42EB31EF7160524916444D58B5E264'",
            "throws Syntax error"
        },
        {
            "ALTER USER user1 IDENTIFIED WITH plaintext_password BY 'abc123' IDENTIFIED WITH plaintext_password BY 'def123'",
            "throws Only one identified with is permitted"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'qwe123' GRANTS (SELECT ON db.tbl)",
            R"(CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'qwe123' GRANTS \(SELECT ON db\.tbl\))"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'qwe123' VALID UNTIL '2077-01-01' GRANTS (SELECT(id) ON db.tbl, INSERT ON *.*)",
            R"(CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'qwe123' VALID UNTIL '2077\-01\-01' GRANTS \(SELECT\(id\) ON db\.tbl, INSERT ON \*\.\*\))"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'abc123' GRANTS (SELECT ON db.*), plaintext_password BY 'def123'",
            R"(CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'abc123' GRANTS \(SELECT ON db\.\*\), plaintext_password BY 'def123')"
        },
        {
            "ALTER USER user1 ADD IDENTIFIED WITH plaintext_password BY 'abc123' GRANTS (SELECT ON db.tbl)",
            R"(ALTER USER user1 ADD IDENTIFIED WITH plaintext_password BY 'abc123' GRANTS \(SELECT ON db\.tbl\))"
        },
        {
            "CREATE USER user1 NOT IDENTIFIED GRANTS (SELECT ON db.tbl)",
            R"(CREATE USER user1 IDENTIFIED WITH no_password GRANTS \(SELECT ON db\.tbl\))"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'qwe123' GRANTS ()",
            "throws Syntax error"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'qwe123' GRANTS SELECT ON db.table",
            "throws Syntax error"
        },
        {
            /// An explicit no-privileges clause is preserved (it makes a deny-all token) and does not
            /// collapse to an unparseable `GRANTS ()`.
            "CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'qwe123' GRANTS (USAGE ON *.*)",
            R"(CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'qwe123' GRANTS \(USAGE ON \*\.\*\))"
        },
        {
            "CREATE USER user1 VALID UNTIL '2025-01-01'",
            "CREATE USER user1 VALID UNTIL '2025-01-01'"
        },
        {
            /// The `GRANTS` clause of an authentication method is parsed after its deadline clause, and the
            /// `VALID FOR` interval is parsed as a general expression - which must not swallow the `GRANTS`
            /// keyword and its parenthesized list as a function call.
            "CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'qwe123' VALID FOR INTERVAL 1 DAY GRANTS (SELECT ON db.tbl)",
            R"(CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'qwe123' VALID FOR toIntervalDay\(1\) GRANTS \(SELECT ON db\.tbl\))"
        },
        {
            /// The expected output is matched as a regular expression, so the parentheses and the
            /// plus sign of the interval functions are escaped below.
            "CREATE USER user1 VALID FOR INTERVAL 1 DAY",
            "CREATE USER user1 VALID FOR toIntervalDay\\(1\\)"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'abc123' VALID FOR INTERVAL 3 MONTH",
            "CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'abc123' VALID FOR toIntervalMonth\\(3\\)"
        },
        {
            "ALTER USER user1 VALID FOR INTERVAL 1 DAY + INTERVAL 12 HOUR",
            "ALTER USER user1 VALID FOR toIntervalDay\\(1\\) \\+ toIntervalHour\\(12\\)"
        },
        {
            /// The global (user-level) clause must be formatted before the IDENTIFIED list: the parser
            /// treats VALID UNTIL/VALID FOR as global only while no authentication method has been parsed
            /// yet, so a clause printed after the list would re-parse as belonging to the last method.
            /// The round-trip matters for the query text sent to the replicas of an ON CLUSTER DDL query.
            "CREATE USER user1 VALID UNTIL '2025-01-01' IDENTIFIED WITH plaintext_password BY 'abc123', plaintext_password BY 'def123'",
            "CREATE USER user1 VALID UNTIL '2025-01-01' IDENTIFIED WITH plaintext_password BY 'abc123', plaintext_password BY 'def123'"
        },
        {
            "CREATE USER user1 VALID FOR INTERVAL 1 DAY IDENTIFIED WITH plaintext_password BY 'abc123', plaintext_password BY 'def123'",
            "CREATE USER user1 VALID FOR toIntervalDay\\(1\\) IDENTIFIED WITH plaintext_password BY 'abc123', plaintext_password BY 'def123'"
        },
        {
            "ALTER USER user1 VALID UNTIL '2025-01-01' ADD IDENTIFIED WITH plaintext_password BY 'abc123'",
            "ALTER USER user1 VALID UNTIL '2025-01-01' ADD IDENTIFIED WITH plaintext_password BY 'abc123'"
        },
        {
            /// `IN` is a normal operator in expression parsing, so a trailing access-storage clause
            /// after `VALID FOR` would be greedily consumed as part of the interval expression;
            /// the parser must instead hand it back to the access-storage clause of the query.
            "CREATE USER user1 VALID FOR INTERVAL 1 DAY IN some_storage",
            "CREATE USER user1 IN some_storage VALID FOR toIntervalDay\\(1\\)"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'abc123' VALID FOR INTERVAL 3 MONTH IN some_storage",
            "CREATE USER user1 IN some_storage IDENTIFIED WITH plaintext_password BY 'abc123' VALID FOR toIntervalMonth\\(3\\)"
        },
        {
            "ALTER USER user1 VALID FOR INTERVAL 1 DAY + INTERVAL 12 HOUR IN some_storage",
            "ALTER USER user1 IN some_storage VALID FOR toIntervalDay\\(1\\) \\+ toIntervalHour\\(12\\)"
        },
        {
            /// An access storage name can also be written as a string literal.
            "CREATE USER user1 VALID FOR INTERVAL 1 DAY IN 'some_storage'",
            "CREATE USER user1 IN some_storage VALID FOR toIntervalDay\\(1\\)"
        },
        {
            "CREATE USER user1 IDENTIFIED WITH plaintext_password BY 'abc123' VALID FOR INTERVAL 3 MONTH IN 'some_storage'",
            "CREATE USER user1 IN some_storage IDENTIFIED WITH plaintext_password BY 'abc123' VALID FOR toIntervalMonth\\(3\\)"
        },
        {
            "ALTER USER user1 VALID FOR INTERVAL 1 DAY + INTERVAL 12 HOUR IN 'some_storage'",
            "ALTER USER user1 IN some_storage VALID FOR toIntervalDay\\(1\\) \\+ toIntervalHour\\(12\\)"
        },
        {
            /// A compound identifier cannot be an access storage name, so it stays part of the
            /// interval expression (and is rejected by the interval type check at execution time).
            "CREATE USER user1 VALID FOR INTERVAL 1 DAY IN db.tbl",
            "CREATE USER user1 VALID FOR toIntervalDay\\(1\\) IN \\(db.tbl\\)"
        },
        {
            /// The same holds for a literal that is not a string: it cannot name an access storage.
            "CREATE USER user1 VALID FOR INTERVAL 1 DAY IN 123",
            "CREATE USER user1 VALID FOR toIntervalDay\\(1\\) IN \\(123\\)"
        }
})));

INSTANTIATE_TEST_SUITE_P(ParserAttachUserQuery, ParserTest,
    ::testing::Combine(
        ::testing::Values(std::make_shared<ParserAttachAccessEntity>()),
        ::testing::ValuesIn(std::initializer_list<ParserTestCase>{
        {
            "ATTACH USER user1 IDENTIFIED WITH sha256_hash BY '2CC4880302693485717D34E06046594CFDFE425E3F04AA5A094C4AABAB3CB0BF' SALT 'EFFD7F6B03B3EA68B8F86C1E91614DD50E42EB31EF7160524916444D58B5E264';",
            "^[A-Za-z0-9]{64}$"
        },
        {
            "ATTACH USER user1 IDENTIFIED WITH sha256_hash BY '2CC4880302693485717D34E06046594CFDFE425E3F04AA5A094C4AABAB3CB0BF'",  //for users created in older releases that sha256_password has no salt
            "^$"
        },
        {
            /// `VALID FOR` is a shorthand resolved at query execution time; it must never appear in the
            /// on-disk (attach) form, so `deserializeAccessEntity` should reject a hand-written definition.
            "ATTACH USER user1 VALID FOR INTERVAL 1 DAY",
            "throws VALID FOR is not allowed in ATTACH USER queries"
        },
        {
            "ATTACH USER user1 IDENTIFIED WITH plaintext_password BY 'x' VALID FOR INTERVAL 1 DAY",
            "throws VALID FOR is not allowed in ATTACH USER queries"
        }
})));

// ATTACH MASKING POLICY (used when RESTORE-ing a backup) must parse without an UPDATE clause,
// unlike CREATE / ALTER. See ParserCreateMaskingPolicy::parseImpl.
INSTANTIATE_TEST_SUITE_P(ParserAttachMaskingPolicyQuery, ParserTest,
    ::testing::Combine(
        ::testing::Values([] { auto parser = std::make_shared<ParserCreateMaskingPolicy>(); parser->useAttachMode(); return parser; }()),
        ::testing::ValuesIn(std::initializer_list<ParserTestCase>{
        {
            "ATTACH MASKING POLICY p ON db.t TO ALL",
            "ATTACH MASKING POLICY p ON db.t TO ALL"
        },
        {
            /// A missing `TO` means `ALL`, so an empty set must keep `TO NONE`.
            "ATTACH MASKING POLICY p ON db.t TO NONE",
            "ATTACH MASKING POLICY p ON db.t TO NONE"
        },
        {
            /// CREATE and ALTER reject a top-level alias in WHERE, but a stored policy must still load.
            "ATTACH MASKING POLICY p ON db.t WHERE ((SELECT 1) AS a) TO ALL",
            "ATTACH MASKING POLICY p ON db.t WHERE ((\n    SELECT 1\n) AS a) TO ALL"
        }
})));

// In CREATE / ALTER mode the UPDATE clause is still mandatory, so omitting it must fail to parse.
INSTANTIATE_TEST_SUITE_P(ParserCreateMaskingPolicyQuery, ParserTest,
    ::testing::Combine(
        ::testing::Values(std::make_shared<ParserCreateMaskingPolicy>()),
        ::testing::ValuesIn(std::initializer_list<ParserTestCase>{
        {
            "CREATE MASKING POLICY p ON db.t UPDATE email = '***' TO ALL",
            "CREATE MASKING POLICY p ON db.t UPDATE email = '***' TO ALL"
        },
        {
            "CREATE MASKING POLICY p ON db.t UPDATE email = '***' TO NONE",
            "CREATE MASKING POLICY p ON db.t UPDATE email = '***' TO NONE"
        },
        {
            "CREATE MASKING POLICY p ON db.t UPDATE email = '***'",
            "CREATE MASKING POLICY p ON db.t UPDATE email = '***' TO ALL"
        },
        {
            "CREATE MASKING POLICY p ON db.t TO ALL",
            nullptr  // missing UPDATE clause
        },
        {
            "ATTACH MASKING POLICY p ON db.t UPDATE email = '***' TO ALL",
            nullptr  // only the loader of the access entities parses ATTACH
        },
        {
            "CREATE MASKING POLICY p ON db.t UPDATE email = '***' WHERE ((SELECT 1) AS a) TO ALL",
            nullptr  // a top-level alias in WHERE
        },
        {
            "CREATE MASKING POLICY p ON db.t UPDATE email = '***' TO ALL PRIORITY 5",
            "CREATE MASKING POLICY p ON db.t UPDATE email = '***' TO ALL PRIORITY 5"
        },
        {
            "CREATE MASKING POLICY p ON db.t UPDATE email = '***' TO ALL PRIORITY 0",
            "CREATE MASKING POLICY p ON db.t UPDATE email = '***' TO ALL PRIORITY 0"
        },
        {
            /// An explicit `PRIORITY 0` must be kept, so it can be told apart from omitting the clause.
            "ALTER MASKING POLICY p ON db.t PRIORITY 0",
            "ALTER MASKING POLICY p ON db.t PRIORITY 0"
        },
        {
            "ALTER MASKING POLICY p ON db.t PRIORITY 5",
            "ALTER MASKING POLICY p ON db.t PRIORITY 5"
        },
        {
            "ALTER MASKING POLICY p ON db.t",
            "ALTER MASKING POLICY p ON db.t"
        }
})));

INSTANTIATE_TEST_SUITE_P(ParserRenameQuery, ParserTest,
    ::testing::Combine(
        ::testing::Values(std::make_shared<ParserRenameQuery>()),
        ::testing::ValuesIn(std::initializer_list<ParserTestCase>{
        {
            "RENAME TABLE eligible_test TO eligible_test2",
            "RENAME TABLE eligible_test TO eligible_test2"
        },
        {
            "RENAME DATABASE db1 TO db2",
            "RENAME DATABASE db1 TO db2"
        },
        {
            "RENAME DATABASE IF EXISTS db1 TO db2",
            "RENAME DATABASE IF EXISTS db1 TO db2"
        }
})));

#ifdef DEBUG_OR_SANITIZER_BUILD
/// Regression test for the UBSan "member call on null pointer of type DB::IAST" at
/// ASTRenameQuery::formatQueryImpl (RENAME DATABASE branch). A RENAME DATABASE node always
/// carries both database identifiers when produced by the parser, but a directly-constructed
/// or fuzzer-mutated AST can leave from.database / to.database null. Formatting such a node
/// must trip the chassert guarding the invariant, not dereference null.
///
/// The round-trip cases above cannot catch this: they only exercise the parse -> format path
/// and pass even if the chassert is removed. Each death test matches the specific chassert
/// message, so removing the guard (which would leave a raw null dereference with a different
/// death signature) makes the test fail -- giving the fix real regression coverage.
static ASTPtr makeRenameDatabaseAST(bool from_null, bool to_null)
{
    ASTRenameQuery::Element element;
    element.from.database = from_null ? nullptr : make_intrusive<ASTIdentifier>("db1");
    element.to.database = to_null ? nullptr : make_intrusive<ASTIdentifier>("db2");
    auto query = make_intrusive<ASTRenameQuery>(ASTRenameQuery::Elements{std::move(element)});
    query->database = true;
    return query;
}

TEST(ParserRenameQueryDeathTest, FormatNullFromDatabaseAborts)
{
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    ASTPtr ast = makeRenameDatabaseAST(/*from_null=*/true, /*to_null=*/false);
    EXPECT_DEATH(ast->formatWithSecretsOneLine(), "elements.at\\(0\\).from.database");
}

TEST(ParserRenameQueryDeathTest, FormatNullToDatabaseAborts)
{
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    ASTPtr ast = makeRenameDatabaseAST(/*from_null=*/false, /*to_null=*/true);
    EXPECT_DEATH(ast->formatWithSecretsOneLine(), "elements.at\\(0\\).to.database");
}
#endif

#if USE_PRQL
static constexpr size_t kDummyMaxQuerySize = 256 * 1024;
static constexpr size_t kDummyMaxParserDepth = 256;
static constexpr size_t kDummyMaxParserBacktracks = 1000000;

INSTANTIATE_TEST_SUITE_P(
    ParserPRQL,
    ParserTest,
    ::testing::Combine(
        ::testing::Values(std::make_shared<ParserPRQLQuery>(kDummyMaxQuerySize, kDummyMaxParserDepth, kDummyMaxParserBacktracks)),
        ::testing::ValuesIn(std::initializer_list<ParserTestCase>{
            {
                "from albums\ngroup {author_id} (\n  aggregate {first_published = min published}\n)\njoin a=author side:left (==author_id)\njoin p=purchases side:right (==author_id)\ngroup {a.id, p.purchase_id} (\n  aggregate {avg_sell = min first_published}\n)",
                "WITH\n    table_0 AS\n    (\n        SELECT\n            MIN(published) AS _expr_0,\n            author_id\n        FROM albums\n        GROUP BY author_id\n    )\nSELECT\n    a.id,\n    p.purchase_id,\n    MIN(table_0._expr_0) AS avg_sell\nFROM table_0\nLEFT JOIN author AS a ON table_0.author_id = a.author_id\nRIGHT JOIN purchases AS p ON table_0.author_id = p.author_id\nGROUP BY\n    a.id,\n    p.purchase_id",
            },
            {
                "from matches\nfilter start_date > @2023-05-30                 # Some comment here\nderive {\n  some_derived_value_1 = a + (b ?? 0),          # And there\n  some_derived_value_2 = c + some_derived_value\n}\nfilter some_derived_value_2 > 0\ngroup {country, city} (\n  aggregate {\n    average some_derived_value_2,\n    aggr = max some_derived_value_2\n  }\n)\nderive place = f\"{city} in {country}\"\nderive country_code = s\"LEFT(country, 2)\"\nsort {aggr, -country}\ntake 1..20",
                "WITH\n    table_0 AS\n    (\n        SELECT\n            country,\n            city,\n            AVG(c + some_derived_value) AS _expr_0,\n            MAX(c + some_derived_value) AS aggr\n        FROM matches\n        WHERE (start_date > toDate('2023-05-30')) AND ((c + some_derived_value) > 0)\n        GROUP BY\n            country,\n            city\n    )\nSELECT\n    country,\n    city,\n    _expr_0,\n    aggr,\n    CONCAT(city, ' in ', country) AS place,\n    LEFT(country, 2) AS country_code\nFROM table_0\nORDER BY\n    aggr ASC,\n    country DESC\nLIMIT 20",
            },
        })));
#endif

namespace
{

/// Walk the AST and fail if any node still owns an empty SETTINGS clause. Such a node serializes to a
/// bare `SETTINGS` keyword (ASTSelectQuery / ASTInsertQuery / ASTQueryWithOutput formatters all print
/// `SETTINGS ` whenever the node pointer is set), which throws on re-parse.
bool hasEmptySettingsNode(const ASTPtr & ast)
{
    std::vector<const IAST *> nodes{ast.get()};
    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();
        if (const auto * set_query = node->as<ASTSetQuery>())
            if (set_query->changes.empty() && set_query->default_settings.empty() && set_query->query_parameters.empty())
                return true;
        for (const auto & child : node->children)
            if (child)
                nodes.push_back(child.get());
    }
    return false;
}

/// True if any SETTINGS node still references `name`, either as `name = value` (in `changes`) or as
/// `name = DEFAULT` (in `default_settings`). A surviving `default_settings` entry is what re-parsing
/// the query would feed to InterpreterSetQuery::resetSettingsToDefaultValue, undoing a fuzz-context cap.
bool settingNamePresent(const ASTPtr & ast, std::string_view name)
{
    std::vector<const IAST *> nodes{ast.get()};
    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();
        if (const auto * set_query = node->as<ASTSetQuery>())
        {
            if (set_query->changes.tryGet(name))
                return true;
            for (const auto & default_name : set_query->default_settings)
                if (default_name == name)
                    return true;
        }
        for (const auto & child : node->children)
            if (child)
                nodes.push_back(child.get());
    }
    return false;
}

/// Count how many times `name` appears across `changes` and `default_settings` in every SETTINGS node.
/// ParserSetQuery appends one entry per occurrence (no de-duplication), so a repeated override yields a
/// count > 1; the strip transform must bring it to 0, erasing every copy rather than just the first.
size_t countSettingOccurrences(const ASTPtr & ast, std::string_view name)
{
    size_t count = 0;
    std::vector<const IAST *> nodes{ast.get()};
    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();
        if (const auto * set_query = node->as<ASTSetQuery>())
        {
            for (const auto & change : set_query->changes)
                if (change.name == name)
                    ++count;
            for (const auto & default_name : set_query->default_settings)
                if (default_name == name)
                    ++count;
        }
        for (const auto & child : node->children)
            if (child)
                nodes.push_back(child.get());
    }
    return count;
}

}

/// The server-side AST fuzzer strips its safety-limit settings from a fuzzed query so they cannot be
/// overridden. Before this was fixed, stripping the only settings in a clause left an empty SETTINGS
/// node attached to its owner, which re-serialized to a bare `SETTINGS` keyword; re-parsing that
/// threw, so the fuzzer silently skipped the query instead of running it under the caps. The transform
/// must instead prune the empty node, leaving a query that still parses and executes.
/// See `removeSettingsFromQuery` and `executeASTFuzzerQueries`.
TEST(RemoveSettingsFromQuery, PrunesEmptySettingsAndKeepsQueryParseable)
{
    static constexpr std::string_view safety_settings[] = {
        "max_rows_to_read",
        "read_overflow_mode",
        "max_execution_time",
        "max_memory_usage",
        "max_result_rows",
        "max_result_bytes",
    };

    /// Each query carries ONLY the safety settings (in every SETTINGS clause), so stripping empties
    /// the clause and the owner must be pruned. Covers the owners that re-apply query settings in
    /// InterpreterSetQuery::applySettingsFromQuery: ASTSelectQuery, ASTSelectWithUnionQuery /
    /// ASTQueryWithOutput, ASTInsertQuery, ASTExplainQuery, and a subquery clause.
    const std::vector<String> override_only_queries = {
        "SELECT sum(number) FROM numbers(100) SETTINGS max_rows_to_read = 0, read_overflow_mode = 'throw'",
        "SELECT 1 UNION ALL SELECT 2 SETTINGS max_rows_to_read = 0, max_execution_time = 0",
        "INSERT INTO t SELECT number FROM numbers(100) SETTINGS max_rows_to_read = 0, read_overflow_mode = 'throw'",
        "EXPLAIN SELECT number FROM numbers(100) SETTINGS max_rows_to_read = 0",
        "SELECT * FROM (SELECT number FROM numbers(100) SETTINGS max_rows_to_read = 0) SETTINGS max_execution_time = 0",
    };

    for (const auto & query : override_only_queries)
    {
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        removeSettingsFromQuery(IAST::mutateInPlace(ast), safety_settings);

        /// No owner may keep an empty SETTINGS node.
        EXPECT_FALSE(hasEmptySettingsNode(ast)) << "empty SETTINGS left for: " << query;

        /// The serialized query must re-parse (this is exactly what failed before the fix: a bare
        /// `SETTINGS` threw, so the fuzzer skipped the query instead of running it under the caps).
        String formatted = ast->formatWithSecretsOneLine();
        ParserQuery reparser(formatted.data() + formatted.size());
        ASTPtr reparsed = parseQuery(reparser, formatted, "", 0, 0, 0);
        EXPECT_NE(nullptr, reparsed) << "did not re-parse: " << formatted;
    }

    /// A clause that also holds a non-safety setting must keep that setting (and the SETTINGS clause).
    {
        const String query = "SELECT 1 SETTINGS max_rows_to_read = 0, max_threads = 4";
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        removeSettingsFromQuery(IAST::mutateInPlace(ast), safety_settings);

        EXPECT_FALSE(hasEmptySettingsNode(ast)) << "query: " << query;
        const String formatted = ast->formatWithSecretsOneLine();
        EXPECT_NE(String::npos, formatted.find("max_threads")) << "dropped a non-safety setting: " << formatted;
        EXPECT_EQ(String::npos, formatted.find("max_rows_to_read")) << "kept a safety setting: " << formatted;
    }
}

/// `SETTINGS max_rows_to_read = DEFAULT` parks the name in ASTSetQuery::default_settings, not in
/// `changes`. On re-parse InterpreterSetQuery::executeForCurrentContext calls
/// resetSettingsToDefaultValue(default_settings), which would reset the fuzz-context cap back to its
/// unbounded default. The transform must strip the names from `default_settings` too, so a fuzzed
/// `= DEFAULT` cannot re-open the read cap.
TEST(RemoveSettingsFromQuery, StripsResetToDefaultOverrides)
{
    static constexpr std::string_view safety_settings[] = {
        "max_rows_to_read",
        "read_overflow_mode",
        "max_execution_time",
        "max_memory_usage",
        "max_result_rows",
        "max_result_bytes",
    };

    /// Every safety setting appears as `= DEFAULT`; some clauses also carry a `= value` form and a
    /// non-safety setting. Covers SELECT, SELECT-UNION (ASTQueryWithOutput), INSERT and a subquery.
    const std::vector<String> queries = {
        "SELECT sum(number) FROM numbers(100) SETTINGS max_rows_to_read = DEFAULT, read_overflow_mode = DEFAULT",
        "SELECT 1 UNION ALL SELECT 2 SETTINGS max_rows_to_read = DEFAULT, max_execution_time = DEFAULT",
        "INSERT INTO t SELECT number FROM numbers(100) SETTINGS max_rows_to_read = DEFAULT, read_overflow_mode = 'throw'",
        "SELECT number FROM numbers(100) SETTINGS max_rows_to_read = DEFAULT, max_threads = 4",
    };

    for (const auto & query : queries)
    {
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        /// Sanity: a safety setting really is parked in default_settings before the strip.
        ASSERT_TRUE(settingNamePresent(ast, "max_rows_to_read")) << "setup: " << query;

        removeSettingsFromQuery(IAST::mutateInPlace(ast), safety_settings);

        /// No safety setting may survive, in either list, in any clause.
        for (const auto & name : safety_settings)
            EXPECT_FALSE(settingNamePresent(ast, name))
                << "safety setting '" << name << "' survived for: " << query;

        EXPECT_FALSE(hasEmptySettingsNode(ast)) << "empty SETTINGS left for: " << query;

        /// The serialized query still re-parses (no bare `SETTINGS`, no stray `= DEFAULT`).
        const String formatted = ast->formatWithSecretsOneLine();
        EXPECT_EQ(String::npos, formatted.find("DEFAULT")) << "kept a `= DEFAULT` override: " << formatted;
        ParserQuery reparser(formatted.data() + formatted.size());
        ASTPtr reparsed = parseQuery(reparser, formatted, "", 0, 0, 0);
        EXPECT_NE(nullptr, reparsed) << "did not re-parse: " << formatted;
    }

    /// A non-safety `= DEFAULT` must be preserved (we only strip the named caps).
    {
        const String query = "SELECT 1 SETTINGS max_rows_to_read = DEFAULT, max_threads = DEFAULT";
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        removeSettingsFromQuery(IAST::mutateInPlace(ast), safety_settings);

        EXPECT_TRUE(settingNamePresent(ast, "max_threads")) << "dropped a non-safety `= DEFAULT`";
        EXPECT_FALSE(settingNamePresent(ast, "max_rows_to_read")) << "kept a safety `= DEFAULT`";
        EXPECT_FALSE(hasEmptySettingsNode(ast)) << "query: " << query;
    }
}

/// ParserSetQuery appends a SettingChange for every occurrence, so a SETTINGS clause may repeat a
/// safety setting. The strip transform must erase *all* copies: if it removed only the first, the
/// surviving duplicate would re-apply the override (`max_rows_to_read = 0`) on top of the pinned
/// fuzz context in executeQueryImpl after re-parse, re-opening the unbounded read.
TEST(RemoveSettingsFromQuery, StripsRepeatedOverrides)
{
    static constexpr std::string_view safety_settings[] = {
        "max_rows_to_read",
        "read_overflow_mode",
        "max_execution_time",
        "max_memory_usage",
        "max_result_rows",
        "max_result_bytes",
    };

    /// Each clause repeats a safety setting (direct `= value`, `= DEFAULT`, or a mix). Covers SELECT,
    /// SELECT-UNION (ASTQueryWithOutput), INSERT and a subquery.
    const std::vector<String> queries = {
        "SELECT sum(number) FROM numbers(100) "
        "SETTINGS max_rows_to_read = 0, max_rows_to_read = 0, read_overflow_mode = 'throw'",
        "SELECT 1 UNION ALL SELECT 2 "
        "SETTINGS max_rows_to_read = 0, max_execution_time = 0, max_rows_to_read = DEFAULT",
        "INSERT INTO t SELECT number FROM numbers(100) "
        "SETTINGS read_overflow_mode = 'throw', max_rows_to_read = 0, read_overflow_mode = DEFAULT",
        "SELECT * FROM (SELECT number FROM numbers(100) "
        "SETTINGS max_rows_to_read = 0, max_rows_to_read = DEFAULT) SETTINGS max_execution_time = 0",
    };

    for (const auto & query : queries)
    {
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        /// Sanity: the duplicate really is parsed as two separate entries before the strip.
        ASSERT_GT(countSettingOccurrences(ast, "max_rows_to_read"), 1u) << "setup: " << query;

        removeSettingsFromQuery(IAST::mutateInPlace(ast), safety_settings);

        /// Every copy of every safety setting must be gone, in either list, in any clause.
        for (const auto & name : safety_settings)
            EXPECT_EQ(0u, countSettingOccurrences(ast, name))
                << "safety setting '" << name << "' survived (count > 0) for: " << query;

        EXPECT_FALSE(hasEmptySettingsNode(ast)) << "empty SETTINGS left for: " << query;

        /// The serialized query still re-parses and carries no residual override.
        const String formatted = ast->formatWithSecretsOneLine();
        EXPECT_EQ(String::npos, formatted.find("max_rows_to_read")) << "kept a safety setting: " << formatted;
        ParserQuery reparser(formatted.data() + formatted.size());
        ASTPtr reparsed = parseQuery(reparser, formatted, "", 0, 0, 0);
        EXPECT_NE(nullptr, reparsed) << "did not re-parse: " << formatted;
    }
}

/// Not every SETTINGS carrier the fuzzer can use lives where a plain `children` walk reaches it, and
/// some carriers were stripped but never pruned. Two carriers that InterpreterSetQuery::
/// applySettingsFromQuery reads back onto the query context were missed:
///   - `ASTBackupQuery::settings` was held outside `children` (and it is not `settings_ast`), so a
///     `BACKUP ... SETTINGS max_execution_time = 0` survived the strip and re-applied the override
///     (a strip miss, only reachable with `ast_fuzzer_any_query = 1`).
///   - `ASTStorage::settings` is in `children` and was stripped, but had no prune branch, so a
///     `CREATE ... SETTINGS <only safety setting>` left an empty node that ASTStorage::formatImpl
///     serialized to a bare `SETTINGS`, making the re-parse throw and the query be skipped (a prune
///     miss, same class as the original empty-node bug but for a different owner).
/// The serialized-query checks here use the actual format+reparse roundtrip, which exercises every
/// carrier regardless of whether it is in `children`.
TEST(RemoveSettingsFromQuery, StripsSettingsCarriersOutsideChildrenWalk)
{
    static constexpr std::string_view safety_settings[] = {
        "max_rows_to_read",
        "read_overflow_mode",
        "max_execution_time",
        "max_memory_usage",
        "max_result_rows",
        "max_result_bytes",
    };

    /// BACKUP carrier (strip miss): the cap lives in ASTBackupQuery::settings, not in `settings_ast`.
    {
        const String query = "BACKUP TABLE t TO Null SETTINGS max_execution_time = 0";
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        const auto * backup_query = ast->as<ASTBackupQuery>();
        ASSERT_NE(nullptr, backup_query) << "expected a BACKUP query";
        /// Sanity: the cap really is parked in the out-of-children `settings` slot before the strip.
        ASSERT_NE(nullptr, backup_query->settings);
        ASSERT_NE(nullptr, backup_query->settings->as<ASTSetQuery>()->changes.tryGet("max_execution_time"));

        removeSettingsFromQuery(IAST::mutateInPlace(ast), safety_settings);

        /// The whole clause held only the cap, so it must be pruned (no bare `SETTINGS`).
        EXPECT_EQ(nullptr, backup_query->settings) << "empty BACKUP SETTINGS node not pruned";
        const String formatted = ast->formatWithSecretsOneLine();
        EXPECT_EQ(String::npos, formatted.find("max_execution_time")) << "kept a safety setting: " << formatted;
        ParserQuery reparser(formatted.data() + formatted.size());
        ASTPtr reparsed = parseQuery(reparser, formatted, "", 0, 0, 0);
        EXPECT_NE(nullptr, reparsed) << "did not re-parse: " << formatted;
    }

    /// BACKUP carrier with a surviving non-safety setting: the cap is stripped, the clause stays.
    {
        const String query = "BACKUP TABLE t TO Null SETTINGS max_execution_time = 0, async = true";
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        removeSettingsFromQuery(IAST::mutateInPlace(ast), safety_settings);

        const auto * backup_query = ast->as<ASTBackupQuery>();
        ASSERT_NE(nullptr, backup_query);
        ASSERT_NE(nullptr, backup_query->settings) << "dropped a non-safety BACKUP setting";
        EXPECT_EQ(nullptr, backup_query->settings->as<ASTSetQuery>()->changes.tryGet("max_execution_time"))
            << "kept a safety setting in the BACKUP clause";
        EXPECT_NE(nullptr, backup_query->settings->as<ASTSetQuery>()->changes.tryGet("async"))
            << "dropped the non-safety `async` setting";
        const String formatted = ast->formatWithSecretsOneLine();
        ParserQuery reparser(formatted.data() + formatted.size());
        ASTPtr reparsed = parseQuery(reparser, formatted, "", 0, 0, 0);
        EXPECT_NE(nullptr, reparsed) << "did not re-parse: " << formatted;
    }

    /// CREATE storage carrier (prune miss): the only setting is a safety cap, so after stripping the
    /// ASTStorage SETTINGS node is empty and must be pruned, or formatImpl emits a bare `SETTINGS`.
    {
        const String query = "CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS max_rows_to_read = 0";
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        removeSettingsFromQuery(IAST::mutateInPlace(ast), safety_settings);

        EXPECT_FALSE(hasEmptySettingsNode(ast)) << "empty CREATE storage SETTINGS not pruned";
        const String formatted = ast->formatWithSecretsOneLine();
        EXPECT_EQ(String::npos, formatted.find("max_rows_to_read")) << "kept a safety setting: " << formatted;
        ParserQuery reparser(formatted.data() + formatted.size());
        ASTPtr reparsed = parseQuery(reparser, formatted, "", 0, 0, 0);
        EXPECT_NE(nullptr, reparsed) << "did not re-parse (bare SETTINGS): " << formatted;
    }

    /// CREATE storage carrier with a real engine setting: the cap is stripped, the engine setting and
    /// the SETTINGS clause stay.
    {
        const String query
            = "CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS max_rows_to_read = 0, index_granularity = 1024";
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        removeSettingsFromQuery(IAST::mutateInPlace(ast), safety_settings);

        EXPECT_FALSE(hasEmptySettingsNode(ast)) << "query: " << query;
        const String formatted = ast->formatWithSecretsOneLine();
        EXPECT_NE(String::npos, formatted.find("index_granularity")) << "dropped the engine setting: " << formatted;
        EXPECT_EQ(String::npos, formatted.find("max_rows_to_read")) << "kept a safety setting: " << formatted;
        ParserQuery reparser(formatted.data() + formatted.size());
        ASTPtr reparsed = parseQuery(reparser, formatted, "", 0, 0, 0);
        EXPECT_NE(nullptr, reparsed) << "did not re-parse: " << formatted;
    }

    /// `CREATE ... AS SELECT ... SETTINGS <only safety>` parks the cap in the inherited
    /// ASTQueryWithOutput::settings_ast (the query-level SETTINGS), which must also be pruned.
    {
        const String query = "CREATE TABLE t ENGINE = MergeTree ORDER BY a AS SELECT number AS a FROM numbers(100) "
                             "SETTINGS max_rows_to_read = 0";
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        removeSettingsFromQuery(IAST::mutateInPlace(ast), safety_settings);

        EXPECT_FALSE(hasEmptySettingsNode(ast)) << "empty CREATE AS SELECT SETTINGS not pruned";
        const String formatted = ast->formatWithSecretsOneLine();
        EXPECT_EQ(String::npos, formatted.find("max_rows_to_read")) << "kept a safety setting: " << formatted;
        ParserQuery reparser(formatted.data() + formatted.size());
        ASTPtr reparsed = parseQuery(reparser, formatted, "", 0, 0, 0);
        EXPECT_NE(nullptr, reparsed) << "did not re-parse: " << formatted;
    }
}

/// The server-side AST fuzzer can hand the strip a structurally-invalid AST whose SETTINGS slot is
/// desynced from `children` (a mutated child list left the `settings_ast` pointer set but no longer in
/// `children`). Detaching that slot via IAST::reset hard-throws LOGICAL_ERROR "AST subtree not found in
/// children", which aborted the server (the strip runs before the format-time try/catch that skips such
/// ASTs). The transform must instead tolerate the desync and detach the slot. Reproduces STID 1218-27e6.
TEST(RemoveSettingsFromQuery, ToleratesSettingsSlotDesyncedFromChildren)
{
    static constexpr std::string_view safety_settings[] = {
        "max_rows_to_read",
        "read_overflow_mode",
        "max_execution_time",
        "max_memory_usage",
        "max_result_rows",
        "max_result_bytes",
    };

    /// Each carrier holds ONLY safety settings, so the strip empties the clause and tries to detach the
    /// slot. Before the strip we mimic the fuzzer by erasing the settings node from `children` while
    /// leaving the owner's slot pointer set - exactly the desync the reset()-based detach aborted on.
    /// Covers every owner branch that detaches: ASTQueryWithOutput (SELECT-UNION), ASTInsertQuery and
    /// ASTStorage (CREATE ... SETTINGS).
    const std::vector<String> queries = {
        /// SETTINGS after FORMAT parks the clause in ASTQueryWithOutput::settings_ast.
        "SELECT 1 FORMAT Null SETTINGS max_rows_to_read = 0, max_execution_time = 0",
        "INSERT INTO t SELECT number FROM numbers(100) SETTINGS max_rows_to_read = 0, read_overflow_mode = 'throw'",
        "CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS max_rows_to_read = 0",
    };

    for (const auto & query : queries)
    {
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        /// Desync the SETTINGS slot from `children` on whichever owner carries it, leaving the slot set.
        /// The desync must be "slot points at a node no longer in `children`", NOT "slot points at a
        /// freed node": for ASTStorage the slot is a bare `ASTSetQuery *` whose ONLY owner is `children`,
        /// so simply erasing the matching child would drop the last owning intrusive_ptr and leave the
        /// slot dangling - a use-after-free, not the desync we mean to test. Keep an owning `ASTPtr` for
        /// every erased settings node alive for the whole test body so the slot stays valid-but-desynced.
        std::vector<ASTPtr> kept_alive;
        std::vector<IAST *> desynced_owners;
        /// The tree has just been parsed and nothing else refers to its nodes, so they are modified in place.
        std::vector<IAST *> nodes{&IAST::mutateInPlace(ast)};
        while (!nodes.empty())
        {
            auto * node = nodes.back();
            nodes.pop_back();

            const IAST * settings_slot = nullptr;
            if (auto * insert_query = node->as<ASTInsertQuery>())
                settings_slot = insert_query->settings_ast.get();
            else if (auto * storage = node->as<ASTStorage>())
                settings_slot = storage->settings;
            else if (auto * query_with_output = dynamic_cast<ASTQueryWithOutput *>(node))
                settings_slot = query_with_output->settings_ast.get();

            if (settings_slot)
            {
                const size_t before = node->children.size();
                node->children.erase(
                    std::remove_if(
                        node->children.begin(),
                        node->children.end(),
                        [&](const ASTPtr & child)
                        {
                            if (child.get() != settings_slot)
                                return false;
                            kept_alive.push_back(child);
                            return true;
                        }),
                    node->children.end());
                if (node->children.size() < before)
                    desynced_owners.push_back(node);
            }

            for (const auto & child : node->children)
                if (child)
                    nodes.push_back(&child->assumeMutableRef());
        }
        ASSERT_FALSE(desynced_owners.empty()) << "setup: SETTINGS node was not in children for: " << query;

        /// Must not throw: before the fix this aborted with "AST subtree not found in children".
        EXPECT_NO_THROW(removeSettingsFromQuery(IAST::mutateInPlace(ast), safety_settings)) << "query: " << query;

        /// Assert on the carrier's own slot, not through the tree: the desynced node is no longer in
        /// `children`, so the `settingNamePresent` walk below cannot see it and would pass even if the
        /// transform had left the slot set. The owner formatters print from that slot, so a slot left
        /// set-but-emptied re-serializes as a bare `SETTINGS` and the fuzzer skips the query instead of
        /// running it under the caps - which the re-parse at the end of the loop catches too.
        for (auto * owner : desynced_owners)
        {
            if (auto * insert_query = owner->as<ASTInsertQuery>())
                EXPECT_EQ(nullptr, insert_query->settings_ast) << "INSERT slot not detached for: " << query;
            else if (auto * storage = owner->as<ASTStorage>())
                EXPECT_EQ(nullptr, storage->settings) << "storage slot not detached for: " << query;
            else if (auto * query_with_output = dynamic_cast<ASTQueryWithOutput *>(owner))
                EXPECT_EQ(nullptr, query_with_output->settings_ast) << "query slot not detached for: " << query;
        }

        for (const auto & name : safety_settings)
            EXPECT_FALSE(settingNamePresent(ast, name))
                << "safety setting '" << name << "' survived for: " << query;

        const String formatted = ast->formatWithSecretsOneLine();
        ParserQuery reparser(formatted.data() + formatted.size());
        EXPECT_NE(nullptr, parseQuery(reparser, formatted, "", 0, 0, 0)) << "did not re-parse: " << formatted;
    }
}

/// An ASTStorage `settings` slot that is NOT backed by an owning child in `storage->children` must be
/// cleared without ever being dereferenced - the fail-closed case. Only an owning child proves the slot
/// is that same live node; an address-reachability test does not, because a freed node's address can be
/// handed to an unrelated live one. So a slot still owned somewhere else is treated as unprovable and
/// cleared, never stripped in place, which is what this pins - together with its cost: the clause goes
/// whole, taking a surviving engine setting with it. The cost is not hypothetical, because an unbacked
/// slot is unprovable rather than provably freed: a caller can own the node outside `children`, as this
/// setup does. Losing the clause is the safe direction. The transform must reach that result by pointer
/// value alone; the node is kept alive here only so the test itself constructs no use-after-free.
TEST(RemoveSettingsFromQuery, ClearsStorageSettingsSlotNotBackedByAnOwningChild)
{
    static constexpr std::string_view safety_settings[] = {
        "max_rows_to_read",
        "read_overflow_mode",
        "max_execution_time",
        "max_memory_usage",
        "max_result_rows",
        "max_result_bytes",
    };

    const String query
        = "CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS max_rows_to_read = 0, index_granularity = 1024";
    ParserQuery parser(query.data() + query.size());
    ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
    ASSERT_NE(nullptr, ast) << "query: " << query;

    auto * create = IAST::mutateInPlace(ast).as<ASTCreateQuery>();
    ASSERT_NE(nullptr, create);
    ASSERT_NE(nullptr, create->storage);
    ASSERT_NE(nullptr, create->storage->settings);

    /// Move the owning `ASTPtr` out of `storage->children` and into the CREATE query's own `children`,
    /// leaving the raw `storage->settings` slot set. The node stays alive and reachable from the root,
    /// but is no longer backed by an owning child of `storage`. A fuzzer that drops the last
    /// storage-owned reference reaches the same shape (only then the node may be freed) - the strip must
    /// decide by the owning child alone, so it cannot tell this apart from freed and must fail closed.
    auto & storage_children = create->mutableChild(create->storage).children;
    ASTPtr moved;
    for (const auto & child : storage_children)
        if (child.get() == create->storage->settings)
            moved = child;
    ASSERT_NE(nullptr, moved) << "storage settings node was not in children to begin with";
    storage_children.erase(
        std::remove_if(
            storage_children.begin(),
            storage_children.end(),
            [&](const ASTPtr & child) { return child.get() == create->storage->settings; }),
        storage_children.end());
    create->children.push_back(moved);

    EXPECT_NO_THROW(removeSettingsFromQuery(*create, safety_settings)) << "query: " << query;

    /// Fail-closed: the slot is cleared (not stripped in place), so the surrounding CREATE never
    /// re-serializes a pointer it cannot prove live. The whole clause goes with it - the safety cap and
    /// the surviving engine setting alike - which an address-reachability proof would have avoided only
    /// by dereferencing that pointer.
    EXPECT_EQ(nullptr, create->storage->settings) << "unbacked storage SETTINGS slot was not cleared";
    const String formatted = ast->formatWithSecretsOneLine();
    EXPECT_EQ(String::npos, formatted.find("max_rows_to_read")) << "safety cap survived in output: " << formatted;
    EXPECT_EQ(String::npos, formatted.find("index_granularity"))
        << "cleared slot still serialized an engine setting: " << formatted;

    /// The node the slot pointed at must come out untouched: a slot with no owning child is never written
    /// through, only cleared. Production reaches this branch with a pointer that may already be freed, so
    /// this is the observable half of "not dereferenced" that a test can assert without itself
    /// constructing a use-after-free. It stays out of the tree and is never re-serialized (above).
    const auto & detached = moved->as<ASTSetQuery &>();
    EXPECT_TRUE(detached.changes.tryGet("max_rows_to_read")) << "the unbacked node was stripped in place";
    EXPECT_TRUE(detached.changes.tryGet("index_granularity")) << "the unbacked node was stripped in place";
    ParserQuery reparser(formatted.data() + formatted.size());
    ASTPtr reparsed = parseQuery(reparser, formatted, "", 0, 0, 0);
    EXPECT_NE(nullptr, reparsed) << "did not re-parse: " << formatted;
}

/// max_rows_to_read + read_overflow_mode = break bound the number of chunks a fuzzed query reads, but
/// not the size of the first chunk. The block-forming settings decide that size: for a trivial
/// INSERT ... SELECT into a table that prefers large blocks, applyTrivialInsertSelectOptimization
/// copies min_insert_block_size_rows (default ~1M) into the SELECT's max_block_size, so one ~1M-row
/// block can still reach the part writer and spend minutes in a single pipeline task that the cancel
/// callback (which only runs between tasks) cannot interrupt. The fuzzer therefore pins both block-
/// forming settings small AND strips the query's own overrides of them, so a fuzzed
/// `SETTINGS min_insert_block_size_rows = <large>` (or `= DEFAULT`, which would reset the pinned small
/// value back to the ~1M default) cannot re-inflate the first chunk. This checks the strip half for the
/// two block-forming names across the carriers the fuzzer uses.
TEST(RemoveSettingsFromQuery, StripsBlockFormingOverrides)
{
    /// The full set the server-side AST fuzzer strips, including the two block-forming settings.
    static constexpr std::string_view safety_settings[] = {
        "max_rows_to_read",
        "read_overflow_mode",
        "max_execution_time",
        "max_memory_usage",
        "max_result_rows",
        "max_result_bytes",
        "max_block_size",
        "min_insert_block_size_rows",
    };

    /// Both block-forming settings appear as `= value`, `= DEFAULT`, repeated, and on the INSERT carrier
    /// (the path the bot reported). After the strip none of them may survive in any clause.
    const std::vector<String> queries = {
        "SELECT sum(number) FROM numbers(100) SETTINGS max_block_size = 1000000, min_insert_block_size_rows = 1000000",
        "INSERT INTO t SELECT number FROM numbers(100) SETTINGS min_insert_block_size_rows = 1000000",
        "SELECT 1 SETTINGS max_block_size = DEFAULT, min_insert_block_size_rows = DEFAULT",
        "SELECT 1 SETTINGS min_insert_block_size_rows = 1000000, min_insert_block_size_rows = 1000000",
    };

    for (const auto & query : queries)
    {
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        removeSettingsFromQuery(IAST::mutateInPlace(ast), safety_settings);

        /// No block-forming override may survive, in either list, in any clause (a `= DEFAULT` survivor
        /// would reset the pinned small value back to the large default on re-parse).
        EXPECT_EQ(0u, countSettingOccurrences(ast, "max_block_size"))
            << "max_block_size survived for: " << query;
        EXPECT_EQ(0u, countSettingOccurrences(ast, "min_insert_block_size_rows"))
            << "min_insert_block_size_rows survived for: " << query;

        EXPECT_FALSE(hasEmptySettingsNode(ast)) << "empty SETTINGS left for: " << query;

        const String formatted = ast->formatWithSecretsOneLine();
        EXPECT_EQ(String::npos, formatted.find("max_block_size")) << "kept max_block_size: " << formatted;
        EXPECT_EQ(String::npos, formatted.find("min_insert_block_size_rows")) << "kept min_insert_block_size_rows: " << formatted;
        ParserQuery reparser(formatted.data() + formatted.size());
        ASTPtr reparsed = parseQuery(reparser, formatted, "", 0, 0, 0);
        EXPECT_NE(nullptr, reparsed) << "did not re-parse: " << formatted;
    }

    /// A non-safety setting alongside a block-forming override survives; the SETTINGS clause stays.
    {
        const String query = "SELECT 1 SETTINGS min_insert_block_size_rows = 1000000, max_threads = 4";
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        removeSettingsFromQuery(IAST::mutateInPlace(ast), safety_settings);

        EXPECT_FALSE(hasEmptySettingsNode(ast)) << "query: " << query;
        const String formatted = ast->formatWithSecretsOneLine();
        EXPECT_NE(String::npos, formatted.find("max_threads")) << "dropped a non-safety setting: " << formatted;
        EXPECT_EQ(String::npos, formatted.find("min_insert_block_size_rows")) << "kept a block-forming setting: " << formatted;
    }
}

/// `Bugfix validation (unit tests)` compiles the merge-base sources with only this PR's test files
/// overlaid, so the test below must compile without the fix (which introduces
/// `removeSettingsFromQueryTopLevel`). Resolve the function through ADL when it exists; without the fix,
/// fall back to the whole-AST `removeSettingsFromQuery`, which also strips the timeouts the user wrote
/// inside nested subqueries and thereby fails the expectations below - demonstrating the regression.
template <typename Ast>
auto stripTopLevelTimeoutCarriers(Ast & ast, std::span<const std::string_view> names, int)
    -> decltype(removeSettingsFromQueryTopLevel(ast, names))
{
    return removeSettingsFromQueryTopLevel(ast, names);
}

template <typename Ast>
void stripTopLevelTimeoutCarriers(Ast & ast, std::span<const std::string_view> names, Int64)
{
    removeSettingsFromQuery(ast, names);
}

/// `removeSettingsFromQueryTopLevel` strips only the top-level SETTINGS carriers of the query itself
/// and must not descend into subqueries or table expressions. Parallel-replica INSERT SELECT uses it to
/// drop the outer `max_execution_time` / `timeout_overflow_mode` (which would override the leaf values
/// shipped with the context) while preserving a user-authored timeout inside a nested subquery - the
/// documented leaf-node pattern for `max_execution_time_leaf`.
TEST(RemoveSettingsFromQuery, TopLevelVariantSparesNestedSubqueries)
{
    static constexpr std::string_view leaf_timeout_settings[] = {"max_execution_time", "timeout_overflow_mode"};

    /// {query, expected number of surviving `max_execution_time` occurrences (all in nested positions)}.
    const std::vector<std::pair<String, size_t>> queries = {
        /// Top-level SELECT clause is stripped (and pruned when it becomes empty).
        {"SELECT sum(number) FROM numbers(100) SETTINGS max_execution_time = 100", 0},
        /// Repeated occurrences are all stripped, not just the first.
        {"SELECT 1 SETTINGS max_execution_time = 100, max_execution_time = 100, timeout_overflow_mode = 'break'", 0},
        /// Both the INSERT clause and the top-level SELECT clause are stripped.
        {"INSERT INTO t SETTINGS max_execution_time = 100 SELECT number FROM numbers(100) SETTINGS max_execution_time = 100", 0},
        /// Every first-order SELECT of a UNION tree is stripped.
        {"SELECT 1 SETTINGS max_execution_time = 100 UNION ALL SELECT 2 SETTINGS max_execution_time = 100", 0},
        /// A nested subquery keeps its user-authored timeout; only the top-level clause is stripped.
        {"SELECT * FROM (SELECT number FROM numbers(100) SETTINGS max_execution_time = 1) SETTINGS max_execution_time = 100", 1},
        /// The same holds under an INSERT SELECT (the parallel-replica shape this variant exists for).
        {"INSERT INTO t SELECT * FROM (SELECT number FROM numbers(100) SETTINGS max_execution_time = 1) "
         "SETTINGS max_execution_time = 100, timeout_overflow_mode = 'break'", 1},
        /// A subquery timeout survives even with no top-level clause at all.
        {"INSERT INTO t SELECT * FROM (SELECT number FROM numbers(100) SETTINGS max_execution_time = 1)", 1},
    };

    for (const auto & [query, expected_nested_survivors] : queries)
    {
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        stripTopLevelTimeoutCarriers(IAST::mutateInPlace(ast), leaf_timeout_settings, 0);

        EXPECT_EQ(expected_nested_survivors, countSettingOccurrences(ast, "max_execution_time")) << "query: " << query;
        EXPECT_EQ(0u, countSettingOccurrences(ast, "timeout_overflow_mode")) << "query: " << query;
        EXPECT_FALSE(hasEmptySettingsNode(ast)) << "empty SETTINGS left for: " << query;

        /// The serialized query must re-parse (no bare `SETTINGS` keyword after pruning).
        const String formatted = ast->formatWithSecretsOneLine();
        ParserQuery reparser(formatted.data() + formatted.size());
        ASTPtr reparsed = parseQuery(reparser, formatted, "", 0, 0, 0);
        EXPECT_NE(nullptr, reparsed) << "did not re-parse: " << formatted;
    }

    /// Other settings in a stripped top-level clause survive, and the clause is kept.
    {
        const String query = "INSERT INTO t SELECT 1 SETTINGS max_execution_time = 100, max_block_size = 1";
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        ASSERT_NE(nullptr, ast) << "query: " << query;

        stripTopLevelTimeoutCarriers(IAST::mutateInPlace(ast), leaf_timeout_settings, 0);

        EXPECT_EQ(0u, countSettingOccurrences(ast, "max_execution_time")) << "query: " << query;
        /// ParserInsertQuery parks the trailing SETTINGS on both the INSERT clause and the SELECT,
        /// so the unrelated setting survives in two carriers (and the timeout is stripped from both).
        EXPECT_EQ(2u, countSettingOccurrences(ast, "max_block_size")) << "dropped an unrelated setting: " << query;
        EXPECT_FALSE(hasEmptySettingsNode(ast)) << "query: " << query;
    }
}

TEST(ParserSystemQuery, DropDatabaseReplicaOnClusterPreservesTarget)
{
    for (const String & suffix :
         {"'r' FROM SHARD 's' WITH TABLES"s,
          "'r' FROM SHARD 's' FROM ZKPATH '/db' WITH TABLES"s,
          "'r' FROM SHARD 's' FROM DATABASE db WITH TABLES"s,
          "'s|r'"s})
    {
        const String query = "SYSTEM DROP DATABASE REPLICA ON CLUSTER c " + suffix;
        ParserQuery parser(query.data() + query.size());
        ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
        const auto & system_query = ast->as<ASTSystemQuery &>();
        EXPECT_EQ(
            "SYSTEM DROP DATABASE REPLICA " + suffix,
            system_query.getRewrittenQueryWithoutOnCluster({.default_database = "worker_db", .host_id = "h"}));
    }
}

/// `rewriteSettingsWithoutOnCluster` runs only for ON CLUSTER, which stateless tests cannot reach, hence a
/// unit test.
TEST(BackupSettingsDefault, OnClusterRebuildCarriesDefaultedNames)
{
    /// The rewrite injects `internal`, `async` and `host_id`, so it strips them from both carriers; `foo`
    /// and `structure_only` are the controls.
    const String query = "BACKUP TABLE t ON CLUSTER 'c' TO Disk('d', 'b') "
                         "SETTINGS foo = DEFAULT, async = DEFAULT, internal = DEFAULT, host_id = DEFAULT, "
                         "structure_only = 1";
    ParserQuery parser(query.data() + query.size());
    ASTPtr ast = parseQuery(parser, query, "", 0, 0, 0);
    ASSERT_NE(nullptr, ast) << "query: " << query;

    const auto * backup_query = ast->as<ASTBackupQuery>();
    ASSERT_NE(nullptr, backup_query) << "expected a BACKUP query";
    /// All four names are in `default_settings` before the rewrite, so the checks below are not vacuous.
    ASSERT_NE(nullptr, backup_query->settings);
    const auto & parsed = backup_query->settings->as<const ASTSetQuery &>();
    ASSERT_EQ(4u, parsed.default_settings.size()) << "query: " << query;

    ASTPtr rewritten = backup_query->getRewrittenASTWithoutOnCluster({.default_database = "d", .host_id = "h"});
    ASSERT_NE(nullptr, rewritten);
    const auto * rewritten_backup = rewritten->as<ASTBackupQuery>();
    ASSERT_NE(nullptr, rewritten_backup);
    ASSERT_NE(nullptr, rewritten_backup->settings);
    const auto & rebuilt = rewritten_backup->settings->as<const ASTSetQuery &>();

    EXPECT_EQ((std::vector<String>{"foo"}), rebuilt.default_settings)
        << "the rewrite must strip exactly `async`, `internal` and `host_id` from `default_settings` "
           "and keep every unrelated name";

    /// `tryGet` returns the first match, and the strip erases all matches before the injection, so each
    /// name below resolves to the injected copy.
    const auto * async_change = rebuilt.changes.tryGet("async");
    ASSERT_NE(nullptr, async_change) << "the rewrite did not inject `async`";
    EXPECT_TRUE(async_change->safeGet<bool>());
    const auto * internal_change = rebuilt.changes.tryGet("internal");
    ASSERT_NE(nullptr, internal_change) << "the rewrite did not inject `internal`";
    EXPECT_TRUE(internal_change->safeGet<bool>());
    const auto * host_id_change = rebuilt.changes.tryGet("host_id");
    ASSERT_NE(nullptr, host_id_change) << "the rewrite did not inject `host_id`";
    EXPECT_EQ("h", host_id_change->safeGet<String>());
    const auto * structure_only_change = rebuilt.changes.tryGet("structure_only");
    ASSERT_NE(nullptr, structure_only_change) << "dropped an unrelated ordinary change";
    EXPECT_TRUE(structure_only_change->safeGet<bool>());
}
