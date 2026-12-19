#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>

using namespace DB;

namespace
{

ASTPtr parseCreate(const String & query)
{
    ParserCreateQuery parser;
    return parseQuery(parser, query, 0, 0, 0);
}

String formatSingleLine(const ASTPtr & ast)
{
    return ast->formatWithSecretsOneLine();
}

}

/// `ENFORCED` after the column list of a view marks a declared schema of a parameterized view as exposed and
/// enforced. It is stored in the view metadata, so it must survive a format/parse round trip unchanged.
TEST(CreateViewEnforced, RoundTrip)
{
    const String query = "CREATE VIEW v (`n` UInt64) ENFORCED AS SELECT number AS n FROM numbers({p:UInt64})";
    const String formatted = formatSingleLine(parseCreate(query));
    EXPECT_EQ(formatted, query);
    EXPECT_EQ(formatSingleLine(parseCreate(formatted)), query);
}

TEST(CreateViewEnforced, AttachRoundTrip)
{
    const String query = "ATTACH VIEW v UUID '00000000-0000-0000-0000-000000000001' (`n` UInt64) ENFORCED AS SELECT number AS n FROM numbers({p:UInt64})";
    EXPECT_EQ(formatSingleLine(parseCreate(query)), query);
}

TEST(CreateViewEnforced, MarkerChangesTreeHash)
{
    const auto marked = parseCreate("CREATE VIEW v (n UInt64) ENFORCED AS SELECT number AS n FROM numbers({p:UInt64})");
    const auto unmarked = parseCreate("CREATE VIEW v (n UInt64) AS SELECT number AS n FROM numbers({p:UInt64})");
    EXPECT_NE(marked->getTreeHash(/*ignore_aliases=*/ false), unmarked->getTreeHash(/*ignore_aliases=*/ false));
}

/// Without the marker the definition keeps its pre-feature spelling.
TEST(CreateViewEnforced, UnmarkedStaysUnmarked)
{
    const String query = "CREATE VIEW v (`n` UInt64) AS SELECT number AS n FROM numbers({p:UInt64})";
    EXPECT_EQ(formatSingleLine(parseCreate(query)), query);
}

/// The marker belongs to a view with a typed column list only.
TEST(CreateViewEnforced, RejectedWithoutColumnList)
{
    EXPECT_THROW(parseCreate("CREATE VIEW v ENFORCED AS SELECT number AS n FROM numbers({p:UInt64})"), Exception);
}

TEST(CreateViewEnforced, RejectedForMaterializedView)
{
    EXPECT_THROW(parseCreate("CREATE MATERIALIZED VIEW v (n UInt64) ENFORCED ENGINE = Memory AS SELECT 1 AS n"), Exception);
}
