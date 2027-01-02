#include <gtest/gtest.h>

#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTCheckQuery.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTFromJSON.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTOptimizeQuery.h>
#include <Parsers/ASTShowColumnsQuery.h>
#include <Parsers/ASTShowIndexesQuery.h>
#include <Parsers/ASTShowTablesQuery.h>
#include <Parsers/ASTTTLElement.h>
#include <Parsers/ASTToJSON.h>
#include <Parsers/ASTUpdateQuery.h>
#include <Parsers/Access/ASTCreateMaskingPolicyQuery.h>
#include <Parsers/Access/ASTCreateRowPolicyQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>

#include <boost/algorithm/string/replace.hpp>

#include <algorithm>

using namespace DB;

/// An expression of a query is a subtree of its AST: the node that holds the expression in a member
/// has it among `children` as well. Everything that works with a query without knowing its kind
/// walks `children`: the limits on the size and the depth of the AST, the tree hash, the search for
/// secrets to hide in the logs, the substitution of query parameters.
///
/// The queries below name the expressions that used to be kept in members only. Every expression
/// has the string literal `'marker'` or the identifier `marker` in it.

namespace
{

const std::string queries[] = {
    "CHECK TABLE t PARTITION 'marker'",
    "CHECK TABLE db.t PARTITION tuple('marker', 1) FORMAT JSONEachRow",
    "SHOW TABLES FROM db WHERE name = 'marker' LIMIT length('marker')",
    "SHOW COLUMNS FROM t WHERE field = 'marker' LIMIT length('marker')",
    "SHOW INDEXES FROM t WHERE key_name = 'marker'",
    "OPTIMIZE TABLE t PARTITION 'marker' FINAL DEDUPLICATE BY marker, a",
    "CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a "
        "TTL toDate(a) + marker WHERE b = 'marker', toDate(a) GROUP BY a, marker SET b = max(marker), a = any(marker)",
    "ALTER TABLE t MODIFY TTL toDate(a) + marker RECOMPRESS CODEC(ZSTD(1)), toDate(a) GROUP BY marker SET b = sum(marker)",
    "SELECT * APPLY(x -> concat(x, 'marker')), * APPLY(quantiles('marker')) FROM t",
    "SELECT COLUMNS('a') APPLY(x -> (SELECT marker)) APPLY(toString) FROM t",
    "SELECT (marker).*, tuple('marker', marker).* APPLY(toString) FROM t",
    "SELECT tuple('marker').COLUMNS('a'), tuple(marker).COLUMNS(a, b) APPLY(toString) FROM t",
    "CREATE ROW POLICY p ON t USING a = 'marker'",
    "CREATE ROW POLICY p ON t FOR SELECT USING marker TO ALL",
    "ALTER ROW POLICY p ON db.t USING a IN (SELECT marker)",
    "CREATE MASKING POLICY p ON t UPDATE a = 'marker', b = marker WHERE c = 'marker' TO ALL",
    "ALTER MASKING POLICY p ON db.t WHERE marker",
    "BACKUP TABLE t PARTITION 'marker', TABLE u PARTITIONS 'marker', tuple(marker) TO Disk('marker', 'p') "
        "SETTINGS base_backup = Disk('marker', 'b'), id = 'x', cluster_host_ids = [['h']]",
    "RESTORE TABLE t PARTITION 'marker' FROM Disk('d', 'marker') SETTINGS allow_non_empty_tables = true",
    /// The list of partitions of this one was a child from the start, but the member did not follow its replacement.
    "UPDATE t SET a = 'marker' IN PARTITION 'marker', tuple(marker) WHERE b = marker",
};

/// Queries with clauses that are not expressions, so that there is nothing to find in them.
const std::string queries_without_markers[] = {
    "ALTER ROW POLICY p ON t USING NONE",
    "CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a TTL toDate(a) RECOMPRESS CODEC(ZSTD(3))",
    "BACKUP TABLE t TO Disk('d', 'p') SETTINGS password = 'x'",
    "OPTIMIZE TABLE t DEDUPLICATE BY * EXCEPT (a, b)",
};

/// The AST of these queries can be written as JSON.
const std::string queries_with_json[] = {
    "CHECK TABLE db.t PARTITION tuple('marker', 1) FORMAT JSONEachRow",
    "SHOW TABLES FROM db WHERE name = 'marker' LIMIT length('marker')",
    "SHOW COLUMNS FROM t WHERE field = 'marker' LIMIT length('marker')",
    "SHOW INDEXES FROM t WHERE key_name = 'marker'",
    "OPTIMIZE TABLE t PARTITION 'marker' FINAL DEDUPLICATE BY marker, a",
    "CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a "
        "TTL toDate(a) + marker WHERE b = 'marker', toDate(a) GROUP BY a, marker SET b = max(marker), a = any(marker)",
    "CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a "
        "TTL toDate(a) + marker RECOMPRESS CODEC(ZSTD(1)), toDate(a) GROUP BY marker SET b = sum(marker)",
    "SELECT * APPLY(x -> concat(x, 'marker')), * APPLY(quantiles('marker')) FROM t",
    "SELECT (marker).*, tuple('marker', marker).* APPLY(toString) FROM t",
    "SELECT tuple('marker').COLUMNS('a'), tuple(marker).COLUMNS(a, b) APPLY(toString) FROM t",
    "BACKUP TABLE t PARTITION 'marker', TABLE u PARTITIONS 'marker', tuple(marker) TO Disk('marker', 'p') "
        "SETTINGS base_backup = Disk('marker', 'b'), id = 'x', cluster_host_ids = [['h']]",
};

ASTPtr parse(const std::string & query)
{
    ParserQuery parser(query.data() + query.size(), false, false);
    return parseQuery(parser, query, 0, 0, 0);
}

size_t countOccurrences(const std::string & text, const std::string & what)
{
    size_t count = 0;
    for (size_t pos = text.find(what); pos != std::string::npos; pos = text.find(what, pos + what.size()))
        ++count;
    return count;
}

bool isMarker(const IAST & node)
{
    if (const auto * literal = node.as<ASTLiteral>())
        return literal->value.getType() == Field::Types::String && literal->value.safeGet<String>() == "marker";
    if (const auto * identifier = node.as<ASTIdentifier>())
        return identifier->name() == "marker";
    return false;
}

size_t countMarkers(const IAST & node)
{
    size_t count = isMarker(node);
    for (const auto & child : node.children)
        count += countMarkers(*child);
    return count;
}

/// The classes that keep an expression in a member.
bool keepsExpressionsInMembers(const IAST & node)
{
    return node.as<ASTCheckTableQuery>()
        || node.as<ASTShowTablesQuery>()
        || node.as<ASTShowColumnsQuery>()
        || node.as<ASTShowIndexesQuery>()
        || node.as<ASTOptimizeQuery>()
        || node.as<ASTTTLElement>()
        || node.as<ASTAsterisk>()
        || node.as<ASTColumnsRegexpMatcher>()
        || node.as<ASTColumnsListMatcher>()
        || node.as<ASTColumnsApplyTransformer>()
        || node.as<ASTCreateRowPolicyQuery>()
        || node.as<ASTCreateMaskingPolicyQuery>()
        || node.as<ASTBackupQuery>()
        || node.as<ASTUpdateQuery>();
}

/// What a visitor that rewrites a query does (`ReplaceQueryParameterVisitor`, for one): it puts
/// another node into `children` of the parent and tells the parent to update the members that
/// point to the old one. The children of the classes above are replaced with copies as well,
/// so a member that is not updated is left with the subtree that still has its markers.
void replaceMarkers(IAST & node)
{
    const bool replace_every_child = keepsExpressionsInMembers(node);
    for (auto & child : node.children)
    {
        const ASTPtr old_child = child;
        if (isMarker(*child))
        {
            if (child->as<ASTLiteral>())
                child = make_intrusive<ASTLiteral>("replaced");
            else
                child = make_intrusive<ASTIdentifier>("replaced");
        }
        else if (replace_every_child)
            child = child->clone();

        if (child != old_child)
            node.updatePointerToChild(old_child.get(), child);

        replaceMarkers(*child);
    }
}

}

TEST(ExpressionsInChildren, EveryExpressionIsReachableThroughChildren)
{
    for (const auto & query : queries)
    {
        const ASTPtr ast = parse(query);
        EXPECT_EQ(countMarkers(*ast), countOccurrences(query, "marker")) << query;
        /// The copy has the same children, and they are its own.
        const ASTPtr copy = ast->clone();
        EXPECT_EQ(countMarkers(*copy), countOccurrences(query, "marker")) << query;
        /// The limits on the size and the depth of the AST count the nodes of the expressions.
        EXPECT_EQ(copy->size(), ast->size()) << query;
        EXPECT_GT(ast->size(), countOccurrences(query, "marker")) << query;
    }
}

TEST(ExpressionsInChildren, MembersFollowReplacedChildren)
{
    for (const auto & query : queries)
    {
        ASTPtr ast = parse(query);
        const ASTPtr expected = parse(boost::replace_all_copy(query, "marker", "replaced"));

        replaceMarkers(*ast);
        EXPECT_EQ(ast->formatWithSecretsOneLine(), expected->formatWithSecretsOneLine()) << query;
        EXPECT_EQ(ast->getTreeHash(/*ignore_aliases=*/ false), expected->getTreeHash(/*ignore_aliases=*/ false)) << query;

        /// The same for the copy, whose members point to its own children.
        ASTPtr copy = parse(query)->clone();
        replaceMarkers(*copy);
        EXPECT_EQ(copy->formatWithSecretsOneLine(), expected->formatWithSecretsOneLine()) << query;
    }
}

TEST(ExpressionsInChildren, CopyAndRoundTripsKeepTheTreeHash)
{
    auto check = [](const std::string & query)
    {
        const ASTPtr ast = parse(query);
        const auto hash = ast->getTreeHash(/*ignore_aliases=*/ false);

        EXPECT_EQ(ast->clone()->getTreeHash(/*ignore_aliases=*/ false), hash) << query;
        /// The debug build checks this for every query it executes.
        const String formatted = ast->formatWithSecretsOneLine();
        EXPECT_EQ(parse(formatted)->getTreeHash(/*ignore_aliases=*/ false), hash) << query << "\nformatted: " << formatted;
        /// An expression is significant for the hash.
        EXPECT_NE(parse(boost::replace_all_copy(query, "marker", "replaced"))->getTreeHash(/*ignore_aliases=*/ false), hash) << query;
    };

    for (const auto & query : queries)
        check(query);

    /// The filter of a row policy that is set more than once: every one is a child, and is formatted, in the order of the query.
    check("CREATE ROW POLICY p ON t USING marker, USING marker");
    check("ALTER ROW POLICY p ON t USING marker, USING a, USING marker");
    check("ALTER ROW POLICY p ON t USING marker, USING NONE");
    EXPECT_EQ(parse("CREATE ROW POLICY p ON t USING marker, USING marker")->children.size(), 2);
    EXPECT_EQ(
        parse("CREATE ROW POLICY p ON t USING a, USING b, USING a")->formatWithSecretsOneLine(),
        "CREATE ROW POLICY p ON t FOR SELECT USING a FOR SELECT USING b FOR SELECT USING a");

    for (const auto & query : queries_without_markers)
    {
        const ASTPtr ast = parse(query);
        const auto hash = ast->getTreeHash(/*ignore_aliases=*/ false);
        EXPECT_EQ(ast->clone()->getTreeHash(/*ignore_aliases=*/ false), hash) << query;
        EXPECT_EQ(parse(ast->formatWithSecretsOneLine())->getTreeHash(/*ignore_aliases=*/ false), hash) << query;
    }

    for (const auto & query : queries_with_json)
    {
        const ASTPtr ast = parse(query);
        const ASTPtr restored = IAST::createFromJSON(serializeASTToJSON(*ast), /*max_depth=*/ 1000, /*max_elements=*/ 100000);
        EXPECT_EQ(restored->getTreeHash(/*ignore_aliases=*/ false), ast->getTreeHash(/*ignore_aliases=*/ false)) << query;
        EXPECT_EQ(countMarkers(*restored), countOccurrences(query, "marker")) << query;
        EXPECT_EQ(restored->formatWithSecretsOneLine(), ast->formatWithSecretsOneLine()) << query;
    }
}

TEST(ExpressionsInChildren, BackupSettingsAreChildren)
{
    auto is_child = [](const IAST & parent, const ASTPtr & node)
    {
        return std::find(parent.children.begin(), parent.children.end(), node) != parent.children.end();
    };

    ASTPtr ast = parse("BACKUP TABLE t TO Disk('d', 'p') SETTINGS id = 'x', cluster_host_ids = [['h']]");
    auto & backup = ast->as<ASTBackupQuery &>();
    ASSERT_TRUE(backup.settings);
    ASSERT_TRUE(backup.cluster_host_ids);
    EXPECT_TRUE(is_child(backup, backup.settings));
    EXPECT_TRUE(is_child(backup, backup.cluster_host_ids));

    /// The query that is sent to the other hosts of a cluster gets other settings.
    const ASTPtr old_settings = backup.settings;
    backup.setSettings(old_settings->clone());
    EXPECT_TRUE(is_child(backup, backup.settings));
    EXPECT_FALSE(is_child(backup, old_settings));

    backup.setSettings(nullptr);
    backup.setClusterHostIDs(nullptr);
    EXPECT_EQ(backup.formatWithSecretsOneLine(), "BACKUP TABLE t TO Disk('d', 'p')");
    EXPECT_EQ(backup.getTreeHash(/*ignore_aliases=*/ false), parse("BACKUP TABLE t TO Disk('d', 'p')")->getTreeHash(/*ignore_aliases=*/ false));
}
