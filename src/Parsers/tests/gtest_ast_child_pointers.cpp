#include <gtest/gtest.h>

#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ParserAlterQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>

#include <algorithm>
#include <utility>

using namespace DB;

/// `forEachPointerToChild` must name every raw member that also lives in `children`. A visitor that
/// replaces a whole child, such as `ReplaceQueryParameterVisitor`, swaps the entry in `children` and
/// then calls `updatePointerToChild`; a member missing from `forEachPointerToChild` keeps pointing at
/// the node that was just released.

namespace
{

ASTPtr parse(IParser & parser, const std::string & query)
{
    return parseQuery(parser, query.data(), query.data() + query.size(), "", 0, 0, 0);
}

/// Replaces the child the way those visitors do and checks that `member` follows it.
template <typename T>
void expectUpdatesMember(IAST & parent, T *& member)
{
    ASSERT_TRUE(member);
    auto it = std::find_if(parent.children.begin(), parent.children.end(), [&](const ASTPtr & child) { return child.get() == member; });
    ASSERT_NE(it, parent.children.end());
    ASTPtr old_child = std::exchange(*it, (*it)->clone());
    parent.updatePointerToChild(old_child.get(), *it);
    EXPECT_EQ(static_cast<IAST *>(member), it->get());
}

ASTAlterCommand & firstCommand(const ASTPtr & ast)
{
    return ast->as<ASTAlterQuery &>().command_list->children.at(0)->as<ASTAlterCommand &>();
}

bool isChild(const IAST & parent, const IAST * node)
{
    return std::any_of(parent.children.begin(), parent.children.end(), [&](const ASTPtr & child) { return child.get() == node; });
}

}

TEST(ASTChildPointers, CreateWindowViewUpdatesWatermarkAndLateness)
{
    ParserCreateQuery parser;
    ASTPtr ast = parse(
        parser,
        "CREATE WINDOW VIEW v ENGINE = Memory WATERMARK = INTERVAL 1 SECOND "
        "ALLOWED_LATENESS = INTERVAL 2 SECOND AS SELECT count(a) FROM t "
        "GROUP BY tumble(timestamp, INTERVAL 5 SECOND) AS wid");
    auto & create = ast->as<ASTCreateQuery &>();

    expectUpdatesMember(create, create.watermark_function);
    expectUpdatesMember(create, create.lateness_function);
}

TEST(ASTChildPointers, CreateMaterializedViewUpdatesSQLSecurityAndRefreshStrategy)
{
    ParserCreateQuery parser;
    ASTPtr ast = parse(parser, "CREATE MATERIALIZED VIEW v REFRESH EVERY 1 HOUR ENGINE = Memory SQL SECURITY DEFINER AS SELECT 1");
    auto & create = ast->as<ASTCreateQuery &>();

    expectUpdatesMember(create, create.sql_security);
    expectUpdatesMember(create, create.refresh_strategy);
}

TEST(ASTChildPointers, AlterUnlockSnapshotUpdatesSnapshotDescription)
{
    ParserAlterQuery parser;
    ASTPtr ast = parse(parser, "ALTER TABLE t UNLOCK SNAPSHOT 'name' FROM S3('a', 'b')");
    auto & command = firstCommand(ast);

    expectUpdatesMember(command, command.snapshot_desc);
}

TEST(ASTChildPointers, AlterUnlockSnapshotCloneOwnsSnapshotDescription)
{
    ParserAlterQuery parser;
    ASTPtr ast = parse(parser, "ALTER TABLE t UNLOCK SNAPSHOT 'name' FROM S3('a', 'b')");
    ASTPtr cloned = ast->clone();
    const auto & original_command = firstCommand(ast);
    const auto & cloned_command = firstCommand(cloned);

    ASSERT_TRUE(cloned_command.snapshot_desc);
    EXPECT_NE(cloned_command.snapshot_desc, original_command.snapshot_desc);
    EXPECT_TRUE(isChild(cloned_command, cloned_command.snapshot_desc));
}
