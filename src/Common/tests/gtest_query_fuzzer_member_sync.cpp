#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/QueryFuzzer.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTCreateFunctionWithDriverQuery.h>
#include <Parsers/ASTCreateHandlerQuery.h>
#include <Parsers/ASTCreateWasmFunctionQuery.h>
#include <Parsers/ASTExplainQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTNameTypePair.h>
#include <Parsers/Access/ASTExecuteAsQuery.h>
#include <Parsers/IAST.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>

#include <unordered_set>

using namespace DB;

namespace
{

ASTPtr parseOne(const String & sql)
{
    ParserQuery parser(sql.data() + sql.size());
    return parseQuery(parser, sql.data(), sql.data() + sql.size(), "", 0, 0, 0);
}

/// `forEachPointerToChild` is protected in `IAST`, a member pointer named through a derived class reaches it
struct PointersToChildren : IAST
{
    static void forEach(IAST & ast, std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f)
    {
        (ast.*&PointersToChildren::forEachPointerToChild)(std::move(f));
    }
};

/// A member that aliases a child must point to one of the current `children`: otherwise formatting and
/// cloning use a node the fuzzer no longer mutates (owning member) or a freed one (raw member)
void collectDivergedMembers(IAST & ast, Strings & diverged)
{
    std::unordered_set<const IAST *> children;
    for (const auto & child : ast.children)
        children.insert(child.get());

    auto check = [&](const IAST * member, const String & name)
    {
        if (member && !children.contains(member))
            diverged.push_back(ast.getID(' ') + ": " + name);
    };

    /// `ASTAlterQuery` forwards to the members of its commands, which are checked on each command
    if (auto * alter = typeid_cast<ASTAlterQuery *>(&ast))
        check(alter->command_list, "command_list");
    else
        PointersToChildren::forEach(
            ast,
            [&](IAST ** raw, boost::intrusive_ptr<IAST> * smart)
            { check(raw ? *raw : (smart ? smart->get() : nullptr), "member from forEachPointerToChild"); });

    /// Members that are not listed by `forEachPointerToChild`
    if (const auto * explain = typeid_cast<const ASTExplainQuery *>(&ast))
        check(explain->getExplainedQuery().get(), "query");
    else if (const auto * execute_as = typeid_cast<const ASTExecuteAsQuery *>(&ast))
    {
        check(execute_as->target_user.get(), "target_user");
        check(execute_as->subquery.get(), "subquery");
    }
    else if (const auto * create_handler = typeid_cast<const ASTCreateHandlerQuery *>(&ast))
        check(create_handler->query.get(), "query");
    else if (const auto * name_type = typeid_cast<const ASTNameTypePair *>(&ast))
        check(name_type->type.get(), "type");
    else if (const auto * driver_function = typeid_cast<const ASTCreateFunctionWithDriverQuery *>(&ast))
    {
        check(driver_function->arguments_ast.get(), "arguments_ast");
        check(driver_function->return_type_ast.get(), "return_type_ast");
    }
    else if (const auto * insert = typeid_cast<const ASTInsertQuery *>(&ast))
        check(insert->partition_by.get(), "partition_by");
    else if (auto * wasm_function = typeid_cast<ASTCreateWasmFunctionQuery *>(&ast))
    {
        /// The members are private: rebuilding `children` from them must give back the same nodes
        const ASTs before = wasm_function->children;
        wasm_function->normalizeChildrenOrder();
        const std::unordered_set<const IAST *> rebuilt = [&]
        {
            std::unordered_set<const IAST *> res;
            for (const auto & child : wasm_function->children)
                res.insert(child.get());
            return res;
        }();
        if (rebuilt != children)
            diverged.push_back(ast.getID(' ') + ": members rebuilt into different children");
    }

    for (const auto & child : ast.children)
        collectDivergedMembers(*child, diverged);
}

}

/// Every node-replacing mutation of `QueryFuzzer` (a new data type, a -State wrapper, a query rewrite) must keep
/// the members of the parent on the new node. A member left on the old one silently drops the mutation, or
/// dangles if it is a raw pointer. Deterministic over a fixed range of seeds.
TEST(QueryFuzzer, MembersFollowReplacedChildren)
{
    const Strings queries = {
        "CREATE FUNCTION f ARGUMENTS (x UInt8, y Array(String)) RETURNS UInt8 ENGINE = X() AS ''",
        "CREATE FUNCTION f LANGUAGE WASM ABI ROW_DIRECT FROM 'm' ARGUMENTS (x UInt32) RETURNS UInt32",
        "INSERT INTO FUNCTION file('a.csv', 'CSV', 'a UInt8') PARTITION BY sum(a) SELECT 1",
        "CREATE TABLE t (a UInt8, CONSTRAINT c CHECK sum(a) > 0) ENGINE = MergeTree PARTITION BY sum(a) ORDER BY (a, max(a)) "
        "SAMPLE BY a TTL toDate(a) + INTERVAL 1 DAY",
        "ALTER TABLE t MODIFY ORDER BY (a, sum(a)), MODIFY TTL toDate(a) + INTERVAL 1 DAY, DELETE IN PARTITION 1 WHERE count() = 1",
        "DELETE FROM t IN PARTITION 1 WHERE sum(a) = 1",
        "UPDATE t SET a = max(a) IN PARTITION 1 WHERE sum(a) = 1",
        "SELECT sum(a) OVER (PARTITION BY max(a) ORDER BY min(a) ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
        "EXPLAIN DELETE FROM t WHERE a = 1",
        "EXECUTE AS u DELETE FROM t WHERE sum(a) = 1",
        "CREATE HANDLER h URL '/h' METHODS (GET) TYPE query AS SELECT sum(a) FROM t",
    };

    for (const auto & sql : queries)
    {
        const ASTPtr base = parseOne(sql);
        ASSERT_NE(nullptr, base) << sql;
        {
            Strings diverged;
            collectDivergedMembers(*base->clone(), diverged);
            ASSERT_TRUE(diverged.empty()) << sql << ": parsed tree already diverges: " << diverged.front();
        }

        for (UInt64 seed = 0; seed < 200; ++seed)
        {
            QueryFuzzer fuzzer{pcg64(seed)};
            /// The fuzzer is persistent: several rounds accumulate fragments and reach more replacement paths
            for (int step = 0; step < 8; ++step)
            {
                ASTPtr fuzzed = base->clone();
                try
                {
                    fuzzer.fuzzMain(fuzzed);
                }
                catch (...)
                {
                    /// A mutation that throws is unrelated to the invariant under test
                    (void)getCurrentExceptionMessage(false);
                    continue;
                }

                /// The client formats and clones every fuzzed tree through the members: a dangling one fails here under ASan
                String formatted;
                String formatted_clone;
                try
                {
                    formatted = fuzzed->formatWithSecretsOneLine();
                    formatted_clone = fuzzed->clone()->formatWithSecretsOneLine();
                }
                catch (...)
                {
                    (void)getCurrentExceptionMessage(false);
                    continue;
                }
                EXPECT_EQ(formatted, formatted_clone) << sql << " seed=" << seed << " step=" << step;

                Strings diverged;
                collectDivergedMembers(*fuzzed, diverged);
                ASSERT_TRUE(diverged.empty()) << sql << " seed=" << seed << " step=" << step << ": " << diverged.front()
                                              << "\n" << formatted;
            }
        }
    }
}
