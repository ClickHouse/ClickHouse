#include "config.h"

#if USE_BUZZHOUSE && (USE_SIMDJSON || USE_RAPIDJSON)

#include <Client/BuzzHouse/Generator/SQLCatalog.h>
#include <Poco/TemporaryFile.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <iomanip>

namespace BuzzHouse
{

TEST(BuzzHouseRestorePlan, EmitOnlyForMergeTreeTableBackups)
{
    Poco::TemporaryFile directory;
    directory.createDirectories();
    const std::filesystem::path root(directory.path());
    const auto config_path = (root / "config.json").string();
    const auto sql_path = (root / "queries.sql").string();
    const auto plan_path = sql_path + ".restore.jsonl";
    auto write_config = [&](const char * options)
    {
        std::ofstream config(config_path);
        config << R"({"log_path":)" << std::quoted(sql_path) << options << '}';
        ASSERT_TRUE(config.good());
    };

    RandomGenerator rg(8, 0, 100, false);
    RandomGenerator control(8, 0, 100, false);
    SQLTable table;
    table.engine.value = TableEngineValues::MergeTree;
    write_config("");
    {
        FuzzConfig disabled(nullptr, config_path);
        disabled.logRestorePlan(rg, table, SQLObject::TABLE);
    }
    ASSERT_FALSE(std::filesystem::exists(plan_path));

    write_config(R"(,"emit_restore_plans":true)");
    {
        FuzzConfig enabled(nullptr, config_path);
        enabled.outf << "SELECT 1;\n";
        enabled.logRestorePlan(rg, table, SQLObject::VIEW);
        SQLTable memory;
        memory.engine.value = TableEngineValues::Memory;
        enabled.logRestorePlan(rg, memory, SQLObject::TABLE);
        enabled.logRestorePlan(rg, table, SQLObject::TABLE);
        EXPECT_EQ(rg.nextInFullRange(), control.nextInFullRange());
        enabled.logRestorePlan(rg, table, SQLObject::TABLE);
        EXPECT_EQ(rg.nextInFullRange(), control.nextInFullRange());
        enabled.outf << "SELECT 2;\n";
    }

    /// Reading the SQL log must not truncate a previously generated plan.
    write_config(R"(,"emit_restore_plans":true,"read_log":true)");
    {
        FuzzConfig replay(nullptr, config_path);
        replay.logRestorePlan(rg, table, SQLObject::TABLE);
    }

    std::ifstream sql(sql_path);
    String line;
    ASSERT_TRUE(std::getline(sql, line));
    EXPECT_EQ(line, "SELECT 1;");
    ASSERT_TRUE(std::getline(sql, line));
    EXPECT_EQ(line, "SELECT 2;");
    EXPECT_FALSE(std::getline(sql, line));

    std::ifstream plans(plan_path);
    ASSERT_TRUE(std::getline(plans, line));
    /// Seed 8 includes two identical nullable rows. The last update would hide a stale restore.
    constexpr auto expected =
        R"({"seed":8,"protected_through":3,"operations":[)"
        R"({"id":1,"epoch":1,"schema":1,"kind":"insert","key":1,"old":null,"new":9,"deleted":false},)"
        R"({"id":2,"epoch":1,"schema":1,"kind":"insert","key":2,"old":null,"new":null,"deleted":false},)"
        R"({"id":3,"epoch":1,"schema":1,"kind":"insert","key":2,"old":null,"new":null,"deleted":false},)"
        R"({"id":4,"epoch":1,"schema":1,"kind":"insert","key":3,"old":null,"new":-9,"deleted":false},)"
        R"({"id":5,"epoch":1,"schema":1,"kind":"update","key":1,"old":9,"new":10,"deleted":false},)"
        R"({"id":6,"epoch":1,"schema":1,"kind":"delete","key":3,"old":-9,"new":null,"deleted":true},)"
        R"({"id":7,"epoch":2,"schema":1,"kind":"insert","key":4,"old":null,"new":9,"deleted":false},)"
        R"({"id":8,"epoch":3,"schema":1,"kind":"update","key":1,"old":10,"new":11,"deleted":false}]})";
    EXPECT_EQ(line, expected);
    ASSERT_TRUE(std::getline(plans, line));
    EXPECT_TRUE(line.starts_with(R"({"seed":9,)"));
    JSONParserImpl parser;
    JSONObjectType plan;
    ASSERT_TRUE(parser.parse(line, plan));
    ASSERT_TRUE(plan.isObject());
    JSONObjectType operations;
    ASSERT_TRUE(plan.getObject().find("operations", operations));
    ASSERT_TRUE(operations.isArray());
    EXPECT_EQ(operations.getArray().size(), 9);
    EXPECT_FALSE(std::getline(plans, line));
}

}

#endif
