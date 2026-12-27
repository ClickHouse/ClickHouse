#include <Backups/BackupSettings.h>
#include <Backups/RestoreSettings.h>
#include <Backups/SettingsFieldOptionalUUID.h>
#include <Core/Settings.h>
#include <Core/SettingsFields.h>
#include <Core/UUID.h>
#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>

#include <gtest/gtest.h>

using namespace DB;

namespace
{

ASTBackupQuery * parseBackupQuery(MutableASTPtr & holder, const String & query)
{
    ParserQuery parser(query.data() + query.size());
    holder = parseQuery(parser, query, "", 0, 0, 0);
    return holder ? holder->as<ASTBackupQuery>() : nullptr;
}

}

/// `copySettingsToQuery` runs only on the ON CLUSTER path, which stateless tests cannot reach, hence unit
/// tests.
///
/// No reset is sent: older hosts reject `= DEFAULT`, a core default would mark the setting changed, and `backup_uuid` must survive.
TEST(BackupSettingsDefault, BackupCopySettingsToQueryForwardsNoReset)
{
    const String query = "BACKUP TABLE t TO Disk('d', 'b') "
                         "SETTINGS max_execution_time = DEFAULT, backup_uuid = DEFAULT";
    MutableASTPtr holder;
    ASTBackupQuery * backup_query = parseBackupQuery(holder, query);
    ASSERT_NE(nullptr, backup_query) << "query: " << query;

    BackupSettings settings = BackupSettings::fromBackupQuery(*backup_query);
    const UUID assigned_uuid = UUIDHelpers::generateV4();
    settings.backup_uuid = assigned_uuid;

    settings.copySettingsToQuery(*backup_query);

    ASSERT_NE(nullptr, backup_query->settings);
    const auto & rebuilt = backup_query->settings->as<const ASTSetQuery &>();
    EXPECT_TRUE(rebuilt.default_settings.empty())
        << "the per-host text must contain no `= DEFAULT`, got: " << backup_query->formatWithSecretsOneLine();
    /// The exact text the other hosts parse, from the same call `executeDDLQueryOnCluster` makes.
    EXPECT_EQ(String::npos, backup_query->formatWithSecretsOneLine().find("DEFAULT"))
        << "a parser without this fix rejects a `= DEFAULT` item that follows a comma";

    EXPECT_EQ(nullptr, rebuilt.changes.tryGet("max_execution_time"))
        << "the core reset arrives as an explicit value, which marks the setting as changed on the receiver: "
        << backup_query->formatWithSecretsOneLine();

    const auto * uuid_change = rebuilt.changes.tryGet("backup_uuid");
    ASSERT_NE(nullptr, uuid_change) << "the generated backup_uuid was not emitted";
    EXPECT_EQ(assigned_uuid, SettingFieldOptionalUUID{*uuid_change}.value)
        << "the generated backup_uuid was discarded";
}

/// A clause left with no change once the overrides of resets are dropped is omitted, not sent as an empty `SETTINGS`.
TEST(BackupSettingsDefault, CopySettingsToQueryOmitsAnEmptyClause)
{
    MutableASTPtr backup_holder;
    ASTBackupQuery * backup_query
        = parseBackupQuery(backup_holder, "BACKUP TABLE t TO Disk('d', 'b') SETTINGS max_threads = 4, max_threads = DEFAULT");
    ASSERT_NE(nullptr, backup_query);
    BackupSettings::fromBackupQuery(*backup_query).copySettingsToQuery(*backup_query);
    EXPECT_EQ(nullptr, backup_query->settings) << "rebuilt: " << backup_query->formatWithSecretsOneLine();

    MutableASTPtr restore_holder;
    ASTBackupQuery * restore_query
        = parseBackupQuery(restore_holder, "RESTORE TABLE t FROM Disk('d', 'b') SETTINGS max_threads = 4, max_threads = DEFAULT");
    ASSERT_NE(nullptr, restore_query);
    RestoreSettings::fromRestoreQuery(*restore_query).copySettingsToQuery(*restore_query);
    EXPECT_EQ(nullptr, restore_query->settings) << "rebuilt: " << restore_query->formatWithSecretsOneLine();
}

/// A named `fsync_backup_files` is sent even at its default, so that a host not knowing it rejects the query; a reset names it too.
TEST(BackupSettingsDefault, BackupCopySettingsToQuerySendsAResetFsyncBackupFiles)
{
    const std::pair<const char *, bool> cases[] = {
        {"fsync_backup_files = DEFAULT", true},
        {"fsync_backup_files = 0, fsync_backup_files = DEFAULT", true},
        {"deduplicate_files = 1", false},
    };

    for (const auto & [clause, expect_sent] : cases)
    {
        const String query = String("BACKUP TABLE t TO Disk('d', 'b') SETTINGS ") + clause;
        MutableASTPtr holder;
        ASTBackupQuery * backup_query = parseBackupQuery(holder, query);
        ASSERT_NE(nullptr, backup_query) << "query: " << query;

        BackupSettings settings = BackupSettings::fromBackupQuery(*backup_query);
        EXPECT_TRUE(settings.fsync_backup_files) << "query: " << query;
        settings.copySettingsToQuery(*backup_query);

        const String text = backup_query->formatWithSecretsOneLine();
        const Field * sent
            = backup_query->settings ? backup_query->settings->as<const ASTSetQuery &>().changes.tryGet("fsync_backup_files") : nullptr;
        EXPECT_EQ(expect_sent, sent != nullptr) << "query: " << query << ", per-host text: " << text;
        if (sent)
            EXPECT_TRUE(SettingFieldBool{*sent}.value) << "per-host text: " << text;
        EXPECT_EQ(String::npos, text.find("DEFAULT")) << "per-host text: " << text;
    }
}

/// The overrides a reset cancels are dropped, also under an alias (`insert_distributed_sync`); an unrelated override is the control.
TEST(BackupSettingsDefault, BackupCopySettingsToQueryDropsTheOverridesOfAReset)
{
    const String query = "BACKUP TABLE t TO Disk('d', 'b') "
                         "SETTINGS max_threads = 4, max_threads = DEFAULT, "
                         "insert_distributed_sync = 1, distributed_foreground_insert = DEFAULT, max_block_size = 1000";
    MutableASTPtr holder;
    ASTBackupQuery * backup_query = parseBackupQuery(holder, query);
    ASSERT_NE(nullptr, backup_query) << "query: " << query;

    BackupSettings settings = BackupSettings::fromBackupQuery(*backup_query);
    settings.copySettingsToQuery(*backup_query);

    ASSERT_NE(nullptr, backup_query->settings);
    const auto & rebuilt = backup_query->settings->as<const ASTSetQuery &>();

    EXPECT_EQ(nullptr, rebuilt.changes.tryGet("max_threads"))
        << "the override the reset cancels arrives on every other host: " << backup_query->formatWithSecretsOneLine();
    EXPECT_EQ(nullptr, rebuilt.changes.tryGet("insert_distributed_sync"))
        << "an override written through an alias of the reset setting survived: "
        << backup_query->formatWithSecretsOneLine();

    const auto * kept = rebuilt.changes.tryGet("max_block_size");
    ASSERT_NE(nullptr, kept) << "an unrelated override was dropped with it";
    EXPECT_EQ(Field(UInt64{1000}), *kept);
}

/// A reset custom setting must not arrive set on other hosts; the unrelated override is the control.
TEST(BackupSettingsDefault, BackupCopySettingsToQueryDropsAResetCustomSetting)
{
    const String query = "BACKUP TABLE t TO Disk('d', 'b') "
                         "SETTINGS SQL_x = 1, SQL_x = DEFAULT, max_threads = 4";
    MutableASTPtr holder;
    ASTBackupQuery * backup_query = parseBackupQuery(holder, query);
    ASSERT_NE(nullptr, backup_query) << "query: " << query;

    BackupSettings settings = BackupSettings::fromBackupQuery(*backup_query);
    settings.copySettingsToQuery(*backup_query);

    ASSERT_NE(nullptr, backup_query->settings);
    const auto & rebuilt = backup_query->settings->as<const ASTSetQuery &>();

    EXPECT_EQ(nullptr, rebuilt.changes.tryGet("SQL_x"))
        << "a reset custom setting arrives set on every other host: " << backup_query->formatWithSecretsOneLine();

    const auto * kept = rebuilt.changes.tryGet("max_threads");
    ASSERT_NE(nullptr, kept) << "an unrelated override was dropped with it";
    EXPECT_EQ(Field(UInt64{4}), *kept);
}

/// A `merge_tree_` setting is stored under the name that wrote it and a reset clears all its names, so all
/// their overrides are dropped.
TEST(BackupSettingsDefault, BackupCopySettingsToQueryDropsEveryNameOfAResetMergeTreeSetting)
{
    /// The first two names are one setting (`DECLARE_WITH_ALIAS`); `merge_tree_enable_block_offset_column`
    /// is the control.
    const String query = "BACKUP TABLE t TO Disk('d', 'b') SETTINGS "
                         "merge_tree_enable_block_number_column = 1, merge_tree_enable_block_offset_column = 1, "
                         "merge_tree_allow_experimental_block_number_column = DEFAULT";
    MutableASTPtr holder;
    ASTBackupQuery * backup_query = parseBackupQuery(holder, query);
    ASSERT_NE(nullptr, backup_query) << "query: " << query;

    BackupSettings settings = BackupSettings::fromBackupQuery(*backup_query);
    settings.copySettingsToQuery(*backup_query);

    ASSERT_NE(nullptr, backup_query->settings);
    const auto & rebuilt = backup_query->settings->as<const ASTSetQuery &>();

    EXPECT_EQ(nullptr, rebuilt.changes.tryGet("merge_tree_enable_block_number_column"))
        << "the reset setting's other name arrives set on every other host: "
        << backup_query->formatWithSecretsOneLine();
    EXPECT_EQ(nullptr, rebuilt.changes.tryGet("merge_tree_allow_experimental_block_number_column"))
        << "rebuilt: " << backup_query->formatWithSecretsOneLine();

    const auto * kept = rebuilt.changes.tryGet("merge_tree_enable_block_offset_column");
    ASSERT_NE(nullptr, kept) << "an unrelated MergeTree override was dropped with it";
    EXPECT_EQ(Field(UInt64{1}), *kept);
}

/// The RESTORE twin: `restore_uuid` is generated after parsing like `backup_uuid`.
TEST(BackupSettingsDefault, RestoreCopySettingsToQueryForwardsNoReset)
{
    const String query = "RESTORE TABLE t FROM Disk('d', 'b') "
                         "SETTINGS max_execution_time = 10, max_execution_time = DEFAULT, restore_uuid = DEFAULT";
    MutableASTPtr holder;
    ASTBackupQuery * restore_query = parseBackupQuery(holder, query);
    ASSERT_NE(nullptr, restore_query) << "query: " << query;

    RestoreSettings settings = RestoreSettings::fromRestoreQuery(*restore_query);
    const UUID assigned_uuid = UUIDHelpers::generateV4();
    settings.restore_uuid = assigned_uuid;

    settings.copySettingsToQuery(*restore_query);

    ASSERT_NE(nullptr, restore_query->settings);
    const auto & rebuilt = restore_query->settings->as<const ASTSetQuery &>();
    EXPECT_TRUE(rebuilt.default_settings.empty())
        << "the per-host text must contain no `= DEFAULT`, got: " << restore_query->formatWithSecretsOneLine();
    EXPECT_EQ(String::npos, restore_query->formatWithSecretsOneLine().find("DEFAULT"))
        << "a parser without this fix rejects a `= DEFAULT` item that follows a comma";

    EXPECT_EQ(nullptr, rebuilt.changes.tryGet("max_execution_time"))
        << "the core reset or the override it cancels arrives on the receiver: "
        << restore_query->formatWithSecretsOneLine();

    const auto * uuid_change = rebuilt.changes.tryGet("restore_uuid");
    ASSERT_NE(nullptr, uuid_change) << "the generated restore_uuid was not emitted";
    EXPECT_EQ(assigned_uuid, SettingFieldOptionalUUID{*uuid_change}.value)
        << "the generated restore_uuid was discarded";
}

/// Hosts older than this fix parse a creation mode only from a String or a UInt64, so the initiator must forward a String.
TEST(BackupSettingsDefault, RestoreCopySettingsToQueryForwardsCreationModesAsStrings)
{
    const String queries[] = {
        "RESTORE TABLE t FROM Disk('d', 'b') SETTINGS create_table = 'must-exist', create_database = 'create', "
        "create_access = 'create', create_function = 'create', create_named_collection = 'create', "
        "create_workloads_and_resources = 'create', create_handler = 'create'",
        "RESTORE TABLE t FROM Disk('d', 'b') SETTINGS create_table = false, create_database = true, "
        "create_access = true, create_function = true, create_named_collection = true, "
        "create_workloads_and_resources = true, create_handler = true"};
    const std::pair<const char *, const char *> expected[] = {
        {"create_table", "must-exist"}, {"create_database", "create"}, {"create_access", "create"},
        {"create_function", "create"}, {"create_named_collection", "create"}, {"create_workloads_and_resources", "create"},
        {"create_handler", "create"}};

    for (const auto & query : queries)
    {
        SCOPED_TRACE(query);
        MutableASTPtr holder;
        ASTBackupQuery * restore_query = parseBackupQuery(holder, query);
        ASSERT_NE(nullptr, restore_query);

        RestoreSettings settings = RestoreSettings::fromRestoreQuery(*restore_query);
        settings.copySettingsToQuery(*restore_query);

        ASSERT_NE(nullptr, restore_query->settings);
        const auto & rebuilt = restore_query->settings->as<const ASTSetQuery &>();
        for (const auto & [name, value] : expected)
        {
            const auto * change = rebuilt.changes.tryGet(name);
            ASSERT_NE(nullptr, change) << name << " was not forwarded: " << restore_query->formatWithSecretsOneLine();
            EXPECT_EQ(Field(String(value)), *change) << name << ": " << restore_query->formatWithSecretsOneLine();
        }

        const String forwarded = restore_query->formatWithSecretsOneLine();
        MutableASTPtr reparsed_holder;
        ASTBackupQuery * reparsed = parseBackupQuery(reparsed_holder, forwarded);
        ASSERT_NE(nullptr, reparsed) << "forwarded: " << forwarded;
        RestoreSettings received = RestoreSettings::fromRestoreQuery(*reparsed);
        EXPECT_EQ(RestoreTableCreationMode::kMustExist, received.create_table);
        EXPECT_EQ(RestoreDatabaseCreationMode::kCreate, received.create_database);
        EXPECT_EQ(RestoreAccessCreationMode::kCreate, received.create_access);
        EXPECT_EQ(RestoreUDFCreationMode::kCreate, received.create_function);
        EXPECT_EQ(RestoreNamedCollectionCreationMode::kCreate, received.create_named_collection);
        EXPECT_EQ(RestoreWorkloadsAndResourcesCreationMode::kCreate, received.create_workloads_and_resources);
        EXPECT_EQ(RestoreHandlerCreationMode::kCreate, received.create_handler);
    }
}

/// The parsed `async`, which decides whether the client waits: the last value wins, as in `SET`; a string converts as the
/// Bool field does; `= DEFAULT` gives the default, false.
TEST(BackupSettingsDefault, AsyncIsTheLastValueUnlessReset)
{
    struct Case
    {
        const char * settings;
        bool expected;
    };

    const Case cases[] = {
        {"async = 0, async = 1", true},
        {"async = 1, async = 0", false},
        {"async = 1, async = 1", true},
        {"async = '1'", true},
        {"async = 'true'", true},
        {"async = '0'", false},
        {"async = 1", true},
        {"async = 0", false},
        {"async = 1, async = DEFAULT", false},
        {"async = DEFAULT, async = 1", false},
        {"max_execution_time = 1", false},
    };

    for (const auto & test_case : cases)
    {
        SCOPED_TRACE(test_case.settings);

        MutableASTPtr backup_holder;
        ASTBackupQuery * backup_query
            = parseBackupQuery(backup_holder, String("BACKUP TABLE t TO Disk('d', 'b') SETTINGS ") + test_case.settings);
        ASSERT_NE(nullptr, backup_query);
        EXPECT_EQ(test_case.expected, BackupSettings::fromBackupQuery(*backup_query).async);

        MutableASTPtr restore_holder;
        ASTBackupQuery * restore_query
            = parseBackupQuery(restore_holder, String("RESTORE TABLE t FROM Disk('d', 'b') SETTINGS ") + test_case.settings);
        ASSERT_NE(nullptr, restore_query);
        EXPECT_EQ(test_case.expected, RestoreSettings::fromRestoreQuery(*restore_query).async);
    }
}
