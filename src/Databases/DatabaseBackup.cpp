#include <base/pathToString.h>
#include <Databases/DatabaseBackup.h>

#include <filesystem>

#include <boost/algorithm/string.hpp>
#include <fmt/ranges.h>

#include <Poco/Util/LayeredConfiguration.h>

#include <Common/HiddenSecret.h>
#include <Common/escapeForFileName.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>
#include <Common/ThreadPool.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/setThreadName.h>
#include <Common/typeid_cast.h>

#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <Core/Settings.h>
#include <Core/UUID.h>

#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ParserCreateQuery.h>

#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/IStorage.h>
#include <Storages/StorageFactory.h>

#include <Interpreters/Context.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Interpreters/NormalizeSelectWithUnionQueryVisitor.h>
#include <Interpreters/SelectIntersectExceptQueryVisitor.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Interpreters/SecretArgumentsRegistry.h>

#include <Storages/ObjectStorage/S3/S3SecretArguments.h>
#include <Common/maskURIPassword.h>

#include <Access/ContextAccess.h>

#include <Backups/BackupFactory.h>
#include <Backups/BackupUtils.h>
#include <Backups/BackupInfo.h>
#include <Backups/BackupPathUtils.h>
#include <Backups/BackupMetadataFinder.h>
#include <Core/SettingsFields.h>
#include <IO/ReadBufferFromString.h>
#include <cmath>
#include <limits>

#include <Disks/DiskBackup.h>
#include <Disks/IDisk.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/StoragePolicy.h>

#include <Databases/DatabaseFactory.h>
#include <Databases/TablesLoader.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/LoadingStrictnessLevel.h>


namespace CurrentMetrics
{
    extern const Metric DatabaseBackupThreads;
    extern const Metric DatabaseBackupThreadsActive;
    extern const Metric DatabaseBackupThreadsScheduled;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsSetOperationMode except_default_mode;
    extern const SettingsSetOperationMode intersect_default_mode;
    extern const SettingsSetOperationMode union_default_mode;
}

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_FILE_NAME;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_SETTING;
    extern const int CANNOT_GET_CREATE_TABLE_QUERY;
    extern const int CANNOT_PARSE_NUMBER;
    extern const int BACKUP_METADATA_MISMATCH;
    extern const int ACCESS_DENIED;
    extern const int ENGINE_REQUIRED;
}

namespace
{

class DiskBackupConfiguration : public Poco::Util::LayeredConfiguration
{
public:
    DiskBackupConfiguration()
        : Poco::Util::LayeredConfiguration()
    {}
};

constexpr std::string_view backup_metadata_sha256_setting = "backup_metadata_sha256";

[[nodiscard]] String formatBackupChain(const VectorWithMemoryTracking<String> & chain)
{
    return fmt::format("{}", fmt::join(chain, ","));
}

[[nodiscard]] bool isSHA256(std::string_view digest)
{
    return digest.size() == 64 && std::ranges::all_of(digest, [](char c) { return isNumericASCII(c) || (c >= 'a' && c <= 'f'); });
}

constexpr std::string_view shard_num_in_backup_setting = "shard_num_in_backup";
constexpr std::string_view replica_num_in_backup_setting = "replica_num_in_backup";

[[nodiscard]] bool isBackupDatabaseSetting(std::string_view name)
{
    return name == backup_metadata_sha256_setting || name == shard_num_in_backup_setting || name == replica_num_in_backup_setting;
}

[[nodiscard]] VectorWithMemoryTracking<String> parsePinnedBackupChain(const Field & value)
{
    if (value.getType() != Field::Types::String)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting `{}` must be a string", backup_metadata_sha256_setting);

    VectorWithMemoryTracking<String> chain;
    boost::split(chain, value.safeGet<String>(), boost::is_any_of(","));
    if (!std::ranges::all_of(chain, isSHA256))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Setting `{}` must list the SHA-256 of the metadata of the backup and of its base backups in lowercase hex, "
            "separated by commas",
            backup_metadata_sha256_setting);
    return chain;
}

[[nodiscard]] UInt64 parseBackupSelector(const SettingChange & change)
{
    if (change.shorthand)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} requires a value", change.name);
    /// Truncation or overflow could select a different backup source.
    if (change.value.getType() == Field::Types::Float64)
    {
        auto value = change.value.safeGet<Float64>();
        if (!std::isfinite(value) || std::trunc(value) != value)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} must be an integer", change.name);
    }
    if (change.value.getType() == Field::Types::String)
    {
        const auto & text = change.value.safeGet<String>();
        ReadBufferFromString buffer(text);
        UInt64 number = 0;
        readIntText<ReadIntTextCheckOverflow::CHECK_OVERFLOW>(number, buffer);
        if (!buffer.eof())
        {
            UInt64 multiplier = parseWithSizeSuffix<UInt64>("1" + text.substr(buffer.count()));
            if (number > std::numeric_limits<UInt64>::max() / multiplier)
                throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Overflow while parsing a number");
        }
    }
    return SettingFieldUInt64(change.value).value;
}

/// Fills the selectors and the pinned chain of `config` from the `SETTINGS` of the definition.
void parseBackupSettings(const ASTStorage & storage, DatabaseBackup::Configuration & config)
{
    if (!storage.settings)
        return;

    /// `SETTINGS name = DEFAULT` and `param_x = ...` are not in `changes`, and would be silently dropped.
    const auto & settings = *storage.settings;
    if (!settings.default_settings.empty())
    {
        const auto & name = *settings.default_settings.begin();
        if (!isBackupDatabaseSetting(name))
            throw Exception(ErrorCodes::UNKNOWN_SETTING, "Unknown setting `{}` of a `Backup` database", name);
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "DEFAULT is not supported for setting `{}` of a `Backup` database", name);
    }
    if (!settings.query_parameters.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Query parameters are not supported in the settings of a `Backup` database");

    for (const auto & change : settings.changes)
    {
        if (!isBackupDatabaseSetting(change.name))
            throw Exception(ErrorCodes::UNKNOWN_SETTING, "Unknown setting `{}` of a `Backup` database", change.name);
        if (change.name == backup_metadata_sha256_setting)
        {
            if (std::ranges::count(settings.changes, change.name, &SettingChange::name) > 1)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting `{}` of a `Backup` database is given more than once", change.name);
            config.pinned_backup_chain = parsePinnedBackupChain(change.value);
            continue;
        }

        config.has_selectors = true;
        if (change.name == shard_num_in_backup_setting)
            config.shard_num_in_backup = parseBackupSelector(change);
        else
            config.replica_num_in_backup = parseBackupSelector(change);
    }
}

/// The SHA-256 of the metadata of `backup` and of its base backups, `backup` first.
[[nodiscard]] VectorWithMemoryTracking<String> getBackupChain(const IBackup & backup)
{
    BackupUtils::openBaseBackups(backup);
    VectorWithMemoryTracking<String> chain{backup.getMetadataSHA256()};
    for (auto base_backup = backup.getBaseBackup(); base_backup; base_backup = base_backup->getBaseBackup())
        chain.push_back(base_backup->getMetadataSHA256());
    return chain;
}

/// `chain` is `getBackupChain(backup)`. The locator is not named in the message: it can carry credentials.
void checkPinnedBackupChain(const VectorWithMemoryTracking<String> & pinned, const VectorWithMemoryTracking<String> & chain, const IBackup & backup)
{
    if (pinned == chain)
        return;

    VectorWithMemoryTracking<String> uuids{toString(backup.getUUID())};
    for (auto base_backup = backup.getBaseBackup(); base_backup; base_backup = base_backup->getBaseBackup())
        uuids.push_back(toString(base_backup->getUUID()));
    throw Exception(ErrorCodes::BACKUP_METADATA_MISMATCH,
        "The destination of the `Backup` database holds the backups {} (the backup first, then its base backups) with metadata "
        "of SHA-256 {}, but its definition pins {} (setting `{}`): the backups or their metadata were changed. To read the "
        "backups the destination holds now, create the database again without this setting",
        fmt::join(uuids, ","), formatBackupChain(chain), formatBackupChain(pinned), backup_metadata_sha256_setting);
}

/// Every open replaces the policy with this name (see `beforeLoadingMetadata`), so a policy left by an earlier database
/// with the same name is never reused. The name has to come out identical on every open of the same database: policies
/// cannot be removed, so a new name on each open would keep every earlier backup registered until restart. Fields are
/// length-prefixed to keep their boundaries unambiguous.
String buildStoragePolicyName(const String & local_database_name, const DatabaseBackup::Configuration & config, const String & root)
{
    const std::string_view backup_info_string = config.backup_info;

    SipHash hash;
    hash.update(local_database_name.size());
    hash.update(local_database_name);
    hash.update(config.database_name.size());
    hash.update(config.database_name);
    hash.update(backup_info_string.size());
    hash.update(backup_info_string);
    hash.update(config.shard_num_in_backup);
    hash.update(config.replica_num_in_backup);
    hash.update(root.size());
    hash.update(root);

    return fmt::format("__database_backup_config_{}", getSipHash128AsHexString(hash));
}

/// The deprecated syntax `MergeTree(date, key, granularity)` has no clauses after the engine and does not accept SETTINGS.
bool hasDeprecatedMergeTreeSyntax(const ASTStorage & storage)
{
    return storage.engine->arguments && !storage.engine->arguments->children.empty() && !storage.isExtendedStorageDefinition();
}

void updateCreateQueryWithDatabaseBackupStoragePolicy(
    ASTCreateQuery * create_query, const String & local_database_name, const DatabaseBackup::Configuration & config, const String & root)
{
    auto * storage = create_query->storage;

    bool is_replicated_or_shared_engine = false;
    auto engine = make_intrusive<ASTFunction>();

    static constexpr std::string_view replicated_engine_prefix = "Replicated";

    static constexpr std::string_view shared_engine_prefix = "Shared";

    if (storage->engine->name.starts_with(replicated_engine_prefix))
    {
        is_replicated_or_shared_engine = true;
        engine->name = storage->engine->name.substr(replicated_engine_prefix.size());
    }
    else if (storage->engine->name.starts_with(shared_engine_prefix))
    {
        is_replicated_or_shared_engine = true;
        engine->name = storage->engine->name.substr(shared_engine_prefix.size());
    }
    else
    {
        engine->name = storage->engine->name;
    }

    /// Only one prefix is removed, so a name like `ReplicatedReplicatedMergeTree` still names a replicated engine.
    const auto & storages = StorageFactory::instance().getAllStorages();
    if (auto it = storages.find(engine->name); it != storages.end() && it->second.features.supports_replication)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table engine {} is not supported in Backup database", storage->engine->name);

    /// Add old engine's arguments
    auto args = make_intrusive<ASTExpressionList>();

    if (storage->engine->arguments)
    {
        /// Ignore first two arguments for replicated engine, unless the backup already stripped them
        const auto & engine_args = storage->engine->arguments->children;
        auto is_string_literal = [](const ASTPtr & arg)
        {
            const auto * literal = arg->as<ASTLiteral>();
            return literal && literal->value.getType() == Field::Types::String;
        };
        bool has_keeper_args = is_replicated_or_shared_engine && engine_args.size() >= 2 && is_string_literal(engine_args[0])
            && is_string_literal(engine_args[1]);
        size_t i = has_keeper_args ? 2 : 0;
        for (; i < engine_args.size(); ++i)
            args->children.push_back(engine_args[i]->clone());
    }

    engine->arguments = std::move(args);
    engine->setNoEmptyArgs(true);

    /// Set new engine for the old query
    create_query->storage->set(create_query->storage->engine, engine->clone());

    ASTSetQuery * settings = storage->settings;

    if (settings)
    {
        while (settings->changes.removeSetting("disk"))
            ;

        while (settings->changes.removeSetting("storage_policy"))
            ;
    }
    else
    {
        auto settings_ast = make_intrusive<ASTSetQuery>();
        settings_ast->is_standalone = false;
        storage->set(storage->settings, settings_ast);
        settings = storage->settings;
    }

    auto storage_policy_name = buildStoragePolicyName(local_database_name, config, root);
    settings->changes.setSetting("storage_policy", Field(storage_policy_name));
}

}

DatabaseBackup::DatabaseBackup(const String & name_, const String & metadata_path_, const Configuration & config_, ContextPtr context_)
    : DatabaseOrdinary(
        name_,
        metadata_path_,
        pathToGenericString(DatabaseCatalog::getDataDirPath(name_) / ""),
        "DatabaseBackup(" + name_ + ")",
        context_)
    , config(config_)
{
}

void DatabaseBackup::createTable(
    ContextPtr,
    const String &,
    const StoragePtr &,
    const ASTPtr &)
{
    throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "CREATE TABLE is not supported for Backup database");
}

StoragePtr DatabaseBackup::detachTable(ContextPtr, const String &)
{
    throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "DETACH TABLE is not supported for Backup database");
}

void DatabaseBackup::detachTablePermanently(ContextPtr, const String &)
{
    throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "DETACH TABLE is not supported for Backup database");
}

void DatabaseBackup::dropTable(
    ContextPtr,
    const String &,
    bool)
{
    throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "DROP TABLE is not supported for Backup database");
}

void DatabaseBackup::renameTable(
    ContextPtr,
    const String &,
    IDatabase &,
    const String &,
    bool,
    bool)
{
    throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "RENAME TABLE is not supported for Backup database");
}

void DatabaseBackup::alterTable(ContextPtr, const StorageID &, const StorageInMemoryMetadata &, const bool)
{
    throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "ALTER TABLE is not supported for Backup database");
}

void DatabaseBackup::beforeLoadingMetadata(ContextMutablePtr local_context, LoadingStrictnessLevel mode)
{
    DatabaseOrdinary::beforeLoadingMetadata(local_context, mode);

    BackupFactory::CreateParams backup_open_params;
    backup_open_params.open_mode = IBackup::OpenMode::READ;
    backup_open_params.context = getContext();
    backup_open_params.backup_info = BackupInfo::fromString(config.backup_info);
    backup_open_params.download_packs = false;

    try
    {
        auto opened_backup = BackupFactory::instance().createBackup(backup_open_params);
        /// Opens the base backups now, also for a database without the pin, rather than on the first read of a file
        /// stored in one of them: that read happens while the tables load, where an unavailable base backup fails
        /// the server start or leaves the tables empty.
        auto chain = getBackupChain(*opened_backup);
        /// The locator is resolved again here, with no user, so it can name other backups than the authorized ones:
        /// a re-pointed named collection, a backup created again at the same path, or a `.backup` written over.
        if (!config.pinned_backup_chain.empty())
            checkPinnedBackupChain(config.pinned_backup_chain, chain, *opened_backup);
        roots = BackupMetadataFinder::selectRootPaths(*opened_backup, config.shard_num_in_backup, config.replica_num_in_backup,
            BackupMetadataFinder::SelectionPolicy::RequireUnique);
        backup = std::move(opened_backup);
    }
    catch (...)
    {
        if (!isLoadingFromExistingMetadata(mode))
            throw;

        /// It's server startup: do not prevent the server from starting if the backup or one of its
        /// base backups is unavailable (e.g. the backup files were removed or the underlying storage is
        /// inaccessible). The database is loaded without any tables; restart the server once
        /// the backup becomes available again to access its tables.
        tryLogCurrentException(
            log,
            fmt::format("Cannot load backup database {}, it will be loaded without tables", backQuoteIfNeed(getDatabaseName())));
        backup = nullptr;
        roots.clear();
        return;
    }

    for (const auto & root : roots)
    {
        auto storage_policy_name = buildStoragePolicyName(getDatabaseName(), config, root);

        /// The data of the root is under the same root, without its leading `/`.
        std::string_view relative_root = root;
        while (relative_root.starts_with('/'))
            relative_root.remove_prefix(1);

        DiskBackup::PathPrefixReplacement path_prefix_replacement;
        path_prefix_replacement.from = data_path;
        path_prefix_replacement.to = joinBackupPath(relative_root, pathToGenericString(DatabaseCatalog::getDataDirPath(config.database_name) / ""));

        DiskBackupConfiguration disk_backup_config;

        auto disk = std::make_shared<DiskBackup>(backup, std::move(path_prefix_replacement), disk_backup_config, "");
        auto volume = std::make_shared<SingleDiskVolume>("_volume_backup_disk", disk);

        static constexpr double move_factor_for_single_disk_volume = 0.0;
        {
            std::lock_guard lock(registered_storage_policies_mutex);
            registered_storage_policies.insert(storage_policy_name);
        }
        /// Replaced, not reused: a policy left by an earlier open of a database with this name wraps the backups that open
        /// read, which can differ from the ones opened now.
        getContext()->addOrReplaceTemporaryStoragePolicy(
            std::make_shared<StoragePolicy>(storage_policy_name, Volumes{volume}, move_factor_for_single_disk_volume));
    }
}

bool DatabaseBackup::hasRegisteredStoragePolicy(const String & storage_policy_name) const
{
    std::lock_guard lock(registered_storage_policies_mutex);
    return registered_storage_policies.contains(storage_policy_name);
}

void DatabaseBackup::loadTablesMetadata(ContextPtr local_context, ParsedTablesMetadata & metadata, bool is_startup)
{
    if (!backup)
    {
        /// The backup or one of its base backups could not be opened on server startup (see beforeLoadingMetadata).
        /// Load the database without any tables instead of failing the whole server.
        if (is_startup)
            return;

        throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup is not initialized");
    }

    /// All definitions are read before any is published: on server startup a failure to read one loads the
    /// database without tables, and the definitions read before it must not load either.
    ParsedTablesMetadata database_metadata;
    try
    {
        readTablesMetadata(local_context, database_metadata);
    }
    catch (...)
    {
        if (!is_startup)
            throw;

        tryLogCurrentException(
            log,
            fmt::format("Cannot read the table definitions of database {} from the backup, it will be loaded without tables",
                backQuoteIfNeed(getDatabaseName())));
        return;
    }

    size_t dictionaries_in_database = database_metadata.total_dictionaries;
    size_t tables_in_database = database_metadata.parsed_tables.size() - dictionaries_in_database;

    {
        std::lock_guard lock{table_name_to_create_query_mutex};
        for (const auto & [qualified_name, table_metadata] : database_metadata.parsed_tables)
            table_name_to_create_query[qualified_name.table] = table_metadata.ast;
    }

    {
        std::lock_guard lock{metadata.mutex};
        metadata.parsed_tables.merge(database_metadata.parsed_tables);
        metadata.total_dictionaries += dictionaries_in_database;
    }

    LOG_INFO(log, "Metadata processed, database {} has {} tables and {} dictionaries in total.",
        getDatabaseName(), tables_in_database, dictionaries_in_database);
}

void DatabaseBackup::readTablesMetadata(ContextPtr local_context, ParsedTablesMetadata & database_metadata) const
{
    std::map<String, String> metadata_files;
    for (const auto & root : roots)
    {
        auto tables_files = backup->listFiles(joinBackupPath(root, "metadata", escapeForFileName(config.database_name)), false);
        for (const auto & file_name : tables_files)
        {
            /// For '.svn', '.gitignore' directory and similar.
            if (file_name.at(0) == '.')
                continue;

            /// There are .sql.bak files - skip them.
            if (endsWith(file_name, ".sql.bak"))
            {
                continue;
            }

            /// Permanently detached table flag
            if (endsWith(file_name, ".sql.detached"))
            {
                continue;
            }

            if (endsWith(file_name, ".sql.tmp_drop"))
            {
                /// There are files that we tried to delete previously
                continue;
            }
            else if (endsWith(file_name, ".sql.tmp"))
            {
                /// There are files .sql.tmp
                continue;
            }
            else if (endsWith(file_name, ".sql"))
            {
                /// The required files have names like `table_name.sql`
                metadata_files.try_emplace(file_name, root);
            }
            else
            {
                throw Exception(ErrorCodes::INCORRECT_FILE_NAME, "Incorrect file extension: {} in metadata directory {}", file_name, getMetadataPath());
            }
        }
    }

    /// NOTE No concurrent writes are possible during database loading
    const std::string current_database_name = TSA_SUPPRESS_WARNING_FOR_READ(database_name);

    auto process_metadata_file = [&database_metadata, &current_database_name, local_context, this](const auto & entry)
    {
        const auto & [file_name, root] = entry;
        /// A name inside the backup, which is `/`-separated on every platform, so it is assembled as a string:
        /// `std::filesystem::path` would join it with `\` on Windows.
        const String metadata_file_path = joinBackupPath(root, "metadata", escapeForFileName(config.database_name), file_name);

        try
        {
            auto buffer = backup->readFile(metadata_file_path);

            String query;
            readStringUntilEOF(query, *buffer);

            /// We do not pass logger here, because we do not want to log warnings about backup metadata files
            /// containing both UUID and table name, this is expected
            auto ast = DatabaseOnDisk::parseQueryFromMetadata({}, local_context, metadata_file_path, query);
            if (!ast)
                return;

            FunctionNameNormalizer::visit(ast.get());

            auto * create_query = ast->as<ASTCreateQuery>();

            create_query->attach = true;
            create_query->setDatabase(current_database_name);
            create_query->uuid = UUIDHelpers::Nil;

            if (!create_query->storage)
            {
                LOG_INFO(log, "Skipping table {} with no storage.", create_query->getTable());
                return;
            }

            if (!create_query->storage->engine)
                throw Exception(ErrorCodes::ENGINE_REQUIRED,
                    "Table {} has a storage definition without an engine", create_query->getTable());

            if (!create_query->storage->engine->name.ends_with("MergeTree"))
            {
                LOG_INFO(log, "Skipping table {} with engine {}. Only MergeTree engine is supported.",
                    create_query->getTable(), create_query->storage->engine->name);
                return;
            }

            if (hasDeprecatedMergeTreeSyntax(*create_query->storage))
            {
                LOG_INFO(log, "Skipping table {} with deprecated syntax of engine {}. Only extended syntax is supported.",
                    create_query->getTable(), create_query->storage->engine->name);
                return;
            }

            updateCreateQueryWithDatabaseBackupStoragePolicy(create_query, current_database_name, config, root);

            {
                SelectIntersectExceptQueryVisitor::Data data{local_context->getSettingsRef()[Setting::intersect_default_mode], local_context->getSettingsRef()[Setting::except_default_mode]};
                SelectIntersectExceptQueryVisitor{data}.visit(ast);
            }
            {
                NormalizeSelectWithUnionQueryVisitor::Data data{local_context->getSettingsRef()[Setting::union_default_mode]};
                NormalizeSelectWithUnionQueryVisitor{data}.visit(ast);
            }

            QualifiedTableName qualified_name{current_database_name, create_query->getTable()};

            std::lock_guard lock{database_metadata.mutex};
            database_metadata.parsed_tables[qualified_name] = ParsedTableMetadata{metadata_file_path, ast};
            database_metadata.total_dictionaries += create_query->is_dictionary;
        }
        catch (Exception & e)
        {
            e.addMessage("Cannot parse definition from metadata file " + metadata_file_path);
            throw;
        }
    };

    /// Read and parse metadata in parallel
    ThreadPool pool(CurrentMetrics::DatabaseBackupThreads, CurrentMetrics::DatabaseBackupThreadsActive, CurrentMetrics::DatabaseBackupThreadsScheduled);

    {
        /// Note that we pass iterators by value (always fine) and process_metadata_file by reference
        /// process_metadata_file is ok since a) it outlives runner and b) it captures by reference only things that outlive runner
        ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::DATABASE_BACKUP);
        const auto batch_size = metadata_files.size() / pool.getMaxThreads() + 1;

        for (auto it = metadata_files.begin(); it != metadata_files.end();)
        {
            auto end = std::next(it, std::min(batch_size, static_cast<size_t>(std::distance(it, metadata_files.end()))));
            runner.enqueueAndKeepTrack([it, end, &process_metadata_file]() mutable
                {
                    for (auto current = it; current != end; ++current)
                        process_metadata_file(*current);
                },
                Priority{},
                getContext()->getSettingsRef()[Setting::lock_acquire_timeout].totalMicroseconds());
            it = end;
        }
        runner.waitForAllToFinishAndRethrowFirstError();
    }
}

ASTPtr DatabaseBackup::getCreateQueryFromMetadata(const String & table_name, bool throw_on_error) const
{
    std::lock_guard lock{table_name_to_create_query_mutex};

    auto it = table_name_to_create_query.find(table_name);
    if (it == table_name_to_create_query.end())
    {
        if (throw_on_error)
            throw Exception(ErrorCodes::CANNOT_GET_CREATE_TABLE_QUERY, "Table {} does not exist", table_name);

        return {};
    }

    auto create_query = it->second->clone();

    auto & create_query_typed = create_query->as<ASTCreateQuery &>();
    create_query_typed.attach = false;
    rewriteStoredDataTypes(create_query_typed);
    create_query_typed.setDatabase(getDatabaseName());

    return create_query;
}

ASTPtr DatabaseBackup::getCreateDatabaseQueryImpl() const
{
    const auto & settings = getContext()->getSettingsRef();

    /// The locator is emitted as the function it is, not as a string literal holding its text: this
    /// definition is what `ALTER DATABASE ... MODIFY COMMENT` writes back into the metadata file, and
    /// the load path parses the second argument with `BackupInfo::fromAST`, which takes a function.
    String query = fmt::format("CREATE DATABASE {} ENGINE = Backup({}, {})",
        backQuoteIfNeed(database_name), quoteString(config.database_name), config.backup_info);
    if (config.has_selectors || !config.pinned_backup_chain.empty())
    {
        Strings engine_settings;
        if (config.has_selectors)
            engine_settings.push_back(fmt::format("shard_num_in_backup = {}, replica_num_in_backup = {}", config.shard_num_in_backup, config.replica_num_in_backup));
        if (!config.pinned_backup_chain.empty())
            engine_settings.push_back(fmt::format("{} = {}", backup_metadata_sha256_setting, quoteString(formatBackupChain(config.pinned_backup_chain))));
        query += fmt::format(" SETTINGS {}", fmt::join(engine_settings, ", "));
    }

    ParserCreateQuery parser;
    ASTPtr ast = parseQuery(parser,
        query.data(),
        query.data() + query.size(),
        "",
        0,
        settings[Setting::max_parser_depth],
        settings[Setting::max_parser_backtracks]);

    if (!comment.empty())
    {
        auto & ast_create_query = ast->as<ASTCreateQuery &>();
        ast_create_query.set(ast_create_query.comment, make_intrusive<ASTLiteral>(comment));
    }

    return ast;
}

std::vector<std::pair<ASTPtr, StoragePtr>> DatabaseBackup::getTablesForBackup(const FilterByNameFunction &, const ContextPtr &) const
{
    return {};
}

namespace
{

DatabaseBackup::Configuration parseArguments(ASTs engine_args, ContextPtr, bool allow_locator_in_string_literal)
{
    if (engine_args.size() != 2)
        throw Exception::createRuntime(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "DatabaseBackup must have 2 arguments: database_name, backup_configuration");

    DatabaseBackup::Configuration result;

    /// `checkAndGetLiteralArgument` formats the argument it rejects, and a locator written in this
    /// position would format its credentials in plaintext.
    try
    {
        result.database_name = checkAndGetLiteralArgument<String>(engine_args[0], "database_name");
    }
    catch (const Exception &)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument 'database_name' must be a string literal");
    }

    /** A locator held in a string literal (`Backup('db', 'File(\'backup.zip\')')`) is the form that
      * metadata rewritten by an older server carries, so it has to keep loading - a server that cannot
      * parse its own metadata does not start at all.
      *
      * Only there: in a statement a user writes the locator must be the function it is, because that is
      * the form `FunctionSecretArgumentsFinder` knows how to redact, and a quoted one would carry its
      * credentials verbatim into `query_log`, `SHOW PROCESSLIST` and the distributed DDL payload.
      */
    if (allow_locator_in_string_literal)
    {
        if (const auto * locator = engine_args[1]->as<ASTLiteral>(); locator && locator->value.getType() == Field::Types::String)
        {
            result.backup_info = locator->value.safeGet<String>();
            return result;
        }
    }

    /// A locator held in a string literal is exactly the text that can carry credentials, and a rejection
    /// message reaches the error log and the `exception` column of `query_log`, so name the accepted form
    /// here rather than the text given.
    if (!engine_args[1]->as<ASTFunction>())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Expected function as the backup destination of a `Backup` database. It must be spelled as the "
            "function it is, such as `File('backup')` or `S3(...)`. The text given is not shown, because a "
            "destination held in a string literal cannot be redacted and may carry credentials");

    result.backup_info = BackupInfo::fromAST(*engine_args[1]).toString();

    return result;
}

}

VectorWithMemoryTracking<String> DatabaseBackup::parseAndAuthorizeLocator(const ASTStorage & storage, ContextPtr query_context)
{
    /** A locator that is not a function is refused right here rather than left to creation time.
      *
      * This preflight is the last point that still runs as the real user, and the creation it would
      * otherwise rely on does not always run: `RESTORE DATABASE` issues `CREATE DATABASE IF NOT EXISTS`,
      * which returns from `InterpreterCreateQuery::createDatabase` before `DatabaseFactory::get` when the
      * target database already exists. With `allow_different_database_def = 1` the definition mismatch is
      * waived as well, so a manifest an older server left holding a quoted locator would pass through the
      * whole restore with its embedded source never authorized, while the function form of the same
      * manifest is checked.
      *
      * Only `parseArguments` may formulate the refusal: the offending text can carry credentials and must
      * not be echoed.
      */
    ASTs engine_args;
    if (storage.engine->arguments)
        engine_args = storage.engine->arguments->children;
    auto config = parseArguments(engine_args, query_context, /*allow_locator_in_string_literal=*/ false);
    parseBackupSettings(storage, config);
    return authorizeBackup(config, query_context);
}

VectorWithMemoryTracking<String> DatabaseBackup::authorizeBackup(const Configuration & config, ContextPtr query_context)
{
    /// The database opens the backup and its base backups later with its own context, which checks nothing.
    BackupFactory::CreateParams backup_open_params;
    backup_open_params.open_mode = IBackup::OpenMode::READ;
    backup_open_params.context = query_context;
    backup_open_params.backup_info = BackupInfo::fromString(config.backup_info);
    /// Only a new definition is authorized here, so its locator is checked like the one of a `BACKUP` or `RESTORE` query.
    BackupFactory::instance().checkNewLocator(backup_open_params.backup_info, query_context);
    auto opened_backup = BackupFactory::instance().createBackup(backup_open_params);
    auto chain = getBackupChain(*opened_backup);
    if (!config.pinned_backup_chain.empty())
        checkPinnedBackupChain(config.pinned_backup_chain, chain, *opened_backup);
    return chain;
}

void DatabaseBackup::pinBackupChain(ASTStorage & storage, const VectorWithMemoryTracking<String> & chain)
{
    if (!storage.settings)
    {
        auto settings = make_intrusive<ASTSetQuery>();
        settings->is_standalone = false;
        storage.set(storage.settings, settings);
    }
    storage.settings->changes.setSetting(backup_metadata_sha256_setting, Field(formatBackupChain(chain)));
}

bool DatabaseBackup::tryRemovePinnedBackupChain(ASTCreateQuery & create)
{
    auto * storage = create.storage;
    if (!storage || !storage->engine || storage->engine->name != "Backup" || !storage->settings)
        return false;
    if (!storage->settings->changes.removeSetting(backup_metadata_sha256_setting))
        return false;
    if (storage->settings->changes.empty())
        storage->reset(storage->settings);
    return true;
}

bool DatabaseBackup::hasBuiltinSetting(std::string_view name)
{
    return isBackupDatabaseSetting(name);
}

void DatabaseBackup::checkStoragePolicyOwner(const IStoragePolicy & storage_policy, const StorageID & table_id)
{
    const auto disks = storage_policy.getDisks();
    if (std::ranges::none_of(disks, [](const DiskPtr & disk) { return typeid_cast<const DiskBackup *>(disk.get()) != nullptr; }))
        return;

    if (!table_id.database_name.empty())
    {
        auto database = DatabaseCatalog::instance().tryGetDatabase(table_id.database_name);
        const auto * database_backup = typeid_cast<const DatabaseBackup *>(database.get());
        if (database_backup && database_backup->hasRegisteredStoragePolicy(storage_policy.getName()))
            return;
    }

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "The storage policy {} reads the backup of a `Backup` database, only the tables of that database can use it, not {}",
        backQuote(storage_policy.getName()),
        table_id.getNameForLogs());
}

namespace
{

void findBackupDatabaseSecretArguments(FunctionSecretArgumentsFinder & finder)
{
    const auto & function = finder.function;
    auto & result = finder.result;

    /// `Backup(database_name, locator)` is the only valid shape, a locator carrying credentials can be
    /// written in either position, and the query is formatted for logging before validation rejects it.
    if (function->arguments->size() != 2 || !function->arguments->at(0)->tryGetLiteralText(nullptr))
    {
        finder.maskEveryArgument();
        return;
    }

    auto storage_arg = function->arguments->at(1);
    auto storage_function = storage_arg->getFunction();

    /// A locator that is not a function - a string literal holding its text, or an expression - carries
    /// the destination as text this finder cannot parse, and that text can hold an access key, a secret
    /// access key or a presigned URL. The engine accepts such a locator only while replaying its own
    /// metadata, but a statement carrying it is formatted before the engine rejects it: by `PARALLEL WITH`,
    /// by the distributed DDL queue, and by `query_log`. Hide it whole rather than let it through verbatim.
    if (!storage_function)
    {
        result.start = 1;
        result.count = 1;
        result.replacement = HIDDEN_SECRET_LITERAL;
        result.quote_replacement = false;
        return;
    }

    /// The nested S3 destination is not recognized as an S3 engine when the formatter recurses into it,
    /// so its secrets must be masked here. Handle both forms:
    ///   Backup('', S3('url', 'access_key_id', 'secret_access_key' [, ...]))
    ///   Backup('', S3(named_collection, ..., secret_access_key = '...', session_token = '...', ...))
    /// by reconstructing the nested `S3(...)` with the secret arguments replaced by `[HIDDEN]`.
    if (storage_function->name() != "S3")
    {
        /// Judged by the backup engine's own rules: a locator they find a secret in holds a credential no rule
        /// below reconstructs, so it is hidden whole; its engine name and arity are not secrets.
        if (!SecretArgumentsRegistry::instance().find(ASTFunction::Kind::BACKUP_NAME, *storage_function).hasSecrets())
            return;

        std::string replacement = backQuoteIfNeed(storage_function->name()) + "(";
        for (size_t i = 0, size = storage_function->hasArguments() ? storage_function->arguments->size() : 0; i < size; ++i)
        {
            if (i > 0)
                replacement += ", ";
            replacement += HIDDEN_SECRET_LITERAL;
        }
        replacement += ")";

        result.start = 1;
        result.count = 1;
        result.replacement = std::move(replacement);
        result.quote_replacement = false;
        return;
    }

    if (!storage_function->hasArguments())
        return;

    const auto & nested_args = *storage_function->arguments;
    const bool is_named_collection = nested_args.size() >= 1 && nested_args.at(0)->isIdentifier();

    /// Count the positional arguments first (everything that is not `key = value` or a nested map):
    /// the visibility rule below depends on the total, mirroring `BackupInfo::fromAST`, which collects
    /// positionals independently of named overrides.
    size_t total_positionals = 0;
    bool has_headers = false;
    for (size_t i = 0; i < nested_args.size(); ++i)
    {
        const auto f = nested_args.at(i)->getFunction();
        if (f && boost::iequals(f->name(), "headers"))
            has_headers = true;
        if (f && (f->name() == "extra_credentials"
                  || (f->name() == "equals" && f->hasArguments() && f->arguments->size() == 2)))
            continue;
        ++total_positionals;
    }

    /// Named-collection locator: slot 0 is the collection and slot 1 the non-secret filename.
    /// Explicit-url locator: valid signatures have one positional (the url) or three (url,
    /// access_key_id, secret_access_key) with the secret at slot 2; any other count is invalid and
    /// the intended slots are unknowable, so everything after the url is hidden (fail closed).
    /// A `headers(...)` map makes it invalid as well: the engine accepts only `extra_credentials(...)`.
    const size_t first_hidden_slot = (is_named_collection || (total_positionals == 3 && !has_headers)) ? 2 : 1;

    std::string replacement = "S3(";
    bool has_secret = false;
    size_t positional_slot = 0;
    for (size_t i = 0; i < nested_args.size(); ++i)
    {
        if (i > 0)
            replacement += ", ";

        auto arg = nested_args.at(i);

        /// Named argument `key = value`.
        if (auto key_value = arg->getFunction();
            key_value && key_value->name() == "equals" && key_value->hasArguments() && key_value->arguments->size() == 2)
        {
            String key;
            if (key_value->arguments->at(0)->tryGetString(&key, /* allow_identifier= */ true))
            {
                const bool is_secret = isS3SecretKey(key);
                replacement += key;
                replacement += " = ";
                String value;
                if (is_secret)
                {
                    replacement += HIDDEN_SECRET_LITERAL;
                    has_secret = true;
                }
                else if (key_value->arguments->at(1)->tryGetString(&value, /* allow_identifier= */ true))
                {
                    /// A `url` override can itself carry credentials (userinfo, presign parameters).
                    has_secret |= maskURICredentials(value);
                    replacement += quoteString(value);
                }
                else if (String literal_text; key_value->arguments->at(1)->tryGetLiteralText(&literal_text))
                {
                    /// A non-string scalar override, e.g. `use_environment_credentials = 1`.
                    replacement += literal_text;
                }
                else
                {
                    /// Any remaining value is an expression, not a plain literal or identifier: a `url`
                    /// built from pieces, or a nested `headers(...)` / `extra_credentials(...)` map or
                    /// other function whose formatted text would carry its secrets verbatim (the parser
                    /// evaluates it as a constant, so it is not masked as a nested map here). We cannot
                    /// evaluate it, so hide it rather than leak. This counts as a secret: otherwise a
                    /// replacement whose only hidden part is this value would be discarded below and the
                    /// original expression formatted verbatim.
                    replacement += HIDDEN_SECRET_LITERAL;
                    has_secret = true;
                }
            }
            else
            {
                /// The key is a constant expression the parser would evaluate, so it can name any
                /// secret key; fail closed and hide the whole argument.
                replacement += HIDDEN_SECRET_LITERAL;
                has_secret = true;
            }
            continue;
        }

        /// Nested `extra_credentials(k = v, ...)` map: reconstruct with every value hidden. Build into
        /// a temporary; if any inner key is not a plain literal (e.g. a constant expression the parser
        /// still accepts), fail closed by hiding the whole map rather than emitting it verbatim.
        if (auto extra_credentials_func = arg->getFunction();
            extra_credentials_func && extra_credentials_func->name() == "extra_credentials" && extra_credentials_func->hasArguments())
        {
            std::string masked_map = "extra_credentials(";
            bool reconstructed = true;
            const auto & cred_args = *extra_credentials_func->arguments;
            for (size_t j = 0; j < cred_args.size(); ++j)
            {
                String cred_key;
                auto cred_kv = cred_args.at(j)->getFunction();
                if (cred_kv && cred_kv->name() == "equals" && cred_kv->hasArguments() && cred_kv->arguments->size() == 2
                    && cred_kv->arguments->at(0)->tryGetString(&cred_key, /* allow_identifier= */ true))
                {
                    if (j > 0)
                        masked_map += ", ";
                    String cred_value;
                    if (isNonSecretExtraCredentialsKey(cred_key)
                        && cred_kv->arguments->at(1)->tryGetString(&cred_value, /* allow_identifier= */ true))
                        masked_map += cred_key + " = " + quoteString(cred_value);
                    else
                    {
                        masked_map += cred_key + " = ";
                        masked_map += HIDDEN_SECRET_LITERAL;
                    }
                }
                else
                {
                    reconstructed = false;
                    break;
                }
            }
            masked_map += ")";
            replacement += reconstructed ? std::string_view(masked_map) : HIDDEN_SECRET_LITERAL;
            has_secret = true;
            continue;
        }

        /// Positional argument: the slot is counted over positionals only, and its visibility follows
        /// the signature rule computed above.
        const size_t slot = positional_slot;
        ++positional_slot;
        if (slot >= first_hidden_slot)
        {
            replacement += HIDDEN_SECRET_LITERAL;
            has_secret = true;
            continue;
        }

        String arg_value;
        if (arg->isIdentifier() && arg->tryGetString(&arg_value, /* allow_identifier= */ true))
            replacement += arg_value; /// e.g. the named collection name, kept unquoted.
        else if (arg->tryGetString(&arg_value, /* allow_identifier= */ true))
        {
            /// The url positional can itself carry credentials (userinfo, presign parameters).
            has_secret |= maskURICredentials(arg_value);
            replacement += quoteString(arg_value);
        }
        else
        {
            /// Fail closed: an argument we cannot reconstruct safely (e.g. an unsupported tail like
            /// `headers(..)`, or a non-literal expression) must not be emitted verbatim. Hide it.
            replacement += HIDDEN_SECRET_LITERAL;
            has_secret = true;
        }
    }
    replacement += ")";

    if (!has_secret)
        return;

    result.start = 1;
    result.count = 1;
    result.replacement = std::move(replacement);
    result.quote_replacement = false;
}

}

void registerDatabaseBackup(DatabaseFactory & factory);
void registerDatabaseBackup(DatabaseFactory & factory)
{
    auto create_fn = [](const DatabaseFactory::Arguments & args)
    {
        auto * engine_define = args.create_query.storage;
        const ASTFunction * engine = engine_define->engine;

        ASTs engine_args;
        if (engine->arguments)
            engine_args = engine->arguments->children;

        /// Authorize only a newly introduced definition: one read back from this server's metadata was
        /// already validated, and a context with no user cannot be checked per user.
        ///
        /// Metadata is read back on three paths: the short `ATTACH DATABASE db`, a load under `force_restore_data`,
        /// and the replay of the stored full `ATTACH DATABASE db ENGINE = Backup(...)` statement at server start.
        /// The last one runs in plain `ATTACH` mode, so neither of the first two conditions covers it - and it is
        /// exactly the path that has to load metadata an older server rewrote.
        ///
        /// The loader flag, not `internal`, is the discriminator: wrappers such as `PARALLEL WITH` run user
        /// statements as internal ones, and a user's `ATTACH DATABASE ... ENGINE = Backup(...)` must neither
        /// skip the source authorization nor get its locator accepted in the form the secret masker cannot redact.
        const bool has_real_user = args.context->getAccess()->getUserID().has_value();
        const bool is_internal_metadata_replay = args.is_metadata_replay && expectsExistingState(args.mode);
        const bool from_existing_metadata
            = isLoadingFromExistingMetadata(args.mode) || args.create_query.attach_short_syntax || is_internal_metadata_replay;

        auto config = parseArguments(engine_args, args.context, /*allow_locator_in_string_literal=*/ from_existing_metadata);
        parseBackupSettings(*engine_define, config);

        /// A new definition stores the chain authorized here, and every later open reads only that chain. Without a user
        /// there is nothing to authorize: the definition must carry the pin of whoever authorized it (the initiator of
        /// `ON CLUSTER`, or a backup made by a server that pins); `beforeLoadingMetadata` checks it.
        if (!from_existing_metadata)
        {
            if (has_real_user)
            {
                config.pinned_backup_chain = DatabaseBackup::authorizeBackup(config, args.context);
                /// Metadata is written from this query after the database is created (`InterpreterCreateQuery::createDatabase`).
                DatabaseBackup::pinBackupChain(*engine_define, config.pinned_backup_chain);
            }
            else if (config.pinned_backup_chain.empty())
                throw Exception(ErrorCodes::ACCESS_DENIED,
                    "A `Backup` database without setting `{}` cannot be created with no user to authorize its backup: "
                    "such a definition comes from a server that does not pin the backup (an older initiator of `ON CLUSTER`, "
                    "or a backup made by an older server). Create the database as a user",
                    backup_metadata_sha256_setting);
        }

        if (args.mode == LoadingStrictnessLevel::ATTACH_FULL_DEFINITION)
        {
            auto disk = args.context->getDatabaseDisk();
            auto path = pathToGenericString(DatabaseCatalog::getMetadataFilePath(args.database_name));
            if (disk->existsFile(path))
            {
                auto stored_ast = DatabaseOnDisk::parseQueryFromMetadata(nullptr, args.context, disk, path);
                const auto * stored_create = stored_ast->as<ASTCreateQuery>();
                if (!stored_create || !stored_create->storage || !stored_create->storage->engine
                    || stored_create->storage->engine->name != "Backup")
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Stored database definition is not a Backup database; attach its stored definition before recreating it");
                DatabaseBackup::Configuration stored_config;
                parseBackupSettings(*stored_create->storage, stored_config);
                if (config.shard_num_in_backup != stored_config.shard_num_in_backup
                    || config.replica_num_in_backup != stored_config.replica_num_in_backup)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Backup database selection does not match stored metadata; recreate the database");
            }
        }

        return std::make_shared<DatabaseBackup>(args.database_name, args.metadata_path, config, args.context);
    };

    factory.registerDatabase("Backup", create_fn, {.custom = findBackupDatabaseSecretArguments},
        {.supports_arguments = true, .supports_settings = true, .is_external = true, .has_builtin_setting_fn = DatabaseBackup::hasBuiltinSetting},
        Documentation{
        .description = R"DOCS_MD(
Database backup allows to instantly attach table/database from [backups](/concepts/features/backup-restore/overview) in read-only mode.

Database backup works with both incremental and non-incremental backups.

## Creating a database {#creating-a-database}

```sql
CREATE DATABASE backup_database
ENGINE = Backup('database_name_inside_backup', Disk('disk_name', 'backup_name'))
```

For a clustered backup, select one stored shard and replica to inspect in read-only mode:

```sql
CREATE DATABASE backup_shard
ENGINE = Backup('source_database', Disk('backups', 'cluster_backup'))
SETTINGS shard_num_in_backup = 2, replica_num_in_backup = 1;
```

The selectors identify sources in the backup, not the server running the query. Zero or omission selects a source automatically only when that axis has a single choice. A flat backup is the implicit source 1/1. A fresh creation fails if automatic selection is ambiguous. This differs from `RESTORE` defaults: an explicit replica is required when multiple replicas exist, even if their replicated table data is identical. Tables are found in replica, shard, then global order, with each table's data read from the same location as its metadata.

If an older ambiguous definition is loaded at server startup, the database remains available without tables and a diagnostic is logged. Drop and recreate it with explicit selectors to access a source. If the database is detached, restart the server first so it can be dropped.

Before downgrading to a version that does not support these settings, drop database definitions that use selectors. Dropping a `Backup` database does not remove the backup itself.

The backup destination can be any valid backup [destination](/concepts/features/backup-restore/local-disk#configure-backup-destinations-for-disk), such as `Disk`, `S3`, or `File`. It is passed as a function, for example `Disk('disk_name', 'backup_name')`.

**Engine Parameters**

- `database_name_inside_backup` — Name of the database inside the backup.
- `backup_destination` — Backup destination.

## Limitations {#limitations}

A `Backup` database contains only the tables with an engine of the [`MergeTree` family](/reference/engines/table-engines/mergetree-family/index). Other objects in the backup are skipped:

- Views, materialized views, and dictionaries.
- Tables with any other engine, for example `Log`, `Memory`, or `Join`.
- `MergeTree` family tables with the deprecated syntax, for example `ENGINE = MergeTree(date, id, 8192)`.

`CREATE DATABASE` still succeeds, and the other tables can be used. The server writes one message for each skipped object to the server log, at the `Information` level.

To get a skipped object, restore it from the same backup with [`RESTORE`](/concepts/features/backup-restore/overview#syntax):

```sql
RESTORE TABLE database_name_inside_backup.table_name AS default.table_name
FROM Disk('disk_name', 'backup_name');
```

`RESTORE` cannot return the data of every skipped table:

- `BACKUP` does not save the data of some engines, such as `Join`, `Set`, and `File`. Only the definition of such a table is restored.
- The data of a table with the deprecated syntax cannot be restored. Convert the table to the current syntax before the backup.

## Settings {#settings}

- `shard_num_in_backup` — Stored shard identifier. Zero or omission selects the shard only when the choice is unique.
- `replica_num_in_backup` — Stored replica identifier within the selected shard. Zero or omission selects the replica only when the choice is unique.
- `backup_metadata_sha256` — The SHA-256 of the metadata file (`.backup`) of the backup and of each of its base backups, in lowercase hex, the backup first, separated by commas. It is set by the server when the database is created, from the backups it opened with the rights of the user who creates the database, and is shown by `SHOW CREATE DATABASE`. The database later opens only these backups: if its destination holds other ones, for example because a named collection in the destination was changed, the backup was created again at the same path or its metadata file was written over, attaching the database fails with `BACKUP_METADATA_MISMATCH`, and at server startup the database is loaded without tables. Create the database again to read the new backups. If the setting is given in `CREATE DATABASE`, it must match the backups the destination holds. A database created by a server without this setting has none and opens whatever its destination holds.

## Usage example {#usage-example}

Let's make an example with a `Disk` backup destination. Let's first setup backups disk in `storage.xml`:

```xml
<storage_configuration>
    <disks>
        <backups>
            <type>local</type>
            <path>/home/ubuntu/ClickHouseWorkDir/backups/</path>
        </backups>
    </disks>
</storage_configuration>
<backups>
    <allowed_disk>backups</allowed_disk>
    <allowed_path>/home/ubuntu/ClickHouseWorkDir/backups/</allowed_path>
</backups>
```

Example of usage. Let's create test database, tables, insert some data and then create a backup:

```sql
CREATE DATABASE test_database;

CREATE TABLE test_database.test_table_1 (id UInt64, value String) ENGINE=MergeTree ORDER BY id;
INSERT INTO test_database.test_table_1 VALUES (0, 'test_database.test_table_1');

CREATE TABLE test_database.test_table_2 (id UInt64, value String) ENGINE=MergeTree ORDER BY id;
INSERT INTO test_database.test_table_2 VALUES (0, 'test_database.test_table_2');

CREATE TABLE test_database.test_table_3 (id UInt64, value String) ENGINE=MergeTree ORDER BY id;
INSERT INTO test_database.test_table_3 VALUES (0, 'test_database.test_table_3');

BACKUP DATABASE test_database TO Disk('backups', 'test_database_backup');
```

So now we have `test_database_backup` backup, let's create database Backup:

```sql
CREATE DATABASE test_database_backup ENGINE = Backup('test_database', Disk('backups', 'test_database_backup'));
```

Now we can query any table from database:

```sql
SELECT id, value FROM test_database_backup.test_table_1;

┌─id─┬─value──────────────────────┐
│  0 │ test_database.test_table_1 │
└────┴────────────────────────────┘

SELECT id, value FROM test_database_backup.test_table_2;

┌─id─┬─value──────────────────────┐
│  0 │ test_database.test_table_2 │
└────┴────────────────────────────┘

SELECT id, value FROM test_database_backup.test_table_3;

┌─id─┬─value──────────────────────┐
│  0 │ test_database.test_table_3 │
└────┴────────────────────────────┘
```

It is also possible to work with this database Backup as with any ordinary database. For example query tables in it:

```sql
SELECT database, name FROM system.tables WHERE database = 'test_database_backup';
```

```text
┌─database─────────────┬─name─────────┐
│ test_database_backup │ test_table_1 │
│ test_database_backup │ test_table_2 │
│ test_database_backup │ test_table_3 │
└──────────────────────┴──────────────┘
```
)DOCS_MD",
        .syntax = "ENGINE = Backup('database_name_inside_backup', Disk('disk_name', 'backup_name')) "
                  "[SETTINGS shard_num_in_backup = N, replica_num_in_backup = M]",
        .related = {}});
}

}
