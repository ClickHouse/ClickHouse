#include <Interpreters/ExternalDictionariesLoader.h>
#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Dictionaries/DictionaryFactory.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Dictionaries/getDictionaryConfigurationFromAST.h>
#include <Databases/IDatabase.h>
#include <Storages/IStorage.h>
#include <Common/Config/AbstractConfigurationComparison.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <Core/SettingsFields.h>
#include <Core/UUID.h>
#include <unordered_set>

#include "config.h"

#if USE_MYSQL
#   include <mysqlxx/PoolFactory.h>
#endif


namespace DB
{
namespace Setting
{
    extern const SettingsBool log_queries;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int EXCESSIVE_ELEMENT_IN_CONFIG;
}

/// Whether the name can be the loader's key of a dictionary with a UUID. In a configuration file the UUID can be written in any form.
static bool isDictionaryUUID(const String & name)
{
    UUID uuid;
    return tryParse(uuid, name);
}

/// Must not acquire Context lock in constructor to avoid possibility of deadlocks.
ExternalDictionariesLoader::ExternalDictionariesLoader(ContextPtr global_context_)
    : ExternalLoader("external dictionary", getLogger("ExternalDictionariesLoader"))
    , WithContext(global_context_)
{
    setConfigSettings({"dictionary", "name", "database", "uuid"});
    enableAsyncLoading(true);
    if (getContext()->getApplicationType() == Context::ApplicationType::SERVER)
        enablePeriodicUpdates(true);
}

ExternalLoader::LoadableMutablePtr ExternalDictionariesLoader::createObject(
        const std::string & name, const Poco::Util::AbstractConfiguration & config,
        const std::string & key_in_config, const std::string & repository_name, const std::string & /* config_file_path */) const
{
    /// For dictionaries from databases (created with DDL queries) we have to perform
    /// additional checks, so we identify them here.
    bool created_from_ddl = !repository_name.empty();
    return DictionaryFactory::instance().create(name, config, key_in_config, getContext(), created_from_ddl);
}

bool ExternalDictionariesLoader::doesConfigChangeRequiresReloadingObject(const Poco::Util::AbstractConfiguration & old_config, const String & old_key_in_config,
                                                                         const Poco::Util::AbstractConfiguration & new_config, const String & new_key_in_config) const
{
    std::unordered_set<std::string_view> ignore_keys;
    ignore_keys.insert("comment"); /// We always can change the comment without reloading a dictionary.

    /// If the database is atomic then a dictionary can be renamed without reloading.
    if (!old_config.getString(old_key_in_config + ".uuid", "").empty() && !new_config.getString(new_key_in_config + ".uuid", "").empty())
    {
        ignore_keys.insert("name");
        ignore_keys.insert("database");
    }

    return !isSameConfiguration(old_config, old_key_in_config, new_config, new_key_in_config, ignore_keys);
}

std::optional<bool> ExternalDictionariesLoader::getObjectLazyLoadOverride(const Poco::Util::AbstractConfiguration & config, const String & key_in_config) const
{
    SettingFieldBoolAuto lazy_load;
    lazy_load.parseFromString(config.getString(key_in_config + ".settings.dictionary_lazy_load", SettingFieldBoolAuto::keyword));
    return lazy_load.valueOrNullopt();
}

void ExternalDictionariesLoader::updateObjectFromConfigWithoutReloading(IExternalLoadable & object, const Poco::Util::AbstractConfiguration & config, const String & key_in_config) const
{
    IDictionary & dict = static_cast<IDictionary &>(object);

    auto new_dictionary_id = StorageID::fromDictionaryConfig(config, key_in_config);
    auto old_dictionary_id = dict.getDictionaryID();
    if ((new_dictionary_id.table_name != old_dictionary_id.table_name) || (new_dictionary_id.database_name != old_dictionary_id.database_name))
    {
        /// We can update the dictionary ID without reloading only if it's in the atomic database.
        if ((new_dictionary_id.uuid == old_dictionary_id.uuid) && (new_dictionary_id.uuid != UUIDHelpers::Nil))
            dict.updateDictionaryID(new_dictionary_id);
    }

    dict.updateDictionaryComment(config.getString(key_in_config + ".comment", ""));
}

std::string ExternalDictionariesLoader::resolveDictionaryName(const std::string & dictionary_name, ContextPtr local_context) const
{
    auto resolved = resolveDictionaryName(dictionary_name, local_context->getCurrentDatabase());
    local_context->addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind::Dictionary, resolved.qualified_name.getFullName());
    return std::move(resolved.key);
}

std::string ExternalDictionariesLoader::resolveDictionaryName(const QualifiedTableName & dictionary_name, ContextPtr local_context) const
{
    local_context->addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind::Dictionary, dictionary_name.getFullName());
    return resolveDictionaryName(dictionary_name);
}

ExternalDictionariesLoader::DictPtr ExternalDictionariesLoader::getDictionary(const std::string & dictionary_name, ContextPtr local_context) const
{
    return loadDictionary(resolveDictionaryName(dictionary_name, local_context), local_context);
}

ExternalDictionariesLoader::DictPtr ExternalDictionariesLoader::getDictionary(const ResolvedDictionary & dictionary, ContextPtr local_context) const
{
    return loadDictionary(dictionary.getKey(), local_context);
}

ExternalDictionariesLoader::DictPtr ExternalDictionariesLoader::loadDictionary(const std::string & resolved_dictionary_name, ContextPtr local_context) const
{
    /// Check if we have a cancellable query context
    QueryStatusPtr process_list_element;
    if (local_context->hasQueryContext())
        process_list_element = local_context->getProcessListElement();

    std::shared_ptr<const IDictionary> dictionary;
    if (process_list_element)
    {
        /// Wait with periodic cancellation checks
        while (true)
        {
            auto result = tryLoad<LoadResult>(resolved_dictionary_name, /* timeout = */ std::chrono::milliseconds(1000));
            if (result.object)
            {
                dictionary = std::static_pointer_cast<const IDictionary>(std::move(result.object));
                break;
            }
            /// If loading has terminally failed, call load() to throw the proper error
            if (result.status != Status::LOADING && result.status != Status::NOT_LOADED)
            {
                dictionary = std::static_pointer_cast<const IDictionary>(load(resolved_dictionary_name));
                break;
            }
            /// Check if the query was cancelled while we were waiting
            process_list_element->checkTimeLimit();
        }
    }
    else
    {
        dictionary = std::static_pointer_cast<const IDictionary>(load(resolved_dictionary_name));
    }

    if (local_context->hasQueryContext() && local_context->getSettingsRef()[Setting::log_queries])
        local_context->getQueryContext()->addQueryFactoriesInfo(Context::QueryLogFactories::Dictionary, dictionary->getQualifiedName());

    return dictionary;
}

ExternalDictionariesLoader::DictPtr ExternalDictionariesLoader::tryGetDictionary(const std::string & dictionary_name, ContextPtr local_context) const
{
    std::string resolved_dictionary_name = resolveDictionaryName(dictionary_name, local_context);
    auto dictionary = std::static_pointer_cast<const IDictionary>(tryLoad(resolved_dictionary_name));

    if (local_context->hasQueryContext() && local_context->getSettingsRef()[Setting::log_queries] && dictionary)
        local_context->getQueryContext()->addQueryFactoriesInfo(Context::QueryLogFactories::Dictionary, dictionary->getQualifiedName());

    return dictionary;
}


void ExternalDictionariesLoader::reloadDictionary(const std::string & dictionary_name, ContextPtr local_context) const
{
    std::string resolved_dictionary_name = resolveDictionaryName(dictionary_name, local_context);
    loadOrReload(resolved_dictionary_name);
}

void ExternalDictionariesLoader::reloadDictionary(const QualifiedTableName & dictionary_name, ContextPtr local_context) const
{
    std::string resolved_dictionary_name = resolveDictionaryName(dictionary_name, local_context);
    loadOrReload(resolved_dictionary_name);
}

bool ExternalDictionariesLoader::unloadDictionary(const std::string & dictionary_name, ContextPtr local_context) const
{
    std::string resolved_dictionary_name = resolveDictionaryName(dictionary_name, local_context);
    return unload(resolved_dictionary_name);
}

bool ExternalDictionariesLoader::unloadDictionary(const QualifiedTableName & dictionary_name, ContextPtr local_context) const
{
    std::string resolved_dictionary_name = resolveDictionaryName(dictionary_name, local_context);
    return unload(resolved_dictionary_name);
}

void ExternalDictionariesLoader::unloadAllDictionaries() const
{
    unloadAll();
}

void ExternalDictionariesLoader::shutdownDictionaries()
{
    /// Until a pass after a join finds no new dictionary: a running load may publish one with an update in flight.
    std::unordered_set<LoadablePtr> stopped;
    while (true)
    {
        joinLoadingThreads();
        bool found_new = false;
        for (const auto & object : getLoadedObjects())
        {
            if (!stopped.insert(object).second)
                continue;
            found_new = true;
            std::static_pointer_cast<const IDictionary>(object)->shutdown();
        }
        if (!found_new)
            break;
    }
}

DictionaryStructure ExternalDictionariesLoader::getDictionaryStructure(const std::string & dictionary_name, ContextPtr query_context) const
{
    return getDictionaryStructureByKey(resolveDictionaryName(dictionary_name, query_context), dictionary_name);
}

DictionaryStructure ExternalDictionariesLoader::getDictionaryStructure(const ResolvedDictionary & dictionary) const
{
    return getDictionaryStructureByKey(dictionary.getKey(), dictionary.name);
}

DictionaryStructure ExternalDictionariesLoader::getDictionaryStructureByKey(const std::string & resolved_name, const std::string & dictionary_name) const
{
    auto load_result = getLoadResult(resolved_name);

    if (load_result.object)
    {
        const auto dictionary = std::static_pointer_cast<const IDictionary>(load_result.object);
        return dictionary->getStructure();
    }

    if (!load_result.config)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Dictionary {} config not found", backQuote(dictionary_name));

    return ExternalDictionariesLoader::getDictionaryStructure(*load_result.config);
}

const std::string & ExternalDictionariesLoader::ResolvedDictionary::getKey() const
{
    if (key.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Dictionary ({}) not found", backQuote(name));
    return key;
}

ExternalDictionariesLoader::ResolvedDictionary
ExternalDictionariesLoader::resolveDictionary(const std::string & dictionary_name, ContextPtr query_context) const
{
    return resolveDictionary(dictionary_name, query_context->getCurrentDatabase(), query_context);
}

ExternalDictionariesLoader::ResolvedDictionary ExternalDictionariesLoader::resolveDictionary(
    const std::string & dictionary_name, const std::string & current_database_name, ContextPtr query_context) const
{
    auto resolved = resolveDictionaryNameUnchecked(dictionary_name, current_database_name);

    /// One lookup decides whether the dictionary exists, so that a dictionary removed concurrently is reported like any
    /// missing one, after the access check.
    auto load_result = getLoadResult(resolved.key);

    /// Thrown here for a UUID, because the access error of the caller would name the dictionary that has it.
    /// A result like for a missing dictionary is not enough: a caller may only check the access, for a query that is
    /// executed later without the user.
    const auto check_visible = [&](const auto &... object)
    {
        const auto access = query_context->getAccess();
        /// `SELECT` does not imply `SHOW TABLES` when it is given implicitly, as on the `system` tables.
        /// Not `checkAccess`: it writes the name of the dictionary to `missing_privileges` of the query log.
        if (!access->isGranted(AccessType::SHOW_DICTIONARIES, object...)
            && !access->isGranted(AccessType::SHOW_TABLES, object...)
            && !access->isGranted(AccessType::SELECT, object...))
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "Not enough privileges. There is no dictionary with UUID {}, or it's necessary to have the grant dictGet on it",
                dictionary_name);
    };

    if (!load_result.object && !load_result.config)
    {
        if (isDictionaryUUID(dictionary_name))
            check_visible();

        /// An empty name names no dictionary at all, so there is nothing to check access to.
        if (resolved.qualified_name.table.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Dictionary ({}) not found", backQuote(dictionary_name));

        /// The read that follows the access check reports the missing dictionary to a user with access.
        return {dictionary_name, {}, StorageID(resolved.qualified_name.database, resolved.qualified_name.table)};
    }

    auto dictionary_id = load_result.object
        ? std::static_pointer_cast<const IDictionary>(load_result.object)->getDictionaryID()
        : StorageID::fromDictionaryConfig(*load_result.config->config, load_result.config->key_in_config);

    /// The UUID of a dictionary is its key in the loader, so it is accepted as a name.
    if (resolved.key == dictionary_name && isDictionaryUUID(dictionary_name))
        check_visible(IDictionary::getDatabaseOrNoDatabaseTag(dictionary_id), dictionary_id.table_name);

    query_context->addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind::Dictionary, resolved.qualified_name.getFullName());
    return {dictionary_name, std::move(resolved.key), std::move(dictionary_id)};
}

ExternalDictionariesLoader::ResolvedDictionary
ExternalDictionariesLoader::resolveDictionaryCheckingAccess(const std::string & dictionary_name, ContextPtr query_context) const
{
    auto dictionary = resolveDictionary(dictionary_name, query_context);
    query_context->checkAccess(
        AccessType::dictGet, IDictionary::getDatabaseOrNoDatabaseTag(dictionary.id), dictionary.id.getTableName());
    return dictionary;
}

std::string ExternalDictionariesLoader::getDictionaryLayoutType(const std::string & dictionary_name, ContextPtr query_context) const
{
    return getDictionaryLayoutTypeByKey(resolveDictionaryName(dictionary_name, query_context), dictionary_name);
}

std::string ExternalDictionariesLoader::getDictionaryLayoutType(const ResolvedDictionary & dictionary) const
{
    return getDictionaryLayoutTypeByKey(dictionary.getKey(), dictionary.name);
}

std::string ExternalDictionariesLoader::getDictionaryLayoutTypeByKey(const std::string & resolved_name, const std::string & dictionary_name) const
{
    auto load_result = getLoadResult(resolved_name);
    if (!load_result.config)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Dictionary {} config not found", backQuote(dictionary_name));

    Poco::Util::AbstractConfiguration::Keys layout_keys;
    load_result.config->config->keys(load_result.config->key_in_config + ".layout", layout_keys);

    if (layout_keys.size() != 1)
        throw Exception(
            ErrorCodes::EXCESSIVE_ELEMENT_IN_CONFIG,
            "Dictionary {}: element dictionary.layout should have exactly one child element",
            backQuote(dictionary_name));

    return layout_keys.front();
}

QualifiedTableName ExternalDictionariesLoader::qualifyDictionaryNameWithDatabase(const std::string & dictionary_name, ContextPtr query_context) const
{
    /// Recording usage needed to verify if query is supported for distributed execution under make_distributed_plan=1
    const auto name = qualifyDictionaryNameWithDatabase(dictionary_name, query_context->getCurrentDatabase());
    query_context->addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind::Dictionary, name.getFullName());
    return name;
}

QualifiedTableName ExternalDictionariesLoader::qualifyDictionaryNameWithDatabase(const std::string & dictionary_name, const std::string & current_database_name) const
{
    /// An unqualified name of an XML dictionary is left as is.
    return QualifiedTableName::qualifyWithDatabaseIfExists(dictionary_name, current_database_name, [&](const QualifiedTableName &)
    {
        return !has(dictionary_name) && has(resolveDictionaryNameFromDatabaseCatalog(dictionary_name, current_database_name).key);
    });
}

ExternalDictionariesLoader::ResolvedDictionaryName ExternalDictionariesLoader::resolveDictionaryName(const std::string & dictionary_name, const std::string & current_database_name) const
{
    auto resolved = resolveDictionaryNameUnchecked(dictionary_name, current_database_name);

    if (has(resolved.key))
        return resolved;

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Dictionary ({}) not found", backQuote(dictionary_name));
}

ExternalDictionariesLoader::ResolvedDictionaryName ExternalDictionariesLoader::resolveDictionaryNameUnchecked(const std::string & dictionary_name, const std::string & current_database_name) const
{
    if (has(dictionary_name))
        return {dictionary_name, QualifiedTableName::tryParseFromString(dictionary_name).value_or(QualifiedTableName{.database = {}, .table = dictionary_name})};

    return resolveDictionaryNameFromDatabaseCatalog(dictionary_name, current_database_name);
}

std::string ExternalDictionariesLoader::resolveDictionaryName(const QualifiedTableName & dictionary_name) const
{
    std::string resolved_name = resolveDictionaryNameFromDatabaseCatalog(dictionary_name);

    if (has(resolved_name))
        return resolved_name;

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Dictionary ({}) not found", backQuote(dictionary_name.getFullName()));
}

ExternalDictionariesLoader::ResolvedDictionaryName ExternalDictionariesLoader::resolveDictionaryNameFromDatabaseCatalog(const std::string & name, const std::string & current_database_name) const
{
    /// If it's dictionary from Atomic database, then we need to convert qualified name to UUID.
    /// Try to split name and get id from associated StorageDictionary.
    /// If something went wrong, return name as is.

    String res = name;

    auto qualified_name = QualifiedTableName::tryParseFromString(name);
    if (!qualified_name)
        return {res, QualifiedTableName{.database = {}, .table = res}};

    if (qualified_name->database.empty())
    {
        /// Either database name is not specified and we should use current one
        /// or it's an XML dictionary.
        bool is_xml_dictionary = has(name);
        if (is_xml_dictionary)
            return {res, *qualified_name};

        qualified_name->database = current_database_name;
    }

    return {resolveDictionaryNameFromDatabaseCatalog(*qualified_name), *qualified_name};
}

std::string ExternalDictionariesLoader::resolveDictionaryNameFromDatabaseCatalog(const QualifiedTableName & name) const
{
    String res = name.getFullName();

    /// Only a database with its own tables can contain a DDL dictionary. Do not ask any other database for the table:
    /// the name is resolved before access is checked, and e.g. a `PostgreSQL` database would query its remote server.
    if (name.database.empty())
        return res;
    auto database = DatabaseCatalog::instance().tryGetDatabase(name.database);
    if (!database || database->isExternal())
        return res;

    auto [db, table] = DatabaseCatalog::instance().tryGetDatabaseAndTable(
        {name.database, name.table},
        const_pointer_cast<Context>(getContext()));

    if (!db)
        return res;
    chassert(table);

    if (db->getUUID() == UUIDHelpers::Nil)
        return res;
    if (table->getName() != "Dictionary")
        return res;

    return toString(table->getStorageID().uuid);
}

DictionaryStructure
ExternalDictionariesLoader::getDictionaryStructure(const Poco::Util::AbstractConfiguration & config, const std::string & key_in_config)
{
    return DictionaryStructure(config, key_in_config);
}

DictionaryStructure ExternalDictionariesLoader::getDictionaryStructure(const ObjectConfig & config)
{
    return getDictionaryStructure(*config.config, config.key_in_config);
}


void ExternalDictionariesLoader::reloadAllTriedToLoadInOrder() const
{
    auto all_names = getAllTriedToLoadNames();
    if (all_names.empty())
        return;

    /// Create a filter matching all previously tried-to-load names
    std::unordered_set<String> names_set(all_names.begin(), all_names.end());

    /// Get load results with configs to extract dependency information
    auto load_results = getLoadResults<LoadResults>(
        [&names_set](const String & name) { return names_set.contains(name); });

    /// Build mapping: QualifiedTableName -> loader_name
    /// This allows resolving source table references back to loader names.
    std::unordered_map<QualifiedTableName, String> qualified_name_to_loader;

    struct DictInfo
    {
        String loader_name;
        String database;
        DictionaryConfigurationPtr config;
    };

    std::vector<DictInfo> dict_infos;
    dict_infos.reserve(load_results.size());

    for (const auto & result : load_results)
    {
        if (!result.config)
            continue;

        auto storage_id = StorageID::fromDictionaryConfig(*result.config->config, result.config->key_in_config);
        QualifiedTableName qname{storage_id.database_name, storage_id.table_name};
        qualified_name_to_loader[qname] = result.name;

        dict_infos.push_back({result.name, storage_id.database_name, result.config->config});
    }

    /// Build dependency graph using reverse adjacency list for Kahn's algorithm.
    /// dependents[A] contains all dictionaries that depend on A (i.e., source from A).
    std::unordered_map<String, Strings> dependents;
    std::unordered_map<String, size_t> in_degree;

    for (const auto & name : all_names)
        in_degree[name] = 0;

    for (const auto & info : dict_infos)
    {
        DictionaryConfigurationPtr config_copy = info.config;
        std::optional<ClickHouseDictionarySourceInfo> source_info;
        try
        {
            source_info = getInfoIfClickHouseDictionarySource(config_copy, getContext());
        }
        catch (...)
        {
            LOG_WARNING(getLogger("ExternalDictionariesLoader"),
                "Failed to parse source config for dictionary '{}', skipping dependency resolution: {}",
                info.loader_name, getCurrentExceptionMessage(false));
            continue;
        }

        if (!source_info || !source_info->is_local || source_info->table_name.table.empty())
            continue;

        /// Resolve source table to a loader name.
        /// If source database is empty, try the dictionary's own database first.
        String dep_name;
        if (source_info->table_name.database.empty() && !info.database.empty())
        {
            QualifiedTableName with_own_db{info.database, source_info->table_name.table};
            auto it = qualified_name_to_loader.find(with_own_db);
            if (it != qualified_name_to_loader.end())
                dep_name = it->second;
        }

        /// Try with the source database as-is (either explicitly specified or empty for XML dicts)
        if (dep_name.empty())
        {
            auto it = qualified_name_to_loader.find(source_info->table_name);
            if (it != qualified_name_to_loader.end())
                dep_name = it->second;
        }

        if (!dep_name.empty() && dep_name != info.loader_name)
        {
            dependents[dep_name].push_back(info.loader_name);
            in_degree[info.loader_name]++;
        }
    }

    /// Kahn's algorithm: produce levels of dictionaries with equal depth
    std::vector<Strings> levels;

    Strings current_level;
    for (const auto & name : all_names)
    {
        if (in_degree[name] == 0)
            current_level.push_back(name);
    }

    std::unordered_set<String> processed;
    while (!current_level.empty())
    {
        levels.push_back(current_level);
        for (const auto & name : current_level)
            processed.insert(name);

        Strings next_level;
        for (const auto & name : current_level)
        {
            auto it = dependents.find(name);
            if (it == dependents.end())
                continue;
            for (const auto & dep : it->second)
            {
                size_t & degree = in_degree[dep];
                --degree;
                if (degree == 0)
                    next_level.push_back(dep);
            }
        }

        current_level = std::move(next_level);
    }

    /// Handle circular dependencies: add remaining unprocessed nodes to a final level
    Strings circular;
    for (const auto & name : all_names)
    {
        if (!processed.contains(name))
            circular.push_back(name);
    }

    if (!circular.empty())
    {
        auto logger = getLogger("ExternalDictionariesLoader");
        for (const auto & name : circular)
            LOG_WARNING(logger, "Dictionary '{}' is part of a circular dependency chain, will be reloaded last", name);
        levels.push_back(std::move(circular));
    }

    /// Reload level by level. Errors at one level don't block subsequent levels.
    std::exception_ptr first_exception;
    for (const auto & level : levels)
    {
        std::unordered_set<String> level_set(level.begin(), level.end());
        auto level_filter = [&level_set](const String & name) { return level_set.contains(name); };

        try
        {
            loadOrReload<LoadResults>(level_filter);
        }
        catch (...)
        {
            if (!first_exception)
                first_exception = std::current_exception();
        }
    }

    if (first_exception)
        std::rethrow_exception(first_exception);
}


void ExternalDictionariesLoader::resetAll()
{
#if USE_MYSQL
    mysqlxx::PoolFactory::instance().reset();
#endif
}

}
