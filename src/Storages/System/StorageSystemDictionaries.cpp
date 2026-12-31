#include <DataTypes/DataTypeArray.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeUUID.h>
#include <Databases/IDatabase.h>
#include <Dictionaries/IDictionary.h>
#include <Dictionaries/IDictionarySource.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Access/ContextAccess.h>
#include <Storages/System/StorageSystemDictionaries.h>
#include <Storages/VirtualColumnUtils.h>
#include <Columns/ColumnString.h>
#include <Core/Names.h>


#include <ranges>

namespace DB
{
namespace
{

StorageID getDictionaryID(const ExternalLoader::LoadResult & load_result, const std::shared_ptr<const IDictionary> & dict_ptr)
{
    StorageID dict_id = StorageID::createEmpty();

    if (dict_ptr)
        dict_id = dict_ptr->getDictionaryID();
    else if (load_result.config)
        dict_id = StorageID::fromDictionaryConfig(*load_result.config->config, load_result.config->key_in_config);
    else
        dict_id.table_name = load_result.name;

    return dict_id;
}

std::optional<DictionaryStructure>
getDictionaryStructure(const ExternalLoader::LoadResult & load_result, std::exception_ptr & last_exception)
try
{
    return ExternalDictionariesLoader::getDictionaryStructure(*load_result.config);
}
catch (const DB::Exception &)
{
    if (!last_exception)
        last_exception = std::current_exception();
    return {};
}

}

StorageSystemDictionaries::StorageSystemDictionaries(const StorageID & storage_id_, const ColumnsDescription & columns_description_)
    : IStorageSystemOneBlock(storage_id_, columns_description_)
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_description_);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

ColumnsDescription StorageSystemDictionaries::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", make_intrusive<DataTypeString>(), "Name of the database containing the dictionary created by DDL query. Empty string for other dictionaries."},
        {"name", make_intrusive<DataTypeString>(), "Dictionary name."},
        {"uuid", make_intrusive<DataTypeUUID>(), "Dictionary UUID."},
        {"status", make_intrusive<DataTypeEnum8>(getExternalLoaderStatusEnumAllPossibleValues()),
            "Dictionary status. Possible values: "
            "NOT_LOADED — Dictionary not currently loaded in memory, "
            "LOADED — Dictionary loaded successfully, "
            "FAILED — Unable to load the dictionary as a result of an error, "
            "LOADING — Dictionary is loading now, "
            "LOADED_AND_RELOADING — Dictionary is loaded successfully, and is being reloaded right now (frequent reasons: SYSTEM RELOAD DICTIONARY query, timeout, dictionary config has changed), "
            "FAILED_AND_RELOADING — Could not load the dictionary as a result of an error and is loading now."
        },
        {"is_lazy", DataTypeFactory::instance().get("Bool"),
            "Whether the dictionary is loaded on first use rather than eagerly. "
            "Reflects the `dictionary_lazy_load` setting of the dictionary, or the `dictionaries_lazy_load` server setting if it is `auto`. "
            "A lazy dictionary stays in the NOT_LOADED status until it is used for the first time."},
        {"origin", make_intrusive<DataTypeString>(), "Path to the configuration file that describes the dictionary."},
        {"type", make_intrusive<DataTypeString>(), "Type of a dictionary allocation. Storing Dictionaries in Memory."},
        {"key.names", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Array of key names provided by the dictionary."},
        {"key.types", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Corresponding array of key types provided by the dictionary."},
        {"attribute.names", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Array of attribute names provided by the dictionary."},
        {"attribute.types", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Corresponding array of attribute types provided by the dictionary."},
        {"bytes_allocated", make_intrusive<DataTypeUInt64>(), "Amount of RAM allocated for the dictionary."},
        {"hierarchical_index_bytes_allocated", make_intrusive<DataTypeUInt64>(), "Amount of RAM allocated for hierarchical index."},
        {"query_count", make_intrusive<DataTypeUInt64>(), "Number of queries since the dictionary was loaded or since the last successful reboot."},
        {"hit_rate", make_intrusive<DataTypeFloat64>(), "For cache dictionaries, the percentage of uses for which the value was in the cache."},
        {"found_rate", make_intrusive<DataTypeFloat64>(), "The percentage of uses for which the value was found."},
        {"element_count", make_intrusive<DataTypeUInt64>(), "Number of items stored in the dictionary."},
        {"load_factor", make_intrusive<DataTypeFloat64>(), "Percentage filled in the dictionary (for a hashed dictionary, the percentage filled in the hash table)."},
        {"source", make_intrusive<DataTypeString>(), "Text describing the data source for the dictionary."},
        {"lifetime_min", make_intrusive<DataTypeUInt64>(), "Minimum lifetime of the dictionary in memory, after which ClickHouse tries to reload the dictionary (if invalidate_query is set, then only if it has changed). Set in seconds."},
        {"lifetime_max", make_intrusive<DataTypeUInt64>(), "Maximum lifetime of the dictionary in memory, after which ClickHouse tries to reload the dictionary (if invalidate_query is set, then only if it has changed). Set in seconds."},
        {"loading_start_time", make_intrusive<DataTypeDateTime>(), "Start time for loading the dictionary."},
        {"last_successful_update_time", make_intrusive<DataTypeDateTime>(), "End time for loading or updating the dictionary. Helps to monitor some troubles with dictionary sources and investigate the causes."},
        {"error_count", make_intrusive<DataTypeUInt64>(), "Number of errors since last successful loading. Helps to monitor some troubles with dictionary sources and investigate the causes."},
        {"loading_duration", make_intrusive<DataTypeFloat32>(), "Duration of a dictionary loading."},
        {"last_exception", make_intrusive<DataTypeString>(), "Text of the error that occurs when creating or reloading the dictionary if the dictionary couldn't be created."},
        {"comment", make_intrusive<DataTypeString>(), "Text of the comment to dictionary."}
    };
}

VirtualColumnsDescription StorageSystemDictionaries::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("key", make_intrusive<DataTypeString>(), "", VirtualsMaterializationPlace::Reader);
    return desc;
}

Block StorageSystemDictionaries::getFilterSampleBlock() const
{
    return {
        { {}, make_intrusive<DataTypeString>(), "database" },
        { {}, make_intrusive<DataTypeString>(), "name" },
    };
}

/// In a database that reads definitions on demand, a dictionary is known to the loader only after its definition was read.
/// Only the definition tells whether a table is a dictionary, so this reads all definitions that match the filter of the query.
static void loadDictionariesOnDemand(const ContextPtr & context, const ActionsDAG::Node * predicate)
{
    const auto access = context->getAccess();
    const auto databases = DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{});

    MutableColumnPtr database_column = ColumnString::create();
    MutableColumnPtr name_column = ColumnString::create();
    for (const auto & [database_name, database] : databases)
    {
        if (!database->readsDefinitionsOnDemand())
            continue;

        for (const auto & table_name : database->getAllTableNames(context))
        {
            if (!access->isGranted(AccessType::SHOW_DICTIONARIES, database_name, table_name))
                continue;
            database_column->insert(database_name);
            name_column->insert(table_name);
        }
    }

    Block block
    {
        { std::move(database_column), make_intrusive<DataTypeString>(), "database" },
        { std::move(name_column), make_intrusive<DataTypeString>(), "name" },
    };
    if (!block.rows())
        return;
    VirtualColumnUtils::filterBlockWithPredicate(predicate, block, context);

    std::map<String, NameSet> names_by_database;
    for (size_t i = 0; i < block.rows(); ++i)
        names_by_database[(*block.getByName("database").column)[i].safeGet<String>()].insert(
            (*block.getByName("name").column)[i].safeGet<String>());

    for (const auto & [database_name, names] : names_by_database)
        databases.at(database_name)->getTablesIterator(
            context, [&](const String & name) { return names.contains(name); }, /*skip_not_loaded=*/ false);
}

void StorageSystemDictionaries::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8>) const
{
    const auto access = context->getAccess();
    const bool need_to_check_access_for_dictionaries = !access->isGranted(AccessType::SHOW_DICTIONARIES);

    loadDictionariesOnDemand(context, predicate);

    const auto & external_dictionaries = context->getExternalDictionariesLoader();

    for (const auto & load_result : external_dictionaries.getLoadResults())
    {
        const auto dict_ptr = std::dynamic_pointer_cast<const IDictionary>(load_result.object);

        std::exception_ptr last_exception = load_result.exception;
        auto dict_structure = getDictionaryStructure(load_result, last_exception);

        StorageID dict_id = getDictionaryID(load_result, dict_ptr);

        String db_or_tag = dict_id.database_name.empty() ? IDictionary::NO_DATABASE_TAG : dict_id.database_name;
        if (need_to_check_access_for_dictionaries && !access->isGranted(AccessType::SHOW_DICTIONARIES, db_or_tag, dict_id.table_name))
            continue;

        size_t i = 0;
        res_columns[i]->insert(dict_id.database_name);
        ++i;
        res_columns[i]->insert(dict_id.table_name);
        ++i;
        res_columns[i]->insert(dict_id.uuid);
        ++i;
        res_columns[i]->insert(static_cast<Int8>(load_result.status));
        ++i;
        res_columns[i]->insert(external_dictionaries.isObjectLazy(*load_result.config));
        ++i;
        res_columns[i]->insert(load_result.config ? load_result.config->path : "");
        ++i;

        if (dict_ptr)
        {
            res_columns[i]->insert(dict_ptr->getTypeName());
            ++i;
        }
        else
        {
            res_columns[i]->insertDefault();
            ++i;
        }

        if (dict_structure)
        {
            res_columns[i]->insert(
                Array{std::from_range_t{}, dict_structure->getKeysNames() | std::views::transform([](auto & name) { return name; })});
            ++i;

            if (dict_structure->id)
            {
                res_columns[i]->insert(Array({"UInt64"}));
                ++i;
            }
            else
            {
                res_columns[i]->insert(Array{
                    std::from_range_t{}, *dict_structure->key | std::views::transform([](auto & attr) { return attr.type->getName(); })});
                ++i;
            }

            res_columns[i]->insert(
                Array{std::from_range_t{}, dict_structure->attributes | std::views::transform([](auto & attr) { return attr.name; })});
            ++i;
            res_columns[i]->insert(Array{
                std::from_range_t{}, dict_structure->attributes | std::views::transform([](auto & attr) { return attr.type->getName(); })});
            ++i;
        }
        else
        {
            for (size_t j = 0; j != 4; ++j) // Number of empty fields if dict_structure is null
            {
                res_columns[i]->insertDefault();
                ++i;
            }
        }

        if (dict_ptr)
        {
            res_columns[i]->insert(dict_ptr->getBytesAllocated());
            ++i;
            res_columns[i]->insert(dict_ptr->getHierarchicalIndexBytesAllocated());
            ++i;
            res_columns[i]->insert(dict_ptr->getQueryCount());
            ++i;
            res_columns[i]->insert(dict_ptr->getHitRate());
            ++i;
            res_columns[i]->insert(dict_ptr->getFoundRate());
            ++i;
            res_columns[i]->insert(dict_ptr->getElementCount());
            ++i;
            res_columns[i]->insert(dict_ptr->getLoadFactor());
            ++i;
            res_columns[i]->insert(dict_ptr->getSource()->toString());
            ++i;

            const auto & lifetime = dict_ptr->getLifetime();
            res_columns[i]->insert(lifetime.min_sec);
            ++i;
            res_columns[i]->insert(lifetime.max_sec);
            ++i;
            if (!last_exception)
                last_exception = dict_ptr->getLastException();
        }
        else
        {
            for (size_t j = 0; j != 10; ++j) // Number of empty fields if dict_ptr is null
            {
                res_columns[i]->insertDefault();
                ++i;
            }
        }

        res_columns[i]->insert(static_cast<UInt64>(std::chrono::system_clock::to_time_t(load_result.loading_start_time)));
        ++i;
        res_columns[i]->insert(static_cast<UInt64>(std::chrono::system_clock::to_time_t(load_result.last_successful_update_time)));
        ++i;
        res_columns[i]->insert(load_result.error_count);
        ++i;
        res_columns[i]->insert(std::chrono::duration_cast<std::chrono::duration<float>>(load_result.loading_duration).count());
        ++i;

        if (last_exception)
        {
            res_columns[i]->insert(getExceptionMessage(last_exception, false));
            ++i;
        }
        else
        {
            res_columns[i]->insertDefault();
            ++i;
        }

        if (dict_ptr)
        {
            res_columns[i]->insert(dict_ptr->getDictionaryComment());
            ++i;
        }
        else
        {
            if (load_result.config && load_result.config->config->has("dictionary.comment"))
            {
                res_columns[i]->insert(load_result.config->config->getString("dictionary.comment"));
                ++i;
            }
            else
            {
                res_columns[i]->insertDefault();
                ++i;
            }
        }

        /// Start fill virtual columns

        if (dict_structure)
        {
            res_columns[i]->insert(dict_structure->getKeyDescription());
            ++i;
        }
        else
        {
            res_columns[i]->insertDefault();
            ++i;
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemDictionaries) }
