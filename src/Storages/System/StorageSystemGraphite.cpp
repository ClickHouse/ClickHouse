#include <AggregateFunctions/IAggregateFunction.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/StorageProxy.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/System/StorageSystemGraphite.h>
#include <Databases/IDatabase.h>


namespace DB
{

ColumnsDescription StorageSystemGraphite::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"config_name",     make_intrusive<DataTypeString>(), "graphite_rollup parameter name."},
        {"rule_type",       make_intrusive<DataTypeString>(),
            "The rule type. Possible values: RuleTypeAll = 0 - default, with regex, compatible with old scheme; "
            "RuleTypePlain = 1 - plain metrics, with regex, compatible with old scheme; "
            "RuleTypeTagged = 2 - tagged metrics, with regex, compatible with old scheme; "
            "RuleTypeTagList = 3 - tagged metrics, with regex (converted to RuleTypeTagged from string like 'retention=10min ; env=(staging|prod)')"},
        {"regexp",          make_intrusive<DataTypeString>(), "A pattern for the metric name."},
        {"function",        make_intrusive<DataTypeString>(), "The name of the aggregating function."},
        {"age",             make_intrusive<DataTypeUInt64>(), "The minimum age of the data in seconds."},
        {"precision",       make_intrusive<DataTypeUInt64>(), "How precisely to define the age of the data in seconds."},
        {"priority",        make_intrusive<DataTypeUInt16>(), "Pattern priority."},
        {"is_default",      make_intrusive<DataTypeUInt8>(), "Whether the pattern is the default."},
        {"Tables.database", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Array of names of database tables that use the `config_name` parameter."},
        {"Tables.table",    make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Array of table names that use the `config_name` parameter."},
    };
}


/*
 * Looking for (Replicated)*GraphiteMergeTree and get all configuration parameters for them
 */
static StorageSystemGraphite::Configs getConfigs(ContextPtr context)
{
    const Databases databases = DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false});
    StorageSystemGraphite::Configs graphite_configs;

    for (const auto & db : databases)
    {
        /// Check if database can contain MergeTree tables
        if (db.second->isExternal())
            continue;

        for (auto iterator = db.second->getTablesIteratorSkippingFailed(context); iterator->isValid(); iterator->next())
        {
            auto table_data = castStorage<MergeTreeData>(iterator->table(), DeferredTable::Skip);
            if (!table_data)
                continue;

            if (table_data->merging_params.mode == MergeTreeData::MergingParams::Graphite)
            {
                const String & config_name = table_data->merging_params.graphite_params.config_name;

                auto table_id = table_data->getStorageID();
                if (!graphite_configs.contains(config_name))
                {
                    StorageSystemGraphite::Config new_config =
                    {
                        table_data->merging_params.graphite_params,
                        { table_id.database_name },
                        { table_id.table_name },
                    };
                    graphite_configs.emplace(config_name, new_config);
                }
                else
                {
                    graphite_configs[config_name].databases.emplace_back(table_id.database_name);
                    graphite_configs[config_name].tables.emplace_back(table_id.table_name);
                }
            }
        }
    }

    return graphite_configs;
}

void StorageSystemGraphite::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    Configs graphite_configs = getConfigs(context);

    for (const auto & config : graphite_configs)
    {
        UInt16 priority = 0;
        for (const auto & pattern : config.second.graphite_params.patterns)
        {
            bool is_default = pattern.regexp == nullptr;
            String regexp;
            String function;
            const String & rule_type = ruleTypeStr(pattern.rule_type);

            if (is_default)
            {
                priority = std::numeric_limits<UInt16>::max();
            }
            else
            {
                priority++;
                regexp = pattern.regexp_str;
            }

            if (pattern.function)
            {
                function = pattern.function->getName();
            }

            if (!pattern.retentions.empty())
            {
                for (const auto & retention : pattern.retentions)
                {
                    size_t i = 0;
                    res_columns[i]->insert(config.first);
                    ++i;
                    res_columns[i]->insert(rule_type);
                    ++i;
                    res_columns[i]->insert(regexp);
                    ++i;
                    res_columns[i]->insert(function);
                    ++i;
                    res_columns[i]->insert(retention.age);
                    ++i;
                    res_columns[i]->insert(retention.precision);
                    ++i;
                    res_columns[i]->insert(priority);
                    ++i;
                    res_columns[i]->insert(is_default);
                    ++i;
                    res_columns[i]->insert(config.second.databases);
                    ++i;
                    res_columns[i]->insert(config.second.tables);
                    ++i;
                }
            }
            else
            {
                size_t i = 0;
                res_columns[i]->insert(config.first);
                ++i;
                res_columns[i]->insert(rule_type);
                ++i;
                res_columns[i]->insert(regexp);
                ++i;
                res_columns[i]->insert(function);
                ++i;
                res_columns[i]->insertDefault();
                ++i;
                res_columns[i]->insertDefault();
                ++i;
                res_columns[i]->insert(priority);
                ++i;
                res_columns[i]->insert(is_default);
                ++i;
                res_columns[i]->insert(config.second.databases);
                ++i;
                res_columns[i]->insert(config.second.tables);
                ++i;
            }
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemGraphite) }
