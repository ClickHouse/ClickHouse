#include <Core/SettingsTierType.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/StorageFactory.h>
#include <Storages/System/StorageSystemEngineSettings.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Common/SettingsChanges.h>


namespace DB
{

ColumnsDescription StorageSystemEngineSettings::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"engine_name", make_intrusive<DataTypeString>(), "Name of the table engine."},
        {"name",        make_intrusive<DataTypeString>(), "Setting name."},
        {"value",       make_intrusive<DataTypeString>(), "Setting value."},
        {"default",     make_intrusive<DataTypeString>(), "Setting default value."},
        {"changed",     make_intrusive<DataTypeUInt8>(), "1 if the setting was explicitly defined in the config or explicitly changed."},
        {"description", make_intrusive<DataTypeString>(), "Setting description."},
        {"min",         make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Minimum value of the setting, if any is set via constraints. If the setting has no minimum value, contains NULL."},
        {"max",         make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Maximum value of the setting, if any is set via constraints. If the setting has no maximum value, contains NULL."},
        {"disallowed_values",         make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "List of disallowed values"},
        {"readonly",    make_intrusive<DataTypeUInt8>(),
            "Shows whether the current user can change the setting: "
            "0 — Current user can change the setting, "
            "1 — Current user can't change the setting."
        },
        {"type",        make_intrusive<DataTypeString>(), "Setting type (implementation specific string value)."},
        {"is_obsolete", make_intrusive<DataTypeUInt8>(), "Shows whether a setting is obsolete."},
        {"tier", getSettingsTierEnum(), R"(
Support level for this feature. ClickHouse features are organized in tiers, varying depending on the current status of their
development and the expectations one might have when using them:
* PRODUCTION: The feature is stable, safe to use and does not have issues interacting with other PRODUCTION features.
* BETA: The feature is stable and safe. The outcome of using it together with other features is unknown and correctness is not guaranteed. Testing and reports are welcome.
* EXPERIMENTAL: The feature is under development. Only intended for developers and ClickHouse enthusiasts. The feature might or might not work and could be removed at any time.
* PRIVATE PREVIEW: The feature is on a clear path to general availability. Its applicability is still limited and it is not recommended for production use.
* OBSOLETE: No longer supported. Either it is already removed or it will be removed in future releases.
)"},
        {"inherited", make_intrusive<DataTypeUInt8>(),
            "1 if a table that does not state the setting takes it from elsewhere: from the query or server settings (the "
            "format settings, for example), from the server configuration, or from the session that creates the table. "
            "`value` is then the engine's own value, which such a table does not use."},
    };
}

void StorageSystemEngineSettings::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    for (const auto & [engine_name, creator] : StorageFactory::instance().getAllStorages())
    {
        if (!creator.features.enumerate_engine_settings_fn)
            continue;

        for (const auto & setting : creator.features.enumerate_engine_settings_fn(context, {}))
        {
            const bool inherited = !setting.set_by_engine && StorageFactory::isInheritedSetting(creator.features, setting.name);

            Array disallowed_values;
            for (const auto & value : setting.disallowed_values)
                disallowed_values.emplace_back(value);

            size_t col = 0;
            res_columns[col]->insert(engine_name);
            ++col;
            res_columns[col]->insert(setting.name);
            ++col;
            res_columns[col]->insert(setting.value);
            ++col;
            res_columns[col]->insert(setting.default_value);
            ++col;
            res_columns[col]->insert(setting.changed);
            ++col;
            res_columns[col]->insert(setting.comment);
            ++col;
            res_columns[col]->insert(setting.min_value ? Field(*setting.min_value) : Field());
            ++col;
            res_columns[col]->insert(setting.max_value ? Field(*setting.max_value) : Field());
            ++col;
            res_columns[col]->insert(disallowed_values);
            ++col;
            res_columns[col]->insert(setting.readonly);
            ++col;
            res_columns[col]->insert(setting.type);
            ++col;
            res_columns[col]->insert(setting.tier == SettingsTierType::OBSOLETE);
            ++col;
            res_columns[col]->insert(setting.tier);
            ++col;
            res_columns[col]->insert(inherited);
            ++col;
        }
    }
}

}

namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemEngineSettings) }
