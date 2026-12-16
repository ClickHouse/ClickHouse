#include <Storages/System/StorageSystemSettings.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Access/SettingsConstraintsAndProfileIDs.h>
#include <Core/Settings.h>
#include <Core/SettingsTierType.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Storages/System/MutableColumnsAndConstraints.h>


namespace DB
{
ColumnsDescription StorageSystemSettings::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"name", make_intrusive<DataTypeString>(), "Setting name."},
        {"value", make_intrusive<DataTypeString>(), "Setting value."},
        {"changed", make_intrusive<DataTypeUInt8>(), "Shows whether the setting was explicitly defined in the config or explicitly changed."},
        {"description", make_intrusive<DataTypeString>(), "Short setting description."},
        {"min", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()),
            "Minimum value of the setting, if any is set via constraints. If the setting has no minimum value, contains NULL."},
        {"max", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()),
         "Maximum value of the setting, if any is set via constraints. If the setting has no maximum value, contains NULL."},
        {"disallowed_values", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "List of disallowed values"},
        {"readonly", make_intrusive<DataTypeUInt8>(),
         "Shows whether the current user can change the setting: "
         "0 — Current user can change the setting, "
         "1 — Current user can't change the setting."},
        {"type", make_intrusive<DataTypeString>(), "The type of the value that can be assigned to this setting."},
        {"default", make_intrusive<DataTypeString>(), "Setting default value."},
        {"alias_for", make_intrusive<DataTypeString>(), "The name of the original setting if the setting is an alias for another setting."},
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
    };
}

void StorageSystemSettings::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const Settings & settings = context->getSettingsRef();
    auto constraints_and_current_profiles = context->getSettingsConstraintsAndCurrentProfiles();
    const auto & constraints = constraints_and_current_profiles->constraints;

    MutableColumnsAndConstraints params(res_columns, constraints);
    settings.dumpToSystemSettingsColumns(params, canDisplaySecrets(context));
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemSettings) }
