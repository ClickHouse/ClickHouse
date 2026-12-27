#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Core/FormatFactorySettings.h>
#include <Disks/DiskFromAST.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/System/MutableColumnsAndConstraints.h>
#include <Storages/enumerateSettingsFromImpl.h>
#include <Common/Exception.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <array>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

DECLARE_SETTINGS_TRAITS(DataLakeStorageSettingsTraits, LIST_OF_DATA_LAKE_STORAGE_SETTINGS, STORAGE_DATA_LAKE_STORAGE_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(DataLakeStorageSettingsTraits, LIST_OF_DATA_LAKE_STORAGE_SETTINGS, DataLakeStorageSettings, DataLakeStorageSetting)

/// The settings are serialized with `writeChangedBinary` (see `serialize`), including by code outside of this repository.
LIST_OF_DATA_LAKE_STORAGE_SETTINGS(ASSERT_SETTING_SUPPORTS_BINARY_SERIALIZATION, ASSERT_SETTING_SUPPORTS_BINARY_SERIALIZATION)

DataLakeStorageSettings::DataLakeStorageSettings() : impl(std::make_unique<DataLakeStorageSettingsImpl>())
{
}

DataLakeStorageSettings::DataLakeStorageSettings(const DataLakeStorageSettings & settings)
    : impl(std::make_unique<DataLakeStorageSettingsImpl>(*settings.impl))
{
}

DataLakeStorageSettings::DataLakeStorageSettings(DataLakeStorageSettings && settings) noexcept = default;


DataLakeStorageSettings::~DataLakeStorageSettings() = default;

STORAGE_DATA_LAKE_STORAGE_SETTINGS_SUPPORTED_TYPES(DataLakeStorageSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)


void DataLakeStorageSettings::loadFromQuery(ASTSetQuery & settings_ast)
{
    for (const auto & change : settings_ast.changes)
        if (change.name == "disk")
            DiskFromAST::ensureDiskIsNotInline(change.value);
    impl->applyChanges(settings_ast.changes);
}

Field DataLakeStorageSettings::get(const std::string & name)
{
    return impl->get(name);
}

bool DataLakeStorageSettings::isChanged(std::string_view name) const
{
    return impl->isChanged(name);
}

bool DataLakeStorageSettings::hasBuiltin(std::string_view name)
{
    return DataLakeStorageSettingsImpl::hasBuiltin(name);
}

bool DataLakeStorageSettings::isObsolete(std::string_view name)
{
    return DataLakeStorageSettingsImpl::tryGetTierOfBuiltin(name) == SettingsTierType::OBSOLETE;
}

std::string_view DataLakeStorageSettings::resolveName(std::string_view name)
{
    return DataLakeStorageSettingsTraits::resolveName(name);
}

/// The deprecated settings that connected a table to a catalog. Now a table gets its catalog from a `DataLakeCatalog` database.
static constexpr auto deprecated_catalog_settings
    = std::to_array<std::string_view>({"storage_catalog_type", "storage_catalog_url", "storage_aws_access_key_id"});

#define DATA_LAKE_STORAGE_SETTING_NAME(TYPE, NAME, ...) #NAME,
static constexpr auto data_lake_storage_setting_names
    = std::to_array<std::string_view>({DATA_LAKE_STORAGE_RELATED_SETTINGS(DATA_LAKE_STORAGE_SETTING_NAME, DATA_LAKE_STORAGE_SETTING_NAME)});
#undef DATA_LAKE_STORAGE_SETTING_NAME

/// `isChanged` returns false for an unknown name, so a wrong name in the list would disable the check.
static_assert(std::ranges::all_of(
    deprecated_catalog_settings, [](std::string_view name) { return std::ranges::contains(data_lake_storage_setting_names, name); }));

bool DataLakeStorageSettings::isDeprecatedCatalogSetting(std::string_view name)
{
    return std::ranges::contains(deprecated_catalog_settings, name);
}

void DataLakeStorageSettings::checkNoDeprecatedCatalogSettings() const
{
    if (std::ranges::any_of(deprecated_catalog_settings, [this](std::string_view name) { return isChanged(name); }))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Don't use deprecated settings {}", fmt::join(deprecated_catalog_settings, ", "));
}

void DataLakeStorageSettings::loadFromSettingsChanges(const SettingsChanges & changes)
{
    for (const auto & [name, value, _] : changes)
    {
        if (impl->has(name))
            impl->set(name, value);
    }
}

void DataLakeStorageSettings::serialize(WriteBuffer & out) const
{
    impl->writeChangedBinary(out);
}

DataLakeStorageSettings DataLakeStorageSettings::deserialize(ReadBuffer & in)
{
    DataLakeStorageSettings result;
    result.impl = std::make_unique<DataLakeStorageSettingsImpl>();
    result.impl->readBinary(in);

    return result;
}

IMPLEMENT_SETTINGS_ENUMERATION(DataLakeStorageSettings)

}
