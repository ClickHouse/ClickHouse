#pragma once

#include <Core/BaseSettingsFwdMacros.h>
#include <Core/SettingsFields.h>
#include <Storages/SettingDescription.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{
class ASTStorage;
class ASTSetQuery;
class NamedCollection;
struct MSSQLSettingsImpl;

/// List of available types supported in MSSQLSettings object
#define MSSQL_SETTINGS_SUPPORTED_TYPES(CLASS_NAME, M) \
    M(CLASS_NAME, Bool) \
    M(CLASS_NAME, String) \
    M(CLASS_NAME, UInt64)

MSSQL_SETTINGS_SUPPORTED_TYPES(MSSQLSettings, DECLARE_SETTING_TRAIT)


/// Settings of the `MSSQL` table engine and the `mssql` table function.
struct MSSQLSettings
{
    MSSQLSettings();
    MSSQLSettings(const MSSQLSettings & settings);
    MSSQLSettings(MSSQLSettings && settings) noexcept;
    ~MSSQLSettings();

    MSSQL_SETTINGS_SUPPORTED_TYPES(MSSQLSettings, DECLARE_SETTING_SUBSCRIPT_OPERATOR)

    [[nodiscard]] VectorWithMemoryTracking<std::string_view> getAllRegisteredNames() const;

    void loadFromQuery(ASTStorage & storage_def);
    void loadFromQuery(const ASTSetQuery & settings_def);
    void loadFromNamedCollection(const NamedCollection & named_collection);

    static bool hasBuiltin(std::string_view name);
    [[nodiscard]] SettingDescriptions enumerateSettings(const SettingsChanges & changes) const;

private:
    std::unique_ptr<MSSQLSettingsImpl> impl;
};

}
