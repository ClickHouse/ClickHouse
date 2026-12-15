#pragma once

#include <Core/BaseSettingsFwdMacros.h>
#include <Core/SettingsEnums.h>
#include <Core/SettingsFields.h>
#include <Storages/SettingDescription.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{
class ASTStorage;
class ASTSetQuery;
class NamedCollection;
struct OracleSettingsImpl;

/// List of available types supported in OracleSettings object
#define ORACLE_SETTINGS_SUPPORTED_TYPES(CLASS_NAME, M) \
    M(CLASS_NAME, Bool) \
    M(CLASS_NAME, String) \
    M(CLASS_NAME, UInt64)

ORACLE_SETTINGS_SUPPORTED_TYPES(OracleSettings, DECLARE_SETTING_TRAIT)


/** Settings for the Oracle table engine and the `oracle` table function.
  */
struct OracleSettings
{
    OracleSettings();
    OracleSettings(const OracleSettings & settings);
    OracleSettings(OracleSettings && settings) noexcept;
    ~OracleSettings();

    ORACLE_SETTINGS_SUPPORTED_TYPES(OracleSettings, DECLARE_SETTING_SUBSCRIPT_OPERATOR)

    [[nodiscard]] VectorWithMemoryTracking<std::string_view> getAllRegisteredNames() const;

    void loadFromQuery(const ASTSetQuery & settings_def);
    void loadFromQuery(ASTStorage & storage_def);
    void loadFromNamedCollection(const NamedCollection & named_collection);

    static bool hasBuiltin(std::string_view name);
    [[nodiscard]] SettingDescriptions enumerateSettings(const SettingsChanges & changes) const;

private:
    std::unique_ptr<OracleSettingsImpl> impl;
};

}
