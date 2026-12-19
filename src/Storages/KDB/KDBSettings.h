#pragma once

#include <Core/BaseSettingsFwdMacros.h>
#include <Core/SettingsFields.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{
class ASTStorage;
class ASTSetQuery;
struct KDBSettingsImpl;

/// List of available types supported in KDBSettings object
#define KDB_SETTINGS_SUPPORTED_TYPES(CLASS_NAME, M) \
    M(CLASS_NAME, String) \
    M(CLASS_NAME, UInt64)

KDB_SETTINGS_SUPPORTED_TYPES(KDBSettings, DECLARE_SETTING_TRAIT)


/// Settings of the `KDB` table engine and the `kdb` table function.
struct KDBSettings
{
    KDBSettings();
    KDBSettings(const KDBSettings & settings);
    KDBSettings(KDBSettings && settings) noexcept;
    ~KDBSettings();

    KDB_SETTINGS_SUPPORTED_TYPES(KDBSettings, DECLARE_SETTING_SUBSCRIPT_OPERATOR)

    [[nodiscard]] VectorWithMemoryTracking<std::string_view> getAllRegisteredNames() const;

    void loadFromQuery(ASTStorage & storage_def);
    void loadFromQuery(const ASTSetQuery & settings_def);

    static bool hasBuiltin(std::string_view name);

private:
    std::unique_ptr<KDBSettingsImpl> impl;
};

}
