#pragma once

#include "config.h"

#if USE_MYSQL

#include <Core/BaseSettingsFwdMacros.h>
#include <Core/Names.h>
#include <Core/SettingsFields.h>


namespace DB
{
class ASTStorage;
struct SettingChange;
struct MaterializedMySQLSettingsImpl;

#define MATERIALIZED_MYSQL_SETTINGS_SUPPORTED_TYPES(CLASS_NAME, M) \
    M(CLASS_NAME, Bool) \
    M(CLASS_NAME, String) \
    M(CLASS_NAME, UInt64)

MATERIALIZED_MYSQL_SETTINGS_SUPPORTED_TYPES(MaterializedMySQLSettings, DECLARE_SETTING_TRAIT)


/// The settings of a database with the `MaterializedMySQL` engine.
struct MaterializedMySQLSettings
{
    MaterializedMySQLSettings();
    MaterializedMySQLSettings(const MaterializedMySQLSettings & settings);
    MaterializedMySQLSettings(MaterializedMySQLSettings && settings) noexcept;
    ~MaterializedMySQLSettings();

    MATERIALIZED_MYSQL_SETTINGS_SUPPORTED_TYPES(MaterializedMySQLSettings, DECLARE_SETTING_SUBSCRIPT_OPERATOR)

    void applyChange(const SettingChange & change);
    [[nodiscard]] bool has(std::string_view name) const;
    void loadFromQuery(ASTStorage & storage_def);

    static bool hasBuiltin(std::string_view name);

private:
    std::unique_ptr<MaterializedMySQLSettingsImpl> impl;
};

/// Parses a list of the names of tables which are separated by commas. A name can be in backquotes.
NameSet parseMaterializedMySQLTablesList(const String & list);
String formatMaterializedMySQLTablesList(const NameSet & tables);

}

#endif
