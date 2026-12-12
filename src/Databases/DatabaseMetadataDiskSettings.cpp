#include <Databases/DatabaseMetadataDiskSettings.h>

#include <Parsers/ASTCreateQuery.h>
#include <Disks/DiskFromAST.h>
#include <Parsers/isDiskFunction.h>
#include <Parsers/FieldFromAST.h>
#include <Disks/IDisk.h>
#include <Interpreters/Context.h>
#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Parsers/ASTFunction.h>

namespace DB
{
#define LIST_OF_DATABASE_METADATA_DISK_SETTINGS(DECLARE, DECLARE_WITH_ALIAS) \
    DECLARE(String, disk, "", R"(Name of disk storing table metadata files in the database.)", 0) \
    DECLARE(Bool, lazy_load_tables, false, R"(If enabled, tables are not loaded during database startup. Instead, a lightweight proxy is created and the real table is loaded on first access.)", 0) \
    DECLARE(UInt64, max_tables, 0, R"(Maximum number of tables the database may contain. 0 means unlimited. Every table-like object counts: tables, views and dictionaries. When the limit is reached, CREATE TABLE and ATTACH TABLE throw an exception.)", 0) \
    DECLARE(UInt64, max_rows, 0, R"(Maximum number of active rows across the database's `MergeTree`-family tables (other engines are not counted). 0 means unlimited. Enforced on `INSERT`, table attachment or rename into the database, partition attach, import, or move operations, and `RESTORE` of table data; a single `INSERT` batch may overshoot it. Enforcement is a best-effort snapshot check, not a reservation: concurrent operations may each observe free headroom and transiently overshoot the limit together; the next checked operation then fails. An `ATTACH` of a part deduplicated by ZooKeeper, and a retry of an `INSERT` that insert deduplication recognizes as already written, stay no-ops and are not rejected by the limit. Only supported by the `Atomic` and `Ordinary` engines.)", 0) \

DECLARE_SETTINGS_TRAITS(DatabaseMetadataDiskSettingsTraits, LIST_OF_DATABASE_METADATA_DISK_SETTINGS, DATABASE_METADATA_SETTINGS_SUPPORTED_TYPES)

struct DatabaseMetadataDiskSettingsImpl : public BaseSettings<DatabaseMetadataDiskSettingsTraits>
{
    void loadFromQuery(ASTStorage & storage_def, ContextPtr context, bool is_loading_from_existing_metadata, bool stored_definition);
};

IMPLEMENT_SETTINGS_TRAITS_CUSTOM_IMPL(DatabaseMetadataDiskSettingsTraits, LIST_OF_DATABASE_METADATA_DISK_SETTINGS, DatabaseMetadataDiskSettings, DatabaseMetadataDiskSetting)

void DatabaseMetadataDiskSettingsImpl::loadFromQuery(
    ASTStorage & storage_def, ContextPtr context, bool is_loading_from_existing_metadata, bool stored_definition)
{
    if (!storage_def.settings)
        return;

    auto changes = storage_def.settings->changes;
    auto * value = changes.tryGet("disk");
    if (!value)
    {
        applyChanges(changes);
        return;
    }

    ASTPtr value_as_custom_ast = nullptr;
    CustomType custom;
    if (value->tryGet<CustomType>(custom) && 0 == strcmp(custom.getTypeName(), "AST"))
        value_as_custom_ast = dynamic_cast<const FieldFromASTImpl &>(custom.getImpl()).ast;

    if (value_as_custom_ast && isDiskFunction(value_as_custom_ast))
    {
        auto disk_name = DiskFromAST::createCustomDisk(
            value_as_custom_ast, context, is_loading_from_existing_metadata, /* for_system_database */ false, stored_definition);
        *value = disk_name;
    }
    else
    {
        DiskFromAST::ensureDiskIsNotCustom(value->safeGet<String>(), context);
    }
    auto disk = context->getDisk(value->safeGet<String>());
    chassert(disk);
    if (!is_loading_from_existing_metadata && !stored_definition)
        DiskFromAST::checkDiskSourceAccess(disk, context);

    applyChanges(changes);
}


DatabaseMetadataDiskSettings::DatabaseMetadataDiskSettings() : impl(std::make_unique<DatabaseMetadataDiskSettingsImpl>())
{
}

DatabaseMetadataDiskSettings::DatabaseMetadataDiskSettings(const DatabaseMetadataDiskSettings & settings) : impl(std::make_unique<DatabaseMetadataDiskSettingsImpl>(*settings.impl))
{
}

DatabaseMetadataDiskSettings::DatabaseMetadataDiskSettings(DatabaseMetadataDiskSettings && settings) noexcept = default;

DatabaseMetadataDiskSettings::~DatabaseMetadataDiskSettings() = default;

DATABASE_METADATA_SETTINGS_SUPPORTED_TYPES(DatabaseMetadataDiskSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)

void DatabaseMetadataDiskSettings::loadFromQuery(
    ASTStorage & storage_def, ContextPtr context, bool is_loading_from_existing_metadata, bool stored_definition)
{
    impl->loadFromQuery(storage_def, context, is_loading_from_existing_metadata, stored_definition);
}

void DatabaseMetadataDiskSettings::applyChanges(const SettingsChanges & changes)
{
    impl->applyChanges(changes);
}

bool DatabaseMetadataDiskSettings::hasBuiltin(std::string_view name)
{
    return DatabaseMetadataDiskSettingsImpl::hasBuiltin(name);
}
}
