#include <Storages/KDB/KDBSettings.h>

#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_SETTING;
}

#define LIST_OF_KDB_SETTINGS(DECLARE, ALIAS) \
    DECLARE(String, compression_method, "none", "How to compress the files of columns that an `INSERT` creates: `none`, `q` (the compression of the kdb+ IPC protocol), `gzip`, `snappy`, `lz4` or `zstd`. A file that already exists keeps its compression.", 0) \
    DECLARE(UInt64, compression_level, 0, "The level of compression for `gzip` (1 to 9), `lz4` (1 to 16) and `zstd` (1 to 22). Zero means the default level of the method.", 0) \
    DECLARE(UInt64, compression_block_size, 131072, "The size of the blocks that a compressed file is made of, in bytes: a power of two from 4096 to 1048576.", 0) \
    DECLARE(UInt64, max_repeated_objects_size, 1073741824, "The rows of a column of lists, and the lists, can refer to the same object of the file many times, so the rows can be larger than the file. This is how many bytes larger than the file the rows that are read at once can be. Zero means no limit.", 0) \

DECLARE_SETTINGS_TRAITS(KDBSettingsTraits, LIST_OF_KDB_SETTINGS, KDB_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(KDBSettingsTraits, LIST_OF_KDB_SETTINGS, KDBSettings, KDBSetting)

KDBSettings::KDBSettings() : impl(std::make_unique<KDBSettingsImpl>())
{
}

KDBSettings::KDBSettings(const KDBSettings & settings) : impl(std::make_unique<KDBSettingsImpl>(*settings.impl))
{
}

KDBSettings::KDBSettings(KDBSettings && settings) noexcept = default;

KDBSettings::~KDBSettings() = default;

KDB_SETTINGS_SUPPORTED_TYPES(KDBSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)


void KDBSettings::loadFromQuery(const ASTSetQuery & settings_def)
{
    impl->applyChanges(settings_def.changes);
}

void KDBSettings::loadFromQuery(ASTStorage & storage_def)
{
    if (!storage_def.settings)
        return;

    try
    {
        loadFromQuery(*storage_def.settings);
    }
    catch (Exception & e)
    {
        if (e.code() == ErrorCodes::UNKNOWN_SETTING)
            e.addMessage("for storage " + storage_def.engine->name);
        throw;
    }
}

VectorWithMemoryTracking<std::string_view> KDBSettings::getAllRegisteredNames() const
{
    VectorWithMemoryTracking<std::string_view> all_settings;
    for (const auto & setting_field : impl->all())
        all_settings.push_back(setting_field.getName());
    return all_settings;
}

bool KDBSettings::hasBuiltin(std::string_view name)
{
    return KDBSettingsImpl::hasBuiltin(name);
}

}
