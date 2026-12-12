#include <Storages/StorageLogSettings.h>
#include <Core/BaseSettings.h>
#include <Disks/DiskFromAST.h>
#include <Disks/StoragePolicy.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTSetQuery.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_SETTING_VALUE;
}

std::pair<DiskPtr, CustomDiskRegistrationPtr> getLogFamilyDiskWithCustomDiskRegistration(const StorageFactory::Arguments & args)
{
    if (args.storage_def->settings)
    {
        SettingsChanges changes = args.storage_def->settings->changes;

        const auto disk_change
            = std::find_if(changes.begin(), changes.end(), [&](const SettingChange & change) { return change.name == "disk"; });
        const auto storage_policy_change
            = std::find_if(changes.begin(), changes.end(), [&](const SettingChange & change) { return change.name == "storage_policy"; });

        if (disk_change != changes.end() && storage_policy_change != changes.end())
            throw Exception(
                ErrorCodes::INVALID_SETTING_VALUE, "Could not specify `disk` and `storage_policy` at the same time for storage Log Family");

        /// Both are Strings, and there is no settings schema for the Log family to reject the value-less
        /// form `SETTINGS disk` on its own, so `safeGet` would report a `Bool` where a `String` was wanted.
        for (const auto change : {disk_change, storage_policy_change})
            if (change != changes.end() && change->shorthand)
                BaseSettingsHelpers::throwValuelessSettingIsNotBool(change->name);

        if (disk_change != changes.end())
        {
            DiskFromAST::ensureDiskIsNotInline(disk_change->value);
            return args.getDiskWithCustomDiskRegistration(disk_change->value.safeGet<String>());
        }

        /// The disk is taken from the policy itself, not looked up again by its name: a custom disk may be released
        /// and created again with the same name in between, e.g. for `storage_policy = '__<disk>'`.
        if (storage_policy_change != changes.end())
            return args.getFirstDiskOfStoragePolicyWithCustomDiskRegistration(storage_policy_change->value.safeGet<String>());
    }

    return args.getDiskWithCustomDiskRegistration("default");
}

bool StorageLogSettings::hasBuiltin(std::string_view name)
{
    return name == "disk" || name == "storage_policy";
}
}
