#pragma once

#include <memory>
#include <base/types.h>
#include <Storages/StorageFactory.h>

namespace DB
{
    /// The disk of a table of the Log family, from its `disk` or `storage_policy` setting, together with a registration
    /// that keeps a custom disk registered for as long as the table uses it. The registration is taken together with
    /// the disk (and with the storage policy), so the disk cannot appear, be released or be replaced in between.
    std::pair<DiskPtr, CustomDiskRegistrationPtr> getLogFamilyDiskWithCustomDiskRegistration(const StorageFactory::Arguments & args);

    struct StorageLogSettings
    {
        static bool hasBuiltin(std::string_view name);
    };
}
