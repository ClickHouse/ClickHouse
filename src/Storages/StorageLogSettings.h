#pragma once

#include <Storages/StorageFactory.h>

namespace DB
{
    struct StorageLogSettings
    {
        static bool hasBuiltin(std::string_view name);
        static DiskPtr getDisk(const StorageFactory::Arguments & args);
    };
}
