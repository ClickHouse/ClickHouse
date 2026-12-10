#pragma once

#include "config.h"

#if USE_DELTA_KERNEL_RS

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>

#include <string>

struct ExclusiveEngineBuilder;

namespace DeltaLake
{

::ExclusiveEngineBuilder * builderWithObjectStorage(
    ::ExclusiveEngineBuilder * builder,
    DB::ObjectStoragePtr object_storage,
    const std::string & table_location,
    const std::string & table_directory_key);

}

#endif
