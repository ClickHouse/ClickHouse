#pragma once

#include "config.h"

#if USE_DELTA_KERNEL_RS

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>

#include <memory>
#include <string>

struct ExclusiveEngineBuilder;

namespace DeltaLake
{

struct ObjectMetadataCache;
using ObjectMetadataCachePtr = std::shared_ptr<ObjectMetadataCache>;

ObjectMetadataCachePtr createObjectMetadataCache();

::ExclusiveEngineBuilder * builderWithObjectStorage(
    ::ExclusiveEngineBuilder * builder,
    DB::ObjectStoragePtr object_storage,
    const std::string & table_location,
    const std::string & table_directory_key,
    ObjectMetadataCachePtr metadata_cache);

}

#endif
