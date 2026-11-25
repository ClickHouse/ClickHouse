#pragma once

#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>
#include <Storages/MutationCommands.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/AlterCommands.h>
#include "config.h"
#include <optional>

#if USE_AVRO

#include <Databases/DataLake/ICatalog.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/StorageID.h>

namespace DB::Iceberg
{

/// Fast pre-check that throws `NOT_IMPLEMENTED` when the table's configured
/// `write_format` is not Parquet. Mutations rely on Parquet for the
/// position-delete file format; other formats either fail on write (e.g. ORC)
/// or produce data that cannot be read back, corrupting the table.
/// This is a configured-format-only check; the deeper per-data-file check (for
/// mixed-format tables) lives in `IcebergMetadata::mutate`.
void validateMutationWriteFormat(const String & write_format);

void mutate(
    const MutationCommands & commands,
    ContextPtr context,
    StoragePtr storage_ptr,
    StorageMetadataPtr storage_metadata,
    StorageID storage_id,
    ObjectStoragePtr object_storage,
    const DataLakeStorageSettings & data_lake_settings,
    const PersistentTableComponents & persistent_table_components,
    const String & write_format,
    const std::optional<FormatSettings> & format_settings,
    std::shared_ptr<DataLake::ICatalog> catalog);

void alter(
    const AlterCommands & params,
    ContextPtr context,
    StorageID storage_id,
    ObjectStoragePtr object_storage,
    const DataLakeStorageSettings & data_lake_settings,
    const PersistentTableComponents & persistent_table_components,
    const String & write_format,
    std::shared_ptr<DataLake::ICatalog> catalog);

}

#endif
