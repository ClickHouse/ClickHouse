#pragma once

#include "config.h"

#if USE_PARQUET && USE_DELTA_KERNEL_RS

#include <Core/Types.h>
#include <Common/Logger.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeObjectMetadata.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelHelper.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>

#include <roaring/roaring.hh>
#include <roaring/roaring64map.hh>

#include <optional>
#include <string>

namespace DeltaLake
{

/// The `deletionVector` of an `add` or `remove` action: where the set of the deleted rows of a data file is stored
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vector-descriptor-schema).
struct DeletionVectorDescriptor
{
    /// `u`: a file named by a UUID in the table directory, `p`: a file at an absolute path, `i`: inline.
    std::string storage_type;
    std::string path_or_inline_dv;
    std::optional<Int32> offset;
    Int32 size_in_bytes = 0;
    Int64 cardinality = 0;

    /// Identifies the deletion vector among the deletion vectors of one data file. A data file is identified
    /// in the log by its path and by this value: its deletion vector is replaced by removing the file with
    /// the old one and adding it with the new one.
    [[nodiscard]] std::string getUniqueId() const;
};

/// The indexes of the deleted rows.
using DeletedRows = roaring::Roaring64Map;

/// Reads a deletion vector. `helper` resolves the paths inside the table and the absolute paths.
DeletedRows readDeletionVector(
    const DeletionVectorDescriptor & descriptor,
    const IKernelHelper & helper,
    const DB::ObjectStoragePtr & object_storage,
    const DB::ContextPtr & context,
    const LoggerPtr & log);

/// Null for an empty set.
DB::DataLakeObjectMetadata::ExcludedRowsPtr toRowsBitmap(const DeletedRows & rows);

/// Decodes a string in the Z85 encoding (https://rfc.zeromq.org/spec/32/). Exposed for tests.
std::string decodeZ85(std::string_view encoded);

}

#endif
