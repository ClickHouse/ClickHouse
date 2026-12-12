#pragma once

#include "config.h"

#if USE_DELTA_KERNEL_RS

#include <Core/NamesAndTypes.h>
#include <delta_kernel_ffi.hpp>
#include <Poco/JSON/Array.h>
#include <exception>
#include <unordered_set>

struct SharedSnapshot;
struct SharedGlobalScanState;

namespace DeltaLake
{

struct TableSchemaResult
{
    DB::NamesAndTypesList schema;
    /// Logical name to physical name mapping, for columnMapping.mode = 'name'.
    DB::NameToNameMap physical_names_map;
    /// Dotted paths of the `timestamp_ntz` leaves, spelled as the Parquet writer spells a column path:
    /// a struct field's own name, `element` for an array child, `key`/`value` for a map's.
    std::unordered_set<String> timestamp_ntz_paths;
    /// Dotted paths of the Delta `binary` fields (shown as `String` in `schema`), spelled like `timestamp_ntz_paths`.
    DB::NameSet binary_columns;
};

/// Get table schema and physical column map (logical name to physical name mapping).
/// Represents table schema from DeltaLake metadata.
/// Contains partition columns.
/// `engine` is required by `::get_from_metadata_map`.
TableSchemaResult getTableSchemaFromSnapshot(
    ::SharedSnapshot * snapshot,
    ::SharedExternEngine * engine);

/// Get read schema.
/// Represents read schema based on data files.
DB::NamesAndTypesList getReadSchemaFromSnapshot(::SharedScan * scan, ::SharedExternEngine * engine);

struct WriteSchemaResult
{
    DB::NamesAndTypesList schema;
    std::unordered_set<String> timestamp_ntz_paths;
};

WriteSchemaResult getWriteSchema(::SharedWriteContext * write_context, ::SharedExternEngine * engine);

/// Get list of partition columns.
/// Read schema does not contain partition columns,
/// therefore partition columns are passed separately.
DB::Names getPartitionColumnsFromSnapshot(::SharedSnapshot * snapshot);

TableSchemaResult convertToClickHouseSchema(::SharedSchema * schema, ::SharedExternEngine * engine);

/// Raw Delta `StructType.fields` JSON for the snapshot's logical schema, preserving the exact Delta types
/// (`binary`, `timestamp_ntz`, `decimal(p,s)`, nested array/map/struct) that `convertToClickHouseSchema`
/// collapses. Used for catalog registration so the registered schema matches the `_delta_log` on storage.
Poco::JSON::Array::Ptr getDeltaSchemaFieldsFromSnapshot(::SharedSnapshot * snapshot);

/// Which of `columns` are Delta `timestamp` rather than `timestamp_ntz`: the first is adjusted to UTC, the
/// second has no time zone, and every schema above collapses both to `DateTime64(6)`.
DB::NameSet getUtcAdjustedTimestampColumns(::SharedSnapshot * snapshot, const DB::Names & columns);

/// Validate that every column type round-trips through Delta metadata (throwing otherwise) before the create-table FFI.
void validateSchemaForDeltaCreate(const DB::NamesAndTypesList & schema);

/// Caller-owned state for the kernel create-schema visitor: the schema to visit plus any exception it raised.
struct KernelCreateSchemaState
{
    const DB::NamesAndTypesList * schema_list = nullptr;
    std::exception_ptr exception;
};

/// Build a delta-kernel `EngineSchema` over `state.schema_list`; `state` must outlive the FFI call.
::EngineSchema buildKernelEngineSchema(KernelCreateSchemaState & state);

}

#endif
