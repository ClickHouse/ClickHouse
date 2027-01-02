#pragma once
#include "config.h"

#if USE_DELTA_KERNEL_RS
#include <Core/Types.h>
#include <Core/Names.h>
#include <Core/NamesAndTypes.h>
#include <Core/Block_fwd.h>
#include <Common/Exception.h>
#include "delta_kernel_ffi.hpp"

#include <exception>

namespace DB
{
class Block;
class Chunk;
}

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DeltaLake
{

std::string generateWritePath(const std::string & prefix, const std::string & format);

/// Build a header from `sample` with each column's type replaced by the Delta write-schema type (matched by
/// name), so the data files are written to match the Delta log (e.g. a declared `UInt8` column is stored as `short`).
DB::SharedHeader makeDeltaWriteHeader(const DB::Block & sample, const DB::NamesAndTypesList & write_schema);

/// Cast each column of `chunk` (typed by `in_header`) to the corresponding `out_header` type. With `accurate`,
/// a value that does not fit the target type throws instead of being silently truncated.
DB::Chunk castChunkToDeltaWriteSchema(const DB::Chunk & chunk, const DB::Block & in_header, const DB::Block & out_header, bool accurate);

/**
 * Helper methods for use with delta-kernel-rs.
 */
namespace KernelUtils
{
    /// Conversions functions to convert DeltaKernel string
    /// to std::string and vica versa.
    ::KernelStringSlice toDeltaString(std::string_view string);
    std::string fromDeltaString(::KernelStringSlice slice);

    /// Allocation helpers, passed to DeltaKernel.
    /// DeltaKernel would use these functions to do the allocations.
    /// We would be responsible for deallocations as well, not the library.
    void * allocateString(::KernelStringSlice slice);
    ::EngineError * allocateError(::FFIKernelError etype, ::KernelStringSlice message);

    [[noreturn]] void throwError(::EngineError * error, const std::string & from);

    /// Whether a `DELTA_KERNEL_ERROR` message means that the request was rejected because the
    /// credentials are stale, so that refreshing them and rebuilding the engine may help.
    /// S3 reports this with `ExpiredToken` / `InvalidToken` / `TokenRefreshRequired`. An expired
    /// or revoked Azure SAS is rejected with HTTP 403 and `AuthenticationFailed`, and the kernel's
    /// object store does not always keep the response body, so a bare `403 Forbidden` counts too.
    /// The callers retry only once and only when the refresh actually produced new credentials.
    bool isStaleCredentialsError(std::string_view message);

    std::string rememberCallbackException(const void * owner, std::exception_ptr exception);
    void forgetCallbackExceptions(const void * owner);

    /// Process DeltaKernel result in cases is is ::ExternResult,
    /// which means that it would either contain the result of type `T` or the error.
    template <class T>
    T unwrapResult(::ExternResult<T> result, const std::string & from)
    {
        if (result.tag == ::ExternResult<T>::Tag::Ok)
            return result.ok._0;

        if (result.tag == ::ExternResult<T>::Tag::Err)
        {
            if (result.err._0)
                throwError(result.err._0, from);

            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "Received DeltaLake unknown kernel error");
        }
        throw DB::Exception(
            DB::ErrorCodes::LOGICAL_ERROR,
            "Invalid error ExternResult tag found");
    }
};

std::string getPhysicalName(const std::string & name, const DB::NameToNameMap & physical_names_map);
/// The physical name of the table column `column_name`: the name itself without column mapping.
std::string getPhysicalColumnName(const std::string & column_name, const DB::NameToNameMap & physical_names_map);
std::optional<std::string> tryGetPhysicalName(const std::string & name, const DB::NameToNameMap & physical_names_map);
/// Keys of the physical names map: field names from the table column down, joined with dots. A dot or a backslash
/// inside a name is escaped with a backslash, so a column `a.b` and the field `b` of a column `a` have different keys.
std::string appendToLogicalPath(const std::string & logical_path, const std::string & field_name);

/// Replaces the logical names of the fields of the structs inside `type` (of a column with the logical path
/// `parent_logical_name` and the physical name `parent_physical_name`) with their physical names.
DB::DataTypePtr replaceTypeNamesToPhysicalRecursively(
    const DB::DataTypePtr & type,
    const std::string & parent_logical_name,
    const std::string & parent_physical_name,
    const DB::NameToNameMap & physical_names_map);

}

#endif
