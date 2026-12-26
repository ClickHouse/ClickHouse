#pragma once

#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <filesystem>
#include <optional>

namespace DB
{

/// A file that a format schema is parsed from, with its state before it is read.
struct FormatSchemaFile
{
    String path;
    std::filesystem::file_time_type modification_time;
    uintmax_t size = 0;

    /// Returns nothing if it is not a regular file.
    static std::optional<FormatSchemaFile> stat(const String & path);
};

using FormatSchemaFiles = VectorWithMemoryTracking<FormatSchemaFile>;

}
