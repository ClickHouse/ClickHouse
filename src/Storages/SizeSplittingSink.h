#pragma once

#include <Formats/FormatSettings.h>
#include <IO/CompressionMethod.h>
#include <IO/WriteBuffer.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Processors/Sinks/SinkToStorage.h>

#include <functional>

namespace DB
{

struct IPartitionStrategy;

/// Only `INSERT INTO FUNCTION` can opt in. Tables always write their configured paths as usual.
size_t getOutputFileSizeLimit(const ASTPtr & query, const ContextPtr & context);

/// The destination opens one file at a time and decides how to handle an existing file.
/// The sink handles numbering, formatting, compression and rotation independently for each partition.
struct SplitFileOutput
{
    static constexpr auto FILE_ID_WILDCARD = "{_file_id}";

    struct File
    {
        std::unique_ptr<WriteBuffer> buffer;
        size_t initial_size = 0;
    };

    size_t limit;
    String format;
    CompressionMethod compression;
    std::optional<FormatSettings> format_settings;
    ContextPtr context;
    /// An empty result skips an occupied number when creating a new file on insert.
    std::function<File(const String &)> open_file;

    SinkPtr createSink(SharedHeader header, const String & path, const std::shared_ptr<IPartitionStrategy> & partition_strategy) &&;
};

}
