#pragma once

#include <Processors/ISource.h>
#include <Common/Logger.h>
#include <Compression/CompressedReadBuffer.h>
#include <Formats/NativeReader.h>

namespace DB
{

/// Reads an exchange stream. Its rows are not counted as read: the producer task reports the rows it read.
class NativeCompressedSource final : public ISource
{
public:
    NativeCompressedSource(SharedHeader header_, std::unique_ptr<ReadBuffer> in_, const String & stream_name_, UInt64 native_revision_)
        : ISource(std::move(header_), /*enable_auto_progress=*/ false)
        , stream_name(stream_name_)
        , native_revision(native_revision_)
        , in(std::move(in_))
    {
    }

    String getName() const override { return "NativeCompressedSource"; }

private:
    Chunk generate() override;

    const String stream_name;
    const UInt64 native_revision;

    std::unique_ptr<ReadBuffer> in;
    std::unique_ptr<CompressedReadBuffer> compressed_buf;
    std::unique_ptr<NativeReader> reader;
    LoggerPtr log = getLogger("NativeCompressedSource");
};

}
