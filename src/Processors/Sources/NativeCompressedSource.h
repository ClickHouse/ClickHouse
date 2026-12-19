#pragma once

#include <Processors/ISource.h>
#include <Common/Logger.h>
#include <Compression/CompressedReadBuffer.h>
#include <Formats/NativeReader.h>

namespace DB
{

/// Reads an exchange from a temporary file. The task that sent the rows read them, so they are not counted as read again.
class NativeCompressedSource final : public ISource
{
public:
    NativeCompressedSource(SharedHeader header_, std::unique_ptr<ReadBuffer> in_, const String & stream_name_)
        : ISource(std::move(header_), false)
        , stream_name(stream_name_)
        , in(std::move(in_))
    {
    }

    String getName() const override { return "NativeCompressedSource"; }

private:
    Chunk generate() override;

    const String stream_name;

    std::unique_ptr<ReadBuffer> in;
    std::unique_ptr<CompressedReadBuffer> compressed_buf;
    std::unique_ptr<NativeReader> reader;
    LoggerPtr log = getLogger("NativeCompressedSource");
};

}
