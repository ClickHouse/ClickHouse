#include <Server/KeeperTCPHandlerFraming.h>

#include <Compression/CompressionInfo.h>
#include <base/types.h>
#include <base/unaligned.h>

namespace DB::KeeperTCPFraming
{

bool isRequestReady(std::string_view data, bool expect_tracing_context)
{
    if (data.size() < sizeof(Int32))
        return false;

    const auto length = unalignedLoadBigEndian<Int32>(data.data());
    if (length < 0)
        return true;

    const size_t body_end = sizeof(Int32) + static_cast<size_t>(length);
    if (data.size() < body_end)
        return false;

    if (!expect_tracing_context)
        return true;

    if (data.size() == body_end)
        return false;

    const bool has_tracing_context = data[body_end] != 0;
    if (!has_tracing_context)
        return true;

    /// `uuid\nspan_id\ntracestate\ntrace_flags\n`: `tracestate` is escaped, so it has no raw `'\n'`.
    static constexpr size_t tracing_context_lines = 4;
    size_t pos = body_end + 1;
    for (size_t line = 0; line < tracing_context_lines; ++line)
    {
        pos = data.find('\n', pos);
        if (pos == std::string_view::npos)
            return false;
        ++pos;
    }

    return true;
}

bool isCompressedBlockReady(std::string_view data)
{
    static constexpr size_t checksum_size = 16;
    if (data.size() < checksum_size + COMPRESSED_BLOCK_HEADER_SIZE)
        return false;

    /// The method byte is followed by `size_compressed`.
    const auto size_compressed = unalignedLoadLittleEndian<UInt32>(data.data() + checksum_size + 1);
    if (size_compressed < COMPRESSED_BLOCK_HEADER_SIZE)
        return true;

    return data.size() - checksum_size >= size_compressed;
}

}
