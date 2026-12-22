#pragma once

#include <IO/CompressedReadBufferWrapper.h>
#include <IO/CompressionMethod.h>
#include <IO/ReadBuffer.h>
#include <IO/ZstdContext.h>

#include <zstd.h>


namespace DB
{
namespace ErrorCodes
{
}

class ZstdInflatingReadBuffer : public CompressedReadBufferWrapper
{
public:
    /// Return all decoded bytes before checking for an unfinished frame at EOF.
    /// If `throw_on_truncated_input_` is true, an unfinished frame raises an exception.
    /// If false, accept unfinished frames to support recovery of appendable logs.
    explicit ZstdInflatingReadBuffer(
        std::unique_ptr<ReadBuffer> in_,
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        char * existing_memory = nullptr,
        size_t alignment = 0,
        int zstd_window_log_max = 0,
        bool throw_on_truncated_input_ = true);

private:
    bool nextImpl() override;

    ZstdDCtxPtr dctx;
    ZSTD_inBuffer input{};
    ZSTD_outBuffer output{};
    const bool throw_on_truncated_input;
    bool eof_flag = false;
    bool at_frame_boundary = true; /// No frame has started, so empty input is valid.
};

}
