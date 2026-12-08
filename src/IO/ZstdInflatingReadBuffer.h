#pragma once

#include <IO/CompressedReadBufferWrapper.h>
#include <IO/CompressionMethod.h>
#include <IO/ZstdContext.h>

#include <zstd.h>


namespace DB
{

class ReadBuffer;

}


namespace DB
{
namespace ErrorCodes
{
}

class ZstdInflatingReadBuffer : public CompressedReadBufferWrapper
{
public:
    /// If `throw_on_truncated_input_` is set, the end of the input inside of a frame is an exception.
    /// Otherwise it is the end of the data: what is decompressed by that moment is returned without an error.
    explicit ZstdInflatingReadBuffer(
        std::unique_ptr<ReadBuffer> in_,
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        char * existing_memory = nullptr,
        size_t alignment = 0,
        int zstd_window_log_max = 0,
        bool throw_on_truncated_input_ = false);

private:
    bool nextImpl() override;

    ZstdDCtxPtr dctx;
    ZSTD_inBuffer input{};
    ZSTD_outBuffer output{};
    const bool throw_on_truncated_input;
    bool eof_flag = false;
};

}
