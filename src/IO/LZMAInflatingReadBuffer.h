#pragma once

#include <IO/CompressedReadBufferWrapper.h>
#include <IO/LZMA/LZMA.h>

namespace DB
{

class ReadBuffer;

}


namespace DB
{

/// Decompresses the data in the `.xz` format, see `IO/LZMA/LZMA.h`.
class LZMAInflatingReadBuffer : public CompressedReadBufferWrapper
{
public:
    explicit LZMAInflatingReadBuffer(
        std::unique_ptr<ReadBuffer> in_,
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        char * existing_memory = nullptr,
        size_t alignment = 0);

    ~LZMAInflatingReadBuffer() override;

private:
    bool nextImpl() override;

    LZMA::CoderPtr decoder;
    /// The part of the buffer of the nested stream that is not decompressed yet.
    const UInt8 * input_pos = nullptr;
    const UInt8 * input_end = nullptr;
    bool has_read_input = false;
    bool eof_flag = false;
};

}
