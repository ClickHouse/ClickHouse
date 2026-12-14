#pragma once

#include <IO/ReadBuffer.h>

#include <algorithm>


namespace DB
{

/// Returns the bytes of a memory region in pieces of at most `piece_size` bytes, as a socket does,
/// so that a fuzzer also covers the code for the boundaries of the buffers of the reader.
class PiecewiseReadBuffer : public ReadBuffer
{
public:
    PiecewiseReadBuffer(const char * data_, size_t size_, size_t piece_size_)
        : ReadBuffer(nullptr, 0)
        , data(data_)
        , end(data_ + size_)
        , piece_size(std::max<size_t>(piece_size_, 1))
    {
    }

private:
    const char * data;
    const char * const end;
    const size_t piece_size;

    bool nextImpl() override
    {
        if (data == end)
            return false;

        const size_t size = std::min<size_t>(piece_size, end - data);
        BufferBase::set(const_cast<char *>(data), size, 0);
        data += size;
        return true;
    }
};

}
