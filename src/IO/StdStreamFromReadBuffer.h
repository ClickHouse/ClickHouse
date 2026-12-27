#pragma once

#include <IO/StdStreamBufFromReadBuffer.h>
#include <iostream>
#include <memory>


namespace DB
{
class ReadBuffer;

/// `std::iostream`-compatible wrapper around a ReadBuffer.
class StdStreamFromReadBuffer : public std::iostream
{
public:
    using Base = std::iostream;
    StdStreamFromReadBuffer(std::unique_ptr<ReadBuffer> buf, size_t size);
    StdStreamFromReadBuffer(ReadBuffer & buf, size_t size);
    StdStreamBufFromReadBuffer * rdbuf() const { return const_cast<StdStreamBufFromReadBuffer *>(&stream_buf); }

private:
    StdStreamBufFromReadBuffer stream_buf;
};

}
