#pragma once

#include <IO/StdStreamBufFromReadBuffer.h>
#include <iostream>
#include <memory>


namespace DB
{
class ReadBuffer;

/// `std::istream`-compatible wrapper around a ReadBuffer.
class StdIStreamFromReadBuffer : public std::istream
{
public:
    using Base = std::istream;
    StdIStreamFromReadBuffer(std::unique_ptr<ReadBuffer> buf, size_t size);
    StdIStreamFromReadBuffer(ReadBuffer & buf, size_t size);
    StdStreamBufFromReadBuffer * rdbuf() const { return const_cast<StdStreamBufFromReadBuffer *>(&stream_buf); }

private:
    StdStreamBufFromReadBuffer stream_buf;
};

}
