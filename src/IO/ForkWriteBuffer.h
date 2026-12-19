#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <IO/WriteBuffer.h>

#include <vector>

namespace DB
{

/** ForkWriteBuffer takes a vector of WriteBuffer and writes data to all of them
 * If the vector of WriteBufferPts is empty, then it throws an error
 * It uses the buffer of the first element as its buffer and copies data from
 * first buffer to all the other buffers
 **/
class ForkWriteBuffer : public WriteBuffer
{
public:
    using WriteBufferPtrs = VectorWithMemoryTracking<WriteBufferPtr>;
    explicit ForkWriteBuffer(WriteBufferPtrs && sources_);

    /// Forward sync to every child buffer; the base WriteBuffer::sync only flushes and would
    /// leave the underlying writers un-fsynced.
    void sync() override;

protected:
    void nextImpl() override;
    void preFinalize() override;
    void finalizeImpl() override;
    void cancelImpl() noexcept override;

private:
    WriteBufferPtrs sources;
    size_t secondary_buffer_offset = 0;
};

}
