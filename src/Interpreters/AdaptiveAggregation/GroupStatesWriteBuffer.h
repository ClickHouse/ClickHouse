#pragma once

#include <algorithm>
#include <functional>
#include <utility>

#include <Common/PODArray.h>
#include <IO/AutoFinalizedWriteBuffer.h>
#include <IO/WriteBuffer.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>

namespace DB
{

/// A batch of serialized states. The size of a group is unknown until its last aggregate
/// finishes. If the group fills the buffer, `start_stream` writes its header and returns the
/// partition stream for the buffered prefix and all subsequent chunks.
class GroupStatesWriteBufferImpl : public WriteBuffer
{
public:
    explicit GroupStatesWriteBufferImpl(std::function<WriteBuffer &()> start_stream_)
        : WriteBuffer(nullptr, 0)
        , start_stream(std::move(start_stream_))
        , memory(adaptive_group_write_batch_bytes)
    {
        clear();
    }

    /// Drops the groups in memory.
    void clear() { set(memory.data(), memory.size()); }

    /// What follows are the states of the next group.
    void startGroup()
    {
        group_begin = size();
        if (group_begin == memory.size())
            memory.resize(2 * memory.size());
        setWindow(group_begin);
    }

    /// Returns whether the group went directly to the partition stream.
    bool finishGroup()
    {
        if (!stream)
            return false;
        if (size() != group_begin)
            writeChunk();
        stream = nullptr;
        pos = working_buffer.begin();
        return true;
    }

    /// The groups since `clear`.
    [[nodiscard]] const char * data() const { return memory.data(); }
    [[nodiscard]] size_t size() const { return pos - memory.data(); }

private:
    void nextImpl() override
    {
        size_t window_begin = size();
        if (stream || window_begin - group_begin == adaptive_group_buffer_bytes)
        {
            if (!stream)
                stream = &start_stream();
            writeChunk();
            window_begin = group_begin;
        }
        else if (window_begin == memory.size())
            memory.resize(2 * memory.size());
        setWindow(window_begin);
    }

    void finalizeImpl() override {}

    void writeChunk()
    {
        stream->write(memory.data() + group_begin, size() - group_begin);
    }

    void setWindow(size_t begin)
    {
        const size_t end = std::min(memory.size(), group_begin + adaptive_group_buffer_bytes);
        set(memory.data() + begin, end - begin);
    }

    const std::function<WriteBuffer &()> start_stream;
    PODArray<char> memory;
    size_t group_begin = 0;
    WriteBuffer * stream = nullptr;
};

using GroupStatesWriteBuffer = AutoFinalizedWriteBuffer<GroupStatesWriteBufferImpl>;

}
