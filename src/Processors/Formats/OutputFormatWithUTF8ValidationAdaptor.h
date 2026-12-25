#pragma once

#include <Processors/Formats/IOutputFormat.h>
#include <Processors/Formats/IRowOutputFormat.h>

#include <IO/PeekableWriteBuffer.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferValidUTF8.h>

#include <Common/logger_useful.h>

namespace DB
{

/// The buffers a format writes through on top of its output buffer: an optional buffer that replaces invalid
/// UTF-8 sequences and, on top of it, an optional buffer that can roll back a partially written row
/// (see `RowOutputFormatWithExceptionHandlerAdaptor`).
class FormatWriteBuffers
{
public:
    explicit FormatWriteBuffers(WriteBuffer & out_) : out(out_) {}

    void enableUTF8Validation();
    void enableRollback();

    /// The buffer the format writes into.
    [[nodiscard]] WriteBuffer * top();
    [[nodiscard]] PeekableWriteBuffer * peekable() { return peekable_out.get(); }

    void next();

    /// The peekable buffer writes directly into the memory of the buffer it wraps and remembers its
    /// own write position there. Under a framing format that wrapped buffer is the framing payload
    /// buffer, which the framing finalizes and restarts at every packet boundary, so the position
    /// this buffer holds is stale afterwards and the next row would be written past the end of the
    /// payload buffer. Re-attach it to the restarted buffer.
    void reattach();

    void finalize();
    void reset();

private:
    [[nodiscard]] WriteBuffer * validatingOrOut();

    WriteBuffer & out;
    /// Validates UTF-8 sequences, replaces bad sequences with replacement character.
    std::unique_ptr<WriteBuffer> validating_ostr;
    std::unique_ptr<PeekableWriteBuffer> peekable_out;
};

template <typename Base>
class OutputFormatWithUTF8ValidationAdaptorBase : public Base
{
    static_assert(std::is_same_v<Base, IOutputFormat> || std::is_same_v<Base, IRowOutputFormat>);

public:
    OutputFormatWithUTF8ValidationAdaptorBase(SharedHeader header, WriteBuffer & out_, bool validate_utf8)
        : Base(std::move(header), out_), format_buffers(out_)
    {
        bool values_can_contain_invalid_utf8 = false;
        for (const auto & type : this->getPort(IOutputFormat::PortKind::Main).getHeader().getDataTypes())
        {
            if (!type->textCanContainOnlyValidUTF8())
                values_can_contain_invalid_utf8 = true;
        }

        if (validate_utf8 && values_can_contain_invalid_utf8)
            format_buffers.enableUTF8Validation();
    }

    void flushImpl() override
    {
        format_buffers.next();
        Base::flushImpl();
    }

    void reattachBuffers() override { format_buffers.reattach(); }
    void finalizeBuffers() override { format_buffers.finalize(); }
    void resetFormatterImpl() override { format_buffers.reset(); }

protected:
    /// Returns buffer that should be used in derived classes instead of out.
    WriteBuffer * getWriteBufferPtr() override { return format_buffers.top(); }

    FormatWriteBuffers format_buffers;
};

using OutputFormatWithUTF8ValidationAdaptor = OutputFormatWithUTF8ValidationAdaptorBase<IOutputFormat>;
using RowOutputFormatWithUTF8ValidationAdaptor = OutputFormatWithUTF8ValidationAdaptorBase<IRowOutputFormat>;

}
