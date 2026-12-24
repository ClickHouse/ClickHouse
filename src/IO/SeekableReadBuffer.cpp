#include <Common/Exception.h>
#include <IO/SeekableReadBuffer.h>

#include <istream>

namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_READ_FROM_ISTREAM;
    extern const int NOT_IMPLEMENTED;
}

namespace
{
    template <typename CustomData>
    class SeekableReadBufferWrapper : public SeekableReadBuffer
    {
    public:
        SeekableReadBufferWrapper(SeekableReadBuffer & in_, CustomData && custom_data_)
            : SeekableReadBuffer(in_.buffer().begin(), in_.buffer().size(), in_.offset())
            , in(in_)
            , custom_data(std::move(custom_data_))
        {
            setWorkingBuffer(in.buffer(), in.offset());
        }

    private:
        SeekableReadBuffer & in;
        CustomData custom_data;

        bool nextImpl() override
        {
            in.position() = position();
            if (!in.next())
            {
                set(in.position(), 0);
                return false;
            }
            setWorkingBuffer(in.buffer(), in.offset());
            /// `next` sets the position from it after `nextImpl`: without it, the position is at the beginning of the working buffer.
            nextimpl_working_buffer_offset = in.offset();
            return true;
        }

        off_t seek(off_t off, int whence) override
        {
            in.position() = position();
            off_t new_pos = in.seek(off, whence);
            setWorkingBuffer(in.buffer(), in.offset());
            return new_pos;
        }

        off_t getPosition() override
        {
            in.position() = position();
            return in.getPosition();
        }
    };
}

size_t SeekableReadBuffer::getFileOffsetOfBufferEnd() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getFileOffsetOfBufferEnd() not implemented");
}

size_t SeekableReadBuffer::readBigAt(char * /*to*/, size_t /*n*/, size_t /*offset*/, const std::function<bool(size_t m)> & /*progress_callback*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method readBigAt() not implemented");
}

VectorWithMemoryTracking<SeekableReadBuffer::CachedRegion> SeekableReadBuffer::readBigAtRetainCells(size_t /*n*/, size_t /*offset*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method readBigAtRetainCells() not implemented");
}


std::optional<off_t> SeekableReadBuffer::tryGetPosition()
{
    try
    {
        return getPosition();
    }
    catch (...) // Ok: tryGetPosition is a try-pattern
    {
        return std::nullopt;
    }
}


std::unique_ptr<SeekableReadBuffer> wrapSeekableReadBufferReference(SeekableReadBuffer & ref)
{
    return std::make_unique<SeekableReadBufferWrapper<nullptr_t>>(ref, nullptr);
}

std::unique_ptr<SeekableReadBuffer> wrapSeekableReadBufferPointer(SeekableReadBufferPtr ptr)
{
    return std::make_unique<SeekableReadBufferWrapper<SeekableReadBufferPtr>>(*ptr, SeekableReadBufferPtr{ptr});
}

void copyFromReadBufferWithProgressCallback(ReadBuffer & in, char * to, size_t n, const std::function<bool(size_t)> & progress_callback, size_t * out_bytes_copied, bool * out_cancelled)
{
    const size_t chunk = DBMS_DEFAULT_BUFFER_SIZE;
    if (out_cancelled)
        *out_cancelled = false;

    size_t copied = 0;
    while (copied < n)
    {
        const size_t to_copy = std::min(chunk, n - copied);
        /// `readBig` so that a buffer that can read into the memory of the caller - the body of
        /// an HTTP response, for one - does that instead of copying through its own.
        const size_t gcount = in.readBig(to + copied, to_copy);

        copied += gcount;

        bool cancelled = false;
        if (gcount && progress_callback)
            cancelled = progress_callback(copied);
        *out_bytes_copied = copied;

        /// Report a cancellation even if this read was short, so that the caller does not request the rest.
        if (cancelled)
        {
            if (out_cancelled != nullptr)
                *out_cancelled = true;
            break;
        }

        /// A short read means the body ended; anything else throws from `read` itself.
        if (gcount != to_copy)
            break;
    }

    *out_bytes_copied = copied;
}

void copyFromIStreamWithProgressCallback(std::istream & istr, char * to, size_t n, const std::function<bool(size_t)> & progress_callback, size_t * out_bytes_copied, bool * out_cancelled)
{
    const size_t chunk = DBMS_DEFAULT_BUFFER_SIZE;
    if (out_cancelled)
        *out_cancelled = false;

    size_t copied = 0;
    while (copied < n)
    {
        size_t to_copy = std::min(chunk, n - copied);
        istr.read(to + copied, to_copy);
        size_t gcount = istr.gcount();

        copied += gcount;

        bool cancelled = false;
        if (gcount && progress_callback)
            cancelled = progress_callback(copied);
        *out_bytes_copied = copied;

        if (gcount != to_copy && !istr.eof())
            throw Exception(
                ErrorCodes::CANNOT_READ_FROM_ISTREAM,
                "{} at offset {}",
                istr.fail() ? "Cannot read from istream" : "Unexpected state of istream",
                copied);

        /// Report a cancellation even if this read was short, so that the caller does not request the rest.
        if (cancelled)
        {
            if (out_cancelled != nullptr)
                *out_cancelled = true;
            break;
        }

        if (gcount != to_copy)
            break;
    }

    *out_bytes_copied = copied;
}

}
