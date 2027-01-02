#include <IO/ReadBuffer.h>
#include <IO/QueryReadCancellationException.h>
#include <IO/ByteRangeSet.h>
#include <IO/ReadBufferWrapperBase.h>

#include <Common/Logger.h>
#include <Common/StackTrace.h>
#include <Common/logger_useful.h>
#include <Common/Exception.h>
#include <Core/LogsLevel.h>

#include <exception>


namespace DB
{

namespace ErrorCodes
{
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int CANNOT_READ_ALL_DATA;
}

void ReadBuffer::setRequestMap(ByteRangeSet /* ranges */)
{
}

namespace
{
    template <typename CustomData>
    class ReadBufferWrapper : public ReadBuffer, public ReadBufferWrapperBase
    {
    public:
        ReadBufferWrapper(ReadBuffer & in_, CustomData && custom_data_)
            : ReadBuffer(in_.position(), in_.available(), 0), in(in_), custom_data(std::move(custom_data_))
        {
            setWorkingBuffer(in.buffer().subrange(in.position(), in.buffer().end()), 0);
        }

        [[nodiscard]] const ReadBuffer & getWrappedReadBuffer() const override { return in; }

        bool poll(size_t timeout_microseconds) override
        {
            if (hasPendingData())
                return true;

            in.position() = position();
            return in.poll(timeout_microseconds);
        }

    private:
        ReadBuffer & in;
        CustomData custom_data;

        bool nextImpl() override
        {
            in.position() = position();
            if (!in.next())
            {
                set(in.position(), 0);
                return false;
            }
            setWorkingBuffer(in.buffer().subrange(in.position(), in.buffer().end()), 0);
            return true;
        }
    };
}

void ReadBufferFastPath::readStrict(char * to, size_t n)
{
    size_t read_bytes = read(to, n);
    if (n != read_bytes)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
                        "Cannot read all data. Bytes read: {}. Bytes expected: {}.", read_bytes, std::to_string(n));
}

void ReadBuffer::readBigStrict(char * to, size_t n, size_t padding)
{
    size_t read_bytes = readBigWithPadding(to, n, padding);
    if (n != read_bytes)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
                        "Cannot read all data. Bytes read: {}. Bytes expected: {}.", read_bytes, std::to_string(n));
}

NO_INLINE bool ReadBufferFastPath::refill()
{
    if (never_refills)
    {
        chassert(!hasPendingData());
        chassert(!canceled, "ReadBuffer is canceled. Can't read from it.");

        bytes += offset();
        working_buffer = Buffer(pos, pos);
        return false;
    }

    return static_cast<ReadBuffer &>(*this).next();
}

void ReadBufferFastPath::throwReadAfterEOF()
{
    throw Exception(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF, "Attempt to read after eof");
}

std::unique_ptr<ReadBuffer> wrapReadBufferReference(ReadBuffer & ref)
{
    return std::make_unique<ReadBufferWrapper<nullptr_t>>(ref, nullptr);
}

std::unique_ptr<ReadBuffer> wrapReadBufferPointer(ReadBufferPtr ptr)
{
    return std::make_unique<ReadBufferWrapper<ReadBufferPtr>>(*ptr, ReadBufferPtr{ptr});
}

void ReadBuffer::cancel()
{
    if (std::current_exception())
    {
        if (!current_exception_cast<const QueryReadCancellationException *>())
            tryLogCurrentException(getLogger("ReadBuffer"), "ReadBuffer is canceled by the exception", LogsLevel::debug);
    }
    else
        LOG_DEBUG(getLogger("ReadBuffer"), "ReadBuffer is canceled at {}", StackTrace().toString());

    canceled = true;
}

bool ReadBuffer::next()
{
    chassert(!hasPendingData());
    chassert(position() <= working_buffer.end());
    chassert(!isCanceled(), "ReadBuffer is canceled. Can't read from it.");

    bytes += offset();
    bool res = false;
    try
    {
        res = nextImpl();
    }
    catch (...)
    {
        cancel();
        throw;
    }

    if (!res)
    {
        working_buffer = Buffer(pos, pos);
    }
    else
    {
        /// It might happen that we need to skip all data in the buffer,
        /// in this case we should call next() one more time to load new data.
        if (nextimpl_working_buffer_offset == working_buffer.size())
        {
            pos = working_buffer.end();
            nextimpl_working_buffer_offset = 0;
            return next();
        }

        pos = working_buffer.begin() + std::min(nextimpl_working_buffer_offset, working_buffer.size());
        chassert(position() < working_buffer.end());
    }
    nextimpl_working_buffer_offset = 0;

    chassert(position() <= working_buffer.end());

    return res;
}
}
