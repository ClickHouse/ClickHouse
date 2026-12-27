#include <IO/WithFileSize.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/CompressedReadBufferWrapper.h>
#include <IO/ReadBufferFromFileDecorator.h>
#include <IO/ReadBufferWrapperBase.h>
#include <IO/UTFConvertingReadBuffer.h>
#include <IO/PeekableReadBuffer.h>

#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_FILE_SIZE;
}

size_t WithFileSize::getFileSize()
{
    if (auto maybe_size = tryGetFileSize())
        return *maybe_size;

    throw Exception(ErrorCodes::UNKNOWN_FILE_SIZE, "Cannot find out file size");
}

template <typename T>
static std::optional<size_t> tryGetFileSize(T & in)
{
    if (auto * with_file_size = dynamic_cast<WithFileSize *>(&in))
        return with_file_size->tryGetFileSize();

    return std::nullopt;
}

template <typename T>
static size_t getFileSize(T & in)
{
    if (auto maybe_size = tryGetFileSize(in))
        return *maybe_size;

    throw Exception(ErrorCodes::UNKNOWN_FILE_SIZE, "Cannot find out file size");
}

std::optional<size_t> tryGetFileSizeFromReadBuffer(ReadBuffer & in)
{
    if (auto * delegate = dynamic_cast<ReadBufferFromFileDecorator *>(&in))
        return tryGetFileSize(delegate->getWrappedReadBuffer());
    if (auto * compressed = dynamic_cast<CompressedReadBufferWrapper *>(&in))
        return tryGetFileSize(compressed->getWrappedReadBuffer());
    return tryGetFileSize(in);
}

size_t getFileSizeFromReadBuffer(ReadBuffer & in)
{
    if (auto maybe_size = tryGetFileSizeFromReadBuffer(in))
        return *maybe_size;

    throw Exception(ErrorCodes::UNKNOWN_FILE_SIZE, "Cannot find out file size");
}

bool isBufferWithFileSize(const ReadBuffer & in)
{
    if (const auto * delegate = dynamic_cast<const ReadBufferFromFileDecorator *>(&in))
    {
        return delegate->isWithFileSize();
    }
    if (const auto * wrapper = dynamic_cast<const ReadBufferWrapperBase *>(&in))
    {
        return isBufferWithFileSize(wrapper->getWrappedReadBuffer());
    }

    return dynamic_cast<const WithFileSize *>(&in) != nullptr;
}

namespace
{

size_t adjustIntraBufferOffset(size_t base_offset, const ReadBuffer & outer, const ReadBuffer & inner)
{
    const size_t outer_offset = outer.offset();
    const size_t inner_offset = inner.offset();
    if (outer_offset >= inner_offset)
    {
        return base_offset + (outer_offset - inner_offset);
    }

    const size_t rewind = inner_offset - outer_offset;
    return base_offset >= rewind ? base_offset - rewind : 0;
}

/// Returns `{offset_in_bytes, shares_raw_byte_units}`.
/// When `shares_raw_byte_units` is true, outer passthrough wrappers (`PeekableReadBuffer` or
/// `UTFConvertingReadBuffer` in UTF-8 passthrough mode) adjust the offset for their intra-buffer cursor
/// without mutating wrapped buffers or mixing compressed/UTF-16 byte units with UTF-8 offsets.
std::pair<size_t, bool> getDataOffsetAndRawnessMaybeCompressed(const ReadBuffer & in)
{
    if (const auto * delegate = dynamic_cast<const ReadBufferFromFileDecorator *>(&in))
    {
        const auto & wrapped = delegate->getWrappedReadBuffer();
        auto [offset, is_raw] = getDataOffsetAndRawnessMaybeCompressed(wrapped);
        if (is_raw)
        {
            const size_t delegate_buf_size = delegate->offset() + delegate->available();
            const size_t wrapped_buf_size = wrapped.offset() + wrapped.available();
            if (delegate_buf_size > 0 && wrapped_buf_size == 0)
            {
                offset += delegate->offset();
            }
            else if (delegate_buf_size == wrapped_buf_size && delegate_buf_size > 0)
            {
                offset = adjustIntraBufferOffset(offset, *delegate, wrapped);
            }
        }
        return {offset, is_raw};
    }
    if (const auto * compressed = dynamic_cast<const CompressedReadBufferWrapper *>(&in))
    {
        return {getDataOffsetMaybeCompressed(compressed->getWrappedReadBuffer()), false};
    }
    if (const auto * utf_converting = dynamic_cast<const UTFConvertingReadBuffer *>(&in))
    {
        if (auto converted_offset = utf_converting->getConvertedSourceOffset())
        {
            return {*converted_offset, false};
        }

        const auto & wrapped = utf_converting->getWrappedReadBuffer();
        auto [offset, is_raw] = getDataOffsetAndRawnessMaybeCompressed(wrapped);
        if (!is_raw || !utf_converting->isPassthroughUTF8())
        {
            return {offset, false};
        }

        return {adjustIntraBufferOffset(offset, *utf_converting, wrapped), true};
    }
    if (const auto * peekable = dynamic_cast<const PeekableReadBuffer *>(&in))
    {
        const auto & sub_buf = peekable->getSubBuffer();
        if (const auto * utf_converting = dynamic_cast<const UTFConvertingReadBuffer *>(&sub_buf))
        {
            /// The cursor of the converting buffer is not advanced by reads from the peekable buffer,
            /// so interpolate at the position of the peekable buffer instead.
            /// When reading from the sub-buffer, both buffers share the same working buffer.
            /// When reading from own memory, the unread data was copied from the sub-buffer before its position.
            const auto converted_offset = peekable->isReadingFromOwnMemory()
                ? utf_converting->getConvertedSourceOffset(utf_converting->offset(), peekable->available())
                : utf_converting->getConvertedSourceOffset(peekable->offset(), 0);
            if (converted_offset)
            {
                return {*converted_offset, false};
            }
        }

        auto [offset, is_raw] = getDataOffsetAndRawnessMaybeCompressed(sub_buf);
        if (!is_raw)
        {
            return {offset, false};
        }

        if (!peekable->isReadingFromOwnMemory())
        {
            offset = adjustIntraBufferOffset(offset, *peekable, sub_buf);
        }
        else
        {
            const size_t unread = peekable->available();
            offset = offset >= unread ? offset - unread : 0;
        }
        return {offset, true};
    }

    return {in.count(), true};
}

}

size_t getDataOffsetMaybeCompressed(const ReadBuffer & in)
{
    return getDataOffsetAndRawnessMaybeCompressed(in).first;
}

bool canUseDirectCountForDataOffset(const ReadBuffer & in)
{
    if (const auto * delegate = dynamic_cast<const ReadBufferFromFileDecorator *>(&in))
    {
        return canUseDirectCountForDataOffset(delegate->getWrappedReadBuffer());
    }
    if (dynamic_cast<const CompressedReadBufferWrapper *>(&in))
    {
        return false;
    }
    if (const auto * utf_converting = dynamic_cast<const UTFConvertingReadBuffer *>(&in))
    {
        if (!utf_converting->isPassthroughUTF8())
        {
            return false;
        }
        return canUseDirectCountForDataOffset(utf_converting->getWrappedReadBuffer());
    }
    if (const auto * peekable = dynamic_cast<const PeekableReadBuffer *>(&in))
    {
        return canUseDirectCountForDataOffset(peekable->getSubBuffer());
    }

    return true;
}

}
