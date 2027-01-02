#pragma once

#include <cstring>
#include <memory>
#include <span>

#include <Common/Priority.h>
#include <IO/BufferBase.h>
#include <Common/Exception.h>


namespace DB
{

class ByteRangeSet;

static constexpr auto DEFAULT_PREFETCH_PRIORITY = Priority{0};

/// The inline fast paths of `ReadBuffer`, in a class without virtual functions. It exists only as the base of a `ReadBuffer`.
class ReadBufferFastPath : public BufferBase
{
public:
    ReadBufferFastPath(const ReadBufferFastPath &) = delete;
    ReadBufferFastPath & operator=(const ReadBufferFastPath &) = delete;

    void nextIfAtEnd()
    {
        if (!hasPendingData())
            refill();
    }

    /// Unlike std::istream, it returns true if all data was read
    /// (and not in case there was an attempt to read after the end).
    /// If at the moment the position is at the end of the buffer, it calls the next() method.
    /// That is, it has a side effect - if the buffer is over, then it updates it and set the position to the beginning.
    ///
    /// Try to read after the end should throw an exception.
    bool ALWAYS_INLINE eof()
    {
        return !hasPendingData() && !refill();
    }

    void ignore()
    {
        if (!eof())
            ++pos;
        else
            throwReadAfterEOF();
    }

    void ignore(size_t n)
    {
        while (n != 0 && !eof())
        {
            size_t bytes_to_ignore = std::min(static_cast<size_t>(working_buffer.end() - pos), n);
            pos += bytes_to_ignore;
            n -= bytes_to_ignore;
        }

        if (n)
            throwReadAfterEOF();
    }

    /// You could call this method `ignore`, and `ignore` call `ignoreStrict`.
    size_t tryIgnore(size_t n)
    {
        size_t bytes_ignored = 0;

        while (bytes_ignored < n && !eof())
        {
            size_t bytes_to_ignore = std::min(static_cast<size_t>(working_buffer.end() - pos), n - bytes_ignored);
            pos += bytes_to_ignore;
            bytes_ignored += bytes_to_ignore;
        }

        return bytes_ignored;
    }

    size_t ignoreAll()
    {
        return tryIgnore(std::numeric_limits<size_t>::max());
    }

    /// Peeks a single byte.
    bool ALWAYS_INLINE peek(char & c)
    {
        if (eof())
            return false;
        c = *pos;
        return true;
    }

    /// Reads a single byte.
    [[nodiscard]] bool ALWAYS_INLINE read(char & c)
    {
        if (peek(c))
        {
            ++pos;
            return true;
        }

        return false;
    }

    void ALWAYS_INLINE readStrict(char & c)
    {
        if (read(c))
            return;
        throwReadAfterEOF();
    }

    /// Reads as many as there are, no more than n bytes.
    [[nodiscard]] size_t read(char * to, size_t n)
    {
        size_t bytes_copied = 0;

        while (bytes_copied < n && !eof())
        {
            size_t bytes_to_copy = std::min(static_cast<size_t>(working_buffer.end() - pos), n - bytes_copied);
            ::memcpy(to + bytes_copied, pos, bytes_to_copy);
            pos += bytes_to_copy;
            bytes_copied += bytes_to_copy;
        }

        return bytes_copied;
    }

    /// Reads n bytes with read, if there are less - throws an exception.
    void readStrict(char * to, size_t n);
    void readStrict(std::span<char> to) { readStrict(to.data(), to.size()); }

protected:
    NO_INLINE bool refill();

    [[noreturn]] static void throwReadAfterEOF();

    /// Set by buffers whose whole input is in `working_buffer` and whose `nextImpl` always returns false.
    bool never_refills = false;

private:
    friend class ReadBuffer;

    ReadBufferFastPath(Position ptr, size_t size, size_t offset) : BufferBase(ptr, size, offset) {}
    ~ReadBufferFastPath() = default;
};

/// A simple abstract class for buffered data reading (char sequences) from somewhere.
/// Unlike std::istream, it provides access to the internal buffer,
/// and also allows you to manually manage the position inside the buffer.
///
/// Note! `char *`, not `const char *` is used
/// (so that you can take out the common code into BufferBase, and also so that you can fill the buffer in with new data).
/// This causes inconveniences - for example, when using ReadBuffer to read from a chunk of memory const char *,
/// you have to use const_cast.
///
/// Derived classes must implement the nextImpl() method.
class ReadBuffer : public ReadBufferFastPath
{
public:
    /// Creates a buffer and sets a piece of available data to read to zero size,
    /// so that the next() function is called to load the new data portion into the buffer at the first try.
    ReadBuffer(Position ptr, size_t size) : ReadBufferFastPath(ptr, size, 0) { working_buffer.resize(0); }

    /// Used when the buffer is already full of data that can be read.
    /// (in this case, pass 0 as an offset)
    ReadBuffer(Position ptr, size_t size, size_t offset) : ReadBufferFastPath(ptr, size, offset) {}

    // Copying the read buffers can be dangerous because they can hold a lot of
    // memory or open files, so better to disable the copy constructor to prevent
    // accidental copying.
    ReadBuffer(const ReadBuffer &) = delete;

    // FIXME: behavior differs greately from `BufferBase::set()` and it's very confusing.
    void set(Position ptr, size_t size)
    {
        BufferBase::set(ptr, size, 0);
        working_buffer.resize(0);
    }

    /// Whether this buffer's nextImpl honors the external-buffer pointer set via set() -- i.e.,
    /// reads into the caller-provided memory. Defaults to false: a buffer is external-capable
    /// only if it explicitly opts in by overriding this, so a buffer whose nextImpl ignores
    /// set() is never read zero-copy. Callers that want zero-copy via set()+next() must check
    /// this first.
    [[nodiscard]] virtual bool supportsExternalBufferMode() const { return false; }

    /// read next data and fill a buffer with it; set position to the beginning of the new data
    /// (but not necessarily to the beginning of working_buffer!);
    /// return `false` in case of end, `true` otherwise; throw an exception, if something is wrong;
    ///
    /// if an exception was thrown, is the ReadBuffer left in a usable state? this varies across implementations;
    /// can the caller retry next() after an exception, or call other methods? not recommended
    bool next();

    void cancel();

    [[nodiscard]] bool isCanceled() const
    {
        return canceled;
    }

    virtual ~ReadBuffer() = default;

    /// True if the whole input is already in the working buffer and will never be refilled
    /// (e.g. ReadBufferFromMemory). Lets hot parsers take the no-copy path without an RTTI check.
    [[nodiscard]] virtual bool isMemoryBuffer() const { return false; }

    /** A method that can be more efficiently implemented in derived classes, in the case of reading large enough blocks.
      * The implementation can read data directly into `to`, without superfluous copying, if in `to` there is enough space for work.
      * For example, a CompressedReadBuffer can decompress the data directly into `to`, if the entire decompressed block fits there.
      * By default - the same as read.
      * Don't use for small reads.
      */
    [[nodiscard]] virtual size_t readBig(char * to, size_t n) { return read(to, n); }

    /** Same as readBig, but the caller allows to overwrite `padding` bytes after `to + n`,
      * so a codec that writes past the end of its output (LZ4) can decompress straight to `to`.
      */
    [[nodiscard]] virtual size_t readBigWithPadding(char * to, size_t n, size_t /*padding*/) { return readBig(to, n); }

    /** Reads n bytes with readBig, if there are less - throws an exception. */
    void readBigStrict(char * to, size_t n, size_t padding = 0);

    /// Same as `ignore(n)`; a buffer may skip a large `n` without producing the data, e.g. without decompressing it.
    virtual void ignoreBig(size_t n) { ignore(n); }

    /** Do something to allow faster subsequent call to 'nextImpl' if possible.
      * It's used for asynchronous readers with double-buffering.
      * `priority` is the `ThreadPool` priority, with which the prefetch task will be scheduled.
      * Lower value means higher priority.
      */
    virtual void prefetch(Priority) {}

    /// Wait until reading more data from this buffer is expected to complete without blocking.
    /// The default implementation keeps the previous behavior for buffers that cannot expose readiness.
    virtual bool poll(size_t /* timeout_microseconds */) { return true; }

    /**
     * Set upper bound for read range [..., position).
     * Useful for reading from remote filesystem, when it matters how much we read.
     * Doesn't affect getFileSize().
     * See also: SeekableReadBuffer::supportsRightBoundedReads().
     *
     * Behavior in weird cases is currently implementation-defined:
     *  - setReadUntilPosition() below current position,
     *  - setReadUntilPosition() above the end of the file,
     *  - seek() to a position above the until position (even if you setReadUntilPosition() to a
     *    higher value right after the seek!),
     *
     * Implementations are recommended to:
     *  - Allow the read-until-position to go below current position, e.g.:
     *      // Read block [300, 400)
     *      setReadUntilPosition(400);
     *      seek(300);
     *      next();
     *      // Read block [100, 200)
     *      setReadUntilPosition(200); // oh oh, this is below the current position, but should be allowed
     *      seek(100); // but now everything's fine again
     *      next();
     *      // (Swapping the order of seek and setReadUntilPosition doesn't help: then it breaks if the order of blocks is reversed.)
     *  - Check if new read-until-position value is equal to the current value and do nothing in this case,
     *    so that the caller doesn't have to.
     *
     * Typical implementations discard any current buffers and connections when the
     * read-until-position changes even by a small (nonzero) amount.
     */
    virtual void setReadUntilPosition(size_t /* position */) {}

    virtual void setReadUntilEnd() {}

    /// The byte ranges the caller will read until it announces another map; empty = nothing.
    /// Without a map, the caller may read the whole file. Advisory: it may bound read-ahead, never refuse a read.
    virtual void setRequestMap(ByteRangeSet ranges);

    /// The byte range [left, right) that the caller's reads never leave, for the lifetime of the buffer, unlike the
    /// request map, which changes with the reads. A cache may keep its downloads within it rather than aligning them
    /// past its edges. Advisory: it never refuses a read.
    virtual void setReadBounds(size_t /* left */, size_t /* right */) {}

protected:
    template <PaddedBufferStorage Storage>
    void setPaddedStorage(const Storage & storage, size_t storage_offset, size_t size)
    {
        BufferBase::setPaddedStorage(storage, storage_offset, size, 0);
        working_buffer.resize(0);
    }

    /// The number of bytes to ignore from the initial position of `working_buffer`
    /// buffer. Apparently this is an additional out-parameter for nextImpl(),
    /// not a real field.
    size_t nextimpl_working_buffer_offset = 0;

private:
    /** Read the next data and fill a buffer with it. It should also account for `nextimpl_working_buffer_offset` out parameter if set
      * so that after this value is applied to `pos` (see next() method) buffer still contains available data.
      * Return `false` in case of the end, `true` otherwise.
      * Throw an exception if something is wrong.
      */
    virtual bool nextImpl() { return false; }

};

using ReadBufferPtr = std::shared_ptr<ReadBuffer>;
using ReadBufferUniquePtr = std::unique_ptr<ReadBuffer>;

/// Due to inconsistencies in ReadBuffer-family interfaces:
///  - some require to fully wrap underlying buffer and own it,
///  - some just wrap the reference without ownership,
/// we need to be able to wrap reference-only buffers with movable transparent proxy-buffer.
/// The uniqueness of such wraps is responsibility of the code author.
ReadBufferUniquePtr wrapReadBufferReference(ReadBuffer & ref);
ReadBufferUniquePtr wrapReadBufferPointer(ReadBufferPtr ptr);

}
