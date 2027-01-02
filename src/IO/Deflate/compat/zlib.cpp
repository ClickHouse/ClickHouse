/// The implementation of the API of zlib (see zlib.h in this directory) on top of the DEFLATE library.

#include <zlib.h>

#include <IO/Deflate/Deflate.h>
#include <IO/Deflate/FormatConstants.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <new>


namespace
{

using namespace DB::Deflate;

/// --- Memory ---

/// The functions that the application gave for allocations, or the default ones.
/// They are not compared with anything: the linker may fold identical functions, so the addresses tell nothing.
struct Allocator
{
    alloc_func zalloc = nullptr;
    free_func zfree = nullptr;
    voidpf opaque = nullptr;

    [[nodiscard]] void * allocate(size_t size) const
    {
        if (zalloc)
            return zalloc(opaque, 1, static_cast<uInt>(size));
        return malloc(size); /// NOLINT(cppcoreguidelines-no-malloc,hicpp-no-malloc)
    }

    void deallocate(void * ptr) const
    {
        if (!ptr)
            return;
        if (zfree)
            zfree(opaque, ptr);
        else
            free(ptr); /// NOLINT(cppcoreguidelines-no-malloc,hicpp-no-malloc)
    }
};

Allocator makeAllocator(z_streamp strm)
{
    Allocator res;
    if (strm->zalloc && strm->zfree)
    {
        res.zalloc = strm->zalloc;
        res.zfree = strm->zfree;
        res.opaque = strm->opaque;
    }
    return res;
}

void * allocateForCompressor(void * opaque, size_t size, bool)
{
    return static_cast<const Allocator *>(opaque)->allocate(size);
}

void freeForCompressor(void * opaque, void * ptr, size_t)
{
    static_cast<const Allocator *>(opaque)->deallocate(ptr);
}

bool isVersionCompatible(const char * version, int stream_size)
{
    return version && version[0] == ZLIB_VERSION[0] && stream_size == static_cast<int>(sizeof(z_stream));
}

enum class Wrapper : UInt8
{
    Raw,
    Zlib,
    Gzip,
    /// Zlib or gzip, by the first bytes. Only for decompression.
    Auto,
};


/// --- Compression ---

/** The input is gathered in a buffer and compressed in parts of this size (or less when a flush is requested),
  * each one with the previous 32 KiB as the dictionary.
  */
constexpr size_t DEFLATE_PART_SIZE = 65536;
constexpr size_t DEFLATE_HISTORY_SIZE = MAX_MATCH_OFFSET;

/// What is written after the blocks for a flush or at the end, at most: a marker of a flush, the padding, and the trailer.
constexpr size_t DEFLATE_TAIL_SIZE = 32;

struct DeflateStream
{
    enum class Status : UInt8
    {
        /// The header is not written yet.
        Init,
        Busy,
        /// The last block and the trailer are written (maybe not delivered to the output yet).
        Finished,
    };

    Allocator allocator;
    Compressor compressor;

    Wrapper wrapper = Wrapper::Zlib;
    Status status = Status::Init;
    int level = 0;
    int strategy = 0;
    int window_bits = 15;
    int last_flush = Z_NO_FLUSH;
    /// The flush that was done after the last input, so that it is not done twice.
    int completed_flush = Z_NO_FLUSH;
    bool input_since_flush = false;
    /// Something of this stream was compressed already (then the input cannot be compressed in place at once).
    bool has_history = false;
    bool has_dictionary = false;
    UInt32 dictionary_id = 0;

    UInt32 checksum = 0;
    UInt64 total_in = 0;

    /// The bits of the output that do not make a whole byte yet.
    UInt64 bitbuf = 0;
    UInt32 bitcount = 0;

    /// The input that is not compressed yet is in [in_pending_begin, in_end); before it, there is the history.
    UInt8 * in_buf = nullptr;
    size_t in_capacity = 0;
    size_t in_pending_begin = 0;
    size_t in_end = 0;

    /// The output that is not delivered yet is in [out_begin, out_end).
    UInt8 * out_buf = nullptr;
    size_t out_capacity = 0;
    size_t out_begin = 0;
    size_t out_end = 0;

    explicit DeflateStream(const Allocator & allocator_) : allocator(allocator_) {}
};

DeflateStream * deflateState(z_streamp strm)
{
    return reinterpret_cast<DeflateStream *>(strm->state);
}

/// The order of the flush modes by how much they do, as in zlib.
int flushRank(int flush)
{
    return flush * 2 - (flush > 4 ? 9 : 0);
}

bool ensureOutputBuffer(DeflateStream & s, size_t size)
{
    if (s.out_capacity >= size)
        return true;

    /// It is called only when the buffer is empty.
    s.allocator.deallocate(s.out_buf);
    s.out_capacity = 0;
    s.out_buf = static_cast<UInt8 *>(s.allocator.allocate(size));
    if (!s.out_buf)
        return false;
    s.out_capacity = size;
    return true;
}

bool ensureInputBuffer(DeflateStream & s)
{
    if (s.in_buf)
        return true;
    const size_t size = DEFLATE_HISTORY_SIZE + DEFLATE_PART_SIZE;
    s.in_buf = static_cast<UInt8 *>(s.allocator.allocate(size));
    if (!s.in_buf)
        return false;
    s.in_capacity = size;
    return true;
}

void deliverOutput(z_streamp strm, DeflateStream & s)
{
    const size_t size = std::min<size_t>(s.out_end - s.out_begin, strm->avail_out);
    if (size == 0)
        return;
    memcpy(strm->next_out, s.out_buf + s.out_begin, size);
    strm->next_out += size;
    strm->avail_out -= static_cast<uInt>(size);
    strm->total_out += size;
    s.out_begin += size;
    if (s.out_begin == s.out_end)
    {
        s.out_begin = 0;
        s.out_end = 0;
    }
}

void updateChecksum(z_streamp strm, DeflateStream & s, const UInt8 * data, size_t size)
{
    if (s.wrapper == Wrapper::Gzip)
        s.checksum = DB::Deflate::crc32(s.checksum, data, size);
    else if (s.wrapper == Wrapper::Zlib)
        s.checksum = DB::Deflate::adler32(s.checksum, data, size);
    s.total_in += size;
    strm->adler = s.checksum;
}

/// The header of the container. Returns its size.
size_t writeHeader(const DeflateStream & s, UInt8 * out)
{
    const bool fastest = s.strategy >= Z_HUFFMAN_ONLY || s.level < 2;

    if (s.wrapper == Wrapper::Zlib)
    {
        const UInt32 level_flags = fastest ? 0 : (s.level < 6 ? 1 : (s.level == 6 ? 2 : 3));
        UInt32 header = ((ZLIB_CM_DEFLATE + ((s.window_bits - 8) << 4)) << 8) | (level_flags << 6);
        if (s.has_dictionary)
            header |= ZLIB_PRESET_DICT_FLAG;
        header += 31 - (header % 31);
        storeBE16(out, static_cast<UInt16>(header));
        if (!s.has_dictionary)
            return ZLIB_HEADER_SIZE;
        storeBE32(out + ZLIB_HEADER_SIZE, s.dictionary_id);
        return ZLIB_HEADER_SIZE + ZLIB_DICTID_SIZE;
    }

    if (s.wrapper == Wrapper::Gzip)
    {
        out[0] = GZIP_ID1;
        out[1] = GZIP_ID2;
        out[2] = GZIP_CM_DEFLATE;
        out[3] = 0;
        storeLE32(out + 4, 0);
        out[8] = s.level == 9 ? GZIP_XFL_SLOWEST_COMPRESSION : (fastest ? GZIP_XFL_FASTEST_COMPRESSION : 0);
        /// Unix.
        out[9] = 3;
        return GZIP_MIN_HEADER_SIZE;
    }

    return 0;
}

size_t writeTrailer(const DeflateStream & s, UInt8 * out)
{
    if (s.wrapper == Wrapper::Zlib)
    {
        storeBE32(out, s.checksum);
        return ZLIB_FOOTER_SIZE;
    }
    if (s.wrapper == Wrapper::Gzip)
    {
        storeLE32(out, s.checksum);
        storeLE32(out + 4, static_cast<UInt32>(s.total_in));
        return GZIP_FOOTER_SIZE;
    }
    return 0;
}

/// What is written after the blocks of a part when a flush is requested.
void writeFlushTail(DeflateStream & s, int flush, OutputBitstream & os)
{
    auto add_bits = [&](UInt64 bits, UInt32 count)
    {
        os.bitbuf |= bits << os.bitcount;
        os.bitcount += count;
        while (os.bitcount >= 8)
        {
            *os.next = static_cast<UInt8>(os.bitbuf);
            ++os.next;
            os.bitbuf >>= 8;
            os.bitcount -= 8;
        }
    };

    auto align = [&]
    {
        if (os.bitcount)
            add_bits(0, 8 - os.bitcount);
    };

    switch (flush)
    {
        case Z_PARTIAL_FLUSH:
            /// An empty block with the static codes: the decoder gets enough bits to output everything before it.
            add_bits(BLOCKTYPE_STATIC_HUFFMAN << 1, 3 + 7);
            break;
        case Z_SYNC_FLUSH:
        case Z_FULL_FLUSH:
            /// An empty uncompressed block: it ends at a byte boundary.
            add_bits(0, 3);
            align();
            storeLE32(os.next, 0xFFFF0000);
            os.next += 4;
            break;
        case Z_FINISH:
            align();
            os.next += writeTrailer(s, os.next);
            break;
        default:
            break;
    }
}

/** Compress `size` bytes at `data` (which are preceded by the history, if the stream has any) and append what
  * the flush requires. The result goes straight to the output of the application if it surely fits there,
  * otherwise to the buffer, which is empty at this point. Returns false if there is no memory.
  */
bool compressPart(z_streamp strm, DeflateStream & s, const UInt8 * data, size_t size, int flush)
{
    const size_t bound = Compressor::compressBlocksBound(size) + DEFLATE_TAIL_SIZE;
    const bool direct = strm->avail_out >= bound;

    OutputBitstream os;
    os.bitbuf = s.bitbuf;
    os.bitcount = s.bitcount;
    if (direct)
    {
        os.next = reinterpret_cast<UInt8 *>(strm->next_out);
    }
    else
    {
        if (!ensureOutputBuffer(s, std::max(bound, Compressor::compressBlocksBound(DEFLATE_PART_SIZE) + DEFLATE_TAIL_SIZE)))
            return false;
        os.next = s.out_buf;
    }
    UInt8 * const out_begin = os.next;
    os.end = os.next + bound;

    const bool is_final = flush == Z_FINISH;
    if (size != 0 || is_final)
        s.compressor.compressBlocks(data, size, is_final, os);
    s.has_history = true;

    writeFlushTail(s, flush, os);
    s.bitbuf = os.bitbuf;
    s.bitcount = os.bitcount;

    const size_t written = os.next - out_begin;
    if (direct)
    {
        strm->next_out += written;
        strm->avail_out -= static_cast<uInt>(written);
        strm->total_out += written;
    }
    else
    {
        s.out_end = written;
    }

    /// After a full flush, the decoder can start from this point: the next data must not refer to the previous one.
    if (flush == Z_FULL_FLUSH)
        s.compressor.resetStream();
    if (is_final)
        s.status = DeflateStream::Status::Finished;
    return true;
}

/// Make room in the buffer of the input: only the history is kept.
void slideInput(DeflateStream & s)
{
    const size_t keep = std::min(s.in_end, DEFLATE_HISTORY_SIZE);
    const size_t distance = s.in_end - keep;
    if (distance == 0)
        return;
    memmove(s.in_buf, s.in_buf + distance, keep);
    s.compressor.moveData(distance);
    s.in_end = keep;
    s.in_pending_begin = keep;
}

int deflateResetImpl(z_streamp strm)
{
    DeflateStream & s = *deflateState(strm);

    strm->total_in = 0;
    strm->total_out = 0;
    strm->msg = nullptr;
    strm->data_type = Z_UNKNOWN;

    s.status = DeflateStream::Status::Init;
    s.last_flush = Z_NO_FLUSH;
    s.completed_flush = Z_NO_FLUSH;
    s.input_since_flush = false;
    s.has_history = false;
    s.has_dictionary = false;
    s.dictionary_id = 0;
    s.checksum = s.wrapper == Wrapper::Zlib ? 1 : 0;
    s.total_in = 0;
    s.bitbuf = 0;
    s.bitcount = 0;
    s.in_pending_begin = 0;
    s.in_end = 0;
    s.out_begin = 0;
    s.out_end = 0;
    s.compressor.resetStream();

    strm->adler = s.checksum;
    return Z_OK;
}


/// --- Decompression ---

/// The decoded data goes through a buffer that keeps the previous 32 KiB as the window:
/// the decoder needs the window to be right before the place for the new data.
constexpr size_t INFLATE_WINDOW_SIZE = MAX_MATCH_OFFSET;
constexpr size_t INFLATE_BUFFER_SIZE = INFLATE_WINDOW_SIZE + 32768;

/// The room for the part of the input that the decoder could not consume, and for the bytes that are appended to it.
constexpr size_t INFLATE_CARRY_CAPACITY = 2 * Decompressor::MAX_INPUT_CARRY + 64;

struct InflateStream
{
    enum class Stage : UInt8
    {
        Header,
        NeedDictionary,
        Body,
        Trailer,
        Done,
        Bad,
    };

    /// The parts of the header of gzip that are read one after another.
    enum class GzipField : UInt8
    {
        Fixed,
        ExtraLength,
        Extra,
        Name,
        Comment,
        HeaderCRC,
    };

    Allocator allocator;
    Decompressor decompressor;

    /// The container that was asked for, and the one that is being read (they differ after detection).
    Wrapper configured_wrapper = Wrapper::Zlib;
    Wrapper wrapper = Wrapper::Zlib;
    int window_bits = 15;
    Stage stage = Stage::Header;

    /// The header and the trailer are gathered here: the input may come in any pieces.
    UInt8 small_buf[16] = {};
    UInt32 small_have = 0;
    GzipField gzip_field = GzipField::Fixed;
    UInt8 gzip_flags = 0;
    UInt32 gzip_extra_remaining = 0;
    UInt32 header_crc = 0;
    UInt32 dictionary_id = 0;

    UInt32 checksum = 0;
    UInt64 total_out = 0;
    bool body_finished = false;

    /// The buffer: [0, buffer_end) is the decoded data, of which [deliver_pos, buffer_end) is not delivered yet.
    UInt8 * buffer = nullptr;
    size_t buffer_end = 0;
    size_t deliver_pos = 0;

    UInt8 carry[INFLATE_CARRY_CAPACITY] = {};
    size_t carry_size = 0;

    explicit InflateStream(const Allocator & allocator_) : allocator(allocator_) {}
};

InflateStream * inflateState(z_streamp strm)
{
    return reinterpret_cast<InflateStream *>(strm->state);
}

int inflateResetImpl(z_streamp strm)
{
    InflateStream & s = *inflateState(strm);

    s.wrapper = s.configured_wrapper;

    strm->total_in = 0;
    strm->total_out = 0;
    strm->msg = nullptr;
    strm->data_type = 0;
    strm->adler = s.wrapper == Wrapper::Raw ? 0 : 1;

    s.decompressor.reset();
    s.stage = s.wrapper == Wrapper::Raw ? InflateStream::Stage::Body : InflateStream::Stage::Header;
    s.small_have = 0;
    s.gzip_field = InflateStream::GzipField::Fixed;
    s.gzip_flags = 0;
    s.gzip_extra_remaining = 0;
    s.header_crc = 0;
    s.dictionary_id = 0;
    s.checksum = 0;
    s.total_out = 0;
    s.body_finished = false;
    s.buffer_end = 0;
    s.deliver_pos = 0;
    s.carry_size = 0;
    return Z_OK;
}

bool parseInflateWindowBits(int window_bits, Wrapper & wrapper, int & bits)
{
    if (window_bits < 0)
    {
        if (window_bits < -15)
            return false;
        wrapper = Wrapper::Raw;
        bits = -window_bits;
    }
    else if (window_bits >= 48)
    {
        return false;
    }
    else
    {
        wrapper = window_bits >= 32 ? Wrapper::Auto : (window_bits >= 16 ? Wrapper::Gzip : Wrapper::Zlib);
        bits = window_bits & 15;
    }
    return bits == 0 || (bits >= 8 && bits <= 15);
}

int setInflateError(z_streamp strm, InflateStream & s, const char * message)
{
    s.stage = InflateStream::Stage::Bad;
    strm->msg = message;
    return Z_DATA_ERROR;
}

ALWAYS_INLINE void consumeInput(z_streamp strm, size_t size)
{
    strm->next_in += size;
    strm->avail_in -= static_cast<uInt>(size);
    strm->total_in += size;
}

/// Gather `size` bytes in `small_buf`. Returns false if the input ended before that.
bool gatherBytes(z_streamp strm, InflateStream & s, UInt32 size)
{
    const UInt32 n = std::min<UInt32>(size - s.small_have, strm->avail_in);
    memcpy(s.small_buf + s.small_have, strm->next_in, n);
    s.small_have += n;
    consumeInput(strm, n);
    return s.small_have == size;
}

/// Read the header of the container. Returns Z_OK when the header is read completely or more input is needed
/// (then the stage stays `Header`), Z_NEED_DICT, or an error.
int readHeader(z_streamp strm, InflateStream & s)
{
    using Stage = InflateStream::Stage;
    using GzipField = InflateStream::GzipField;

    if (s.gzip_field == GzipField::Fixed)
    {
        /// The first two bytes tell the container.
        if (s.small_have < 2 && !gatherBytes(strm, s, 2))
            return Z_OK;

        const bool is_gzip = s.wrapper == Wrapper::Gzip || (s.wrapper == Wrapper::Auto && s.small_buf[0] == GZIP_ID1 && s.small_buf[1] == GZIP_ID2);
        if (!is_gzip)
        {
            const UInt32 header = loadBE16(s.small_buf);
            if (header % 31 != 0)
                return setInflateError(strm, s, "incorrect header check");
            if (((header >> 8) & 0xF) != ZLIB_CM_DEFLATE)
                return setInflateError(strm, s, "unknown compression method");
            const int header_window_bits = static_cast<int>(header >> 12) + 8;
            if (header_window_bits > 15 || (s.window_bits != 0 && header_window_bits > s.window_bits))
                return setInflateError(strm, s, "invalid window size");

            if (header & ZLIB_PRESET_DICT_FLAG)
            {
                if (!gatherBytes(strm, s, ZLIB_HEADER_SIZE + ZLIB_DICTID_SIZE))
                    return Z_OK;
                s.dictionary_id = loadBE32(s.small_buf + ZLIB_HEADER_SIZE);
                strm->adler = s.dictionary_id;
                s.wrapper = Wrapper::Zlib;
                s.small_have = 0;
                s.stage = Stage::NeedDictionary;
                return Z_NEED_DICT;
            }

            s.wrapper = Wrapper::Zlib;
            s.checksum = 1;
            strm->adler = 1;
            s.small_have = 0;
            s.stage = Stage::Body;
            return Z_OK;
        }

        /// Every field is checked as soon as it is read, so that an error is reported for a truncated header as well.
        if (s.small_buf[0] != GZIP_ID1 || s.small_buf[1] != GZIP_ID2)
            return setInflateError(strm, s, "incorrect header check");
        if (s.small_have < 4 && !gatherBytes(strm, s, 4))
            return Z_OK;
        if (s.small_buf[2] != GZIP_CM_DEFLATE)
            return setInflateError(strm, s, "unknown compression method");
        s.gzip_flags = s.small_buf[3];
        if (s.gzip_flags & GZIP_FRESERVED)
            return setInflateError(strm, s, "unknown header flags set");
        if (!gatherBytes(strm, s, GZIP_MIN_HEADER_SIZE))
            return Z_OK;

        s.wrapper = Wrapper::Gzip;
        s.header_crc = (s.gzip_flags & GZIP_FHCRC) ? DB::Deflate::crc32(0, s.small_buf, GZIP_MIN_HEADER_SIZE) : 0;
        s.small_have = 0;
        s.gzip_field = GzipField::ExtraLength;
    }

    const bool has_header_crc = s.gzip_flags & GZIP_FHCRC;

    if (s.gzip_field == GzipField::ExtraLength)
    {
        if (s.gzip_flags & GZIP_FEXTRA)
        {
            if (!gatherBytes(strm, s, 2))
                return Z_OK;
            if (has_header_crc)
                s.header_crc = DB::Deflate::crc32(s.header_crc, s.small_buf, 2);
            s.gzip_extra_remaining = loadLE16(s.small_buf);
            s.small_have = 0;
        }
        s.gzip_field = GzipField::Extra;
    }

    if (s.gzip_field == GzipField::Extra)
    {
        const UInt32 n = std::min<UInt32>(s.gzip_extra_remaining, strm->avail_in);
        if (has_header_crc)
            s.header_crc = DB::Deflate::crc32(s.header_crc, strm->next_in, n);
        consumeInput(strm, n);
        s.gzip_extra_remaining -= n;
        if (s.gzip_extra_remaining)
            return Z_OK;
        s.gzip_field = GzipField::Name;
    }

    /// The name and the comment end with a zero byte. Returns false if the input ended before it.
    auto skip_string = [&]
    {
        const void * const zero = memchr(strm->next_in, 0, strm->avail_in);
        const size_t n = zero ? static_cast<const Bytef *>(zero) - strm->next_in + 1 : strm->avail_in;
        if (has_header_crc)
            s.header_crc = DB::Deflate::crc32(s.header_crc, strm->next_in, n);
        consumeInput(strm, n);
        return zero != nullptr;
    };

    if (s.gzip_field == GzipField::Name)
    {
        if ((s.gzip_flags & GZIP_FNAME) && !skip_string())
            return Z_OK;
        s.gzip_field = GzipField::Comment;
    }

    if (s.gzip_field == GzipField::Comment)
    {
        if ((s.gzip_flags & GZIP_FCOMMENT) && !skip_string())
            return Z_OK;
        s.gzip_field = GzipField::HeaderCRC;
    }

    if (has_header_crc)
    {
        if (!gatherBytes(strm, s, 2))
            return Z_OK;
        if (loadLE16(s.small_buf) != (s.header_crc & 0xFFFF))
            return setInflateError(strm, s, "header crc mismatch");
        s.small_have = 0;
    }

    s.checksum = 0;
    strm->adler = 0;
    s.gzip_field = GzipField::Fixed;
    s.stage = Stage::Body;
    return Z_OK;
}

/// Read and check the trailer of the container. Returns Z_OK if more input is needed.
int readTrailer(z_streamp strm, InflateStream & s)
{
    using Stage = InflateStream::Stage;

    if (s.wrapper == Wrapper::Zlib)
    {
        if (!gatherBytes(strm, s, ZLIB_FOOTER_SIZE))
            return Z_OK;
        if (loadBE32(s.small_buf) != s.checksum)
            return setInflateError(strm, s, "incorrect data check");
    }
    else if (s.wrapper == Wrapper::Gzip)
    {
        /// The checksum is checked as soon as it is read, before the length.
        if (s.small_have < 4 && !gatherBytes(strm, s, 4))
            return Z_OK;
        if (loadLE32(s.small_buf) != s.checksum)
            return setInflateError(strm, s, "incorrect data check");
        if (!gatherBytes(strm, s, GZIP_FOOTER_SIZE))
            return Z_OK;
        if (loadLE32(s.small_buf + 4) != static_cast<UInt32>(s.total_out))
            return setInflateError(strm, s, "incorrect length check");
    }

    s.small_have = 0;
    s.stage = Stage::Done;
    return Z_STREAM_END;
}

void updateInflateChecksum(InflateStream & s, const UInt8 * data, size_t size)
{
    if (s.wrapper == Wrapper::Gzip)
        s.checksum = DB::Deflate::crc32(s.checksum, data, size);
    else if (s.wrapper == Wrapper::Zlib)
        s.checksum = DB::Deflate::adler32(s.checksum, data, size);
    s.total_out += size;
}

/** Decode as much as possible into `out`, which is preceded by `history_size` bytes of the previous output.
  *
  * The decoder leaves the part of the input that is not enough for the next symbol (or for the header of a block)
  * unconsumed, but the API of zlib requires all the input to be taken when more of it is needed. So this part
  * is moved to `carry`, and the next input is appended to it until the decoder can go on.
  */
DecompressStatus decodeStep(z_streamp strm, InflateStream & s, UInt8 * out, size_t out_capacity, size_t history_size, size_t & produced)
{
    size_t in_used = 0;
    produced = 0;

    if (s.carry_size)
    {
        size_t appended = 0;
        size_t quota = 16;
        while (true)
        {
            const size_t n = std::min({quota, static_cast<size_t>(strm->avail_in) - appended, INFLATE_CARRY_CAPACITY - s.carry_size - appended});
            memcpy(s.carry + s.carry_size + appended, strm->next_in + appended, n);
            appended += n;

            size_t attempt_produced = 0;
            const DecompressStatus status = s.decompressor.decompress(
                s.carry, s.carry_size + appended, false, out + produced, out_capacity - produced, history_size + produced, in_used, attempt_produced);
            produced += attempt_produced;

            if (status == DecompressStatus::BadData)
                return status;

            if (in_used >= s.carry_size)
            {
                /// The decoder went past the carried part: the rest is taken from the input of the application.
                consumeInput(strm, in_used - s.carry_size);
                s.carry_size = 0;
                return status;
            }

            /// The carried part is not consumed completely: keep the rest of it at the beginning.
            memmove(s.carry, s.carry + in_used, s.carry_size + appended - in_used);
            s.carry_size -= in_used;

            if (status != DecompressStatus::NeedInput)
                return status;

            /// Not enough bytes yet: append more, or take everything if there is nothing more to append.
            if (appended == strm->avail_in || s.carry_size + appended == INFLATE_CARRY_CAPACITY)
            {
                consumeInput(strm, appended);
                s.carry_size += appended;
                return DecompressStatus::NeedInput;
            }
            quota *= 4;
        }
    }

    const DecompressStatus status = s.decompressor.decompress(
        reinterpret_cast<const UInt8 *>(strm->next_in), strm->avail_in, false, out, out_capacity, history_size, in_used, produced);
    consumeInput(strm, in_used);

    if (status == DecompressStatus::NeedInput && strm->avail_in)
    {
        /// The rest of the input is a part of a symbol or of a header of a block.
        s.carry_size = strm->avail_in;
        memcpy(s.carry, strm->next_in, s.carry_size);
        consumeInput(strm, s.carry_size);
    }
    return status;
}

/// Decode the DEFLATE stream. Returns Z_OK when it stops for the lack of input or of room in the output,
/// or when the stream has ended (then the stage becomes `Trailer`).
int inflateBody(z_streamp strm, InflateStream & s, const Bytef * direct_begin)
{
    using Stage = InflateStream::Stage;

    while (true)
    {
        /// What was decoded ahead.
        if (s.deliver_pos < s.buffer_end)
        {
            const size_t n = std::min<size_t>(s.buffer_end - s.deliver_pos, strm->avail_out);
            memcpy(strm->next_out, s.buffer + s.deliver_pos, n);
            strm->next_out += n;
            strm->avail_out -= static_cast<uInt>(n);
            strm->total_out += n;
            s.deliver_pos += n;
            if (s.deliver_pos < s.buffer_end)
                return Z_OK;
        }

        if (s.body_finished)
        {
            s.stage = Stage::Trailer;
            return Z_OK;
        }

        DecompressStatus status = DecompressStatus::Success;
        size_t produced = 0;

        if (direct_begin)
        {
            /// Nothing was decoded before this call: decode straight into the output of the application.
            /// What was written there during this call is the window.
            UInt8 * const out = reinterpret_cast<UInt8 *>(strm->next_out);
            status = decodeStep(strm, s, out, strm->avail_out, strm->next_out - direct_begin, produced);
            updateInflateChecksum(s, out, produced);
            strm->next_out += produced;
            strm->avail_out -= static_cast<uInt>(produced);
            strm->total_out += produced;
        }
        else
        {
            if (!s.buffer)
            {
                s.buffer = static_cast<UInt8 *>(s.allocator.allocate(INFLATE_BUFFER_SIZE));
                if (!s.buffer)
                    return Z_MEM_ERROR;
            }

            /// Everything in the buffer is delivered: keep only the window if the buffer is full.
            if (s.buffer_end > INFLATE_WINDOW_SIZE)
            {
                memmove(s.buffer, s.buffer + s.buffer_end - INFLATE_WINDOW_SIZE, INFLATE_WINDOW_SIZE);
                s.buffer_end = INFLATE_WINDOW_SIZE;
                s.deliver_pos = INFLATE_WINDOW_SIZE;
            }

            UInt8 * const out = s.buffer + s.buffer_end;
            status = decodeStep(strm, s, out, INFLATE_BUFFER_SIZE - s.buffer_end, s.buffer_end, produced);
            updateInflateChecksum(s, out, produced);
            s.buffer_end += produced;
        }

        if (status == DecompressStatus::BadData)
        {
            /// What was decoded before the error is still delivered, as far as there is room.
            if (s.deliver_pos < s.buffer_end)
            {
                const size_t n = std::min<size_t>(s.buffer_end - s.deliver_pos, strm->avail_out);
                memcpy(strm->next_out, s.buffer + s.deliver_pos, n);
                strm->next_out += n;
                strm->avail_out -= static_cast<uInt>(n);
                strm->total_out += n;
                s.deliver_pos += n;
            }
            return setInflateError(strm, s, "invalid deflate data");
        }

        if (status == DecompressStatus::Success)
        {
            s.body_finished = true;
            continue;
        }

        if (status == DecompressStatus::NeedInput)
        {
            /// Deliver what was produced; take the rest of the input if the decoder stopped before its end;
            /// otherwise, wait for more input.
            if (s.deliver_pos < s.buffer_end || strm->avail_in)
                continue;
            return Z_OK;
        }

        /// The output is full. In the buffer, it means that there is something to deliver.
        if (direct_begin)
            return Z_OK;
        if (produced == 0 && s.deliver_pos == s.buffer_end)
        {
            /// Cannot happen: the free part of the buffer is larger than anything the decoder writes at once.
            return setInflateError(strm, s, "invalid deflate data");
        }
    }
}

/// Keep the last bytes of what was decoded straight into the output of the application during this call:
/// the application may overwrite it, and it is the window for the rest of the stream.
bool saveDirectOutput(InflateStream & s, const Bytef * direct_begin, const Bytef * direct_end)
{
    const size_t size = std::min<size_t>(direct_end - direct_begin, INFLATE_WINDOW_SIZE);
    if (size == 0)
        return true;
    if (!s.buffer)
    {
        s.buffer = static_cast<UInt8 *>(s.allocator.allocate(INFLATE_BUFFER_SIZE));
        if (!s.buffer)
            return false;
    }
    memcpy(s.buffer, direct_end - size, size);
    s.buffer_end = size;
    s.deliver_pos = size;
    return true;
}

}


extern "C"
{

const char * zlibVersion(void)
{
    return ZLIB_VERSION;
}

uLong zlibCompileFlags(void)
{
    /// The sizes of uInt, uLong, voidpf and z_off_t: 4, 8, 8 and 8 bytes.
    return 1 | (2 << 2) | (2 << 4) | (2 << 6);
}

const char * zError(int err)
{
    switch (err)
    {
        case Z_NEED_DICT:
            return "need dictionary";
        case Z_STREAM_END:
            return "stream end";
        case Z_OK:
            return "";
        case Z_ERRNO:
            return "file error";
        case Z_STREAM_ERROR:
            return "stream error";
        case Z_DATA_ERROR:
            return "data error";
        case Z_MEM_ERROR:
            return "insufficient memory";
        case Z_BUF_ERROR:
            return "buffer error";
        case Z_VERSION_ERROR:
            return "incompatible version";
        default:
            return "";
    }
}


int deflateInit_(z_streamp strm, int level, const char * version, int stream_size)
{
    return deflateInit2_(strm, level, Z_DEFLATED, MAX_WBITS, DEF_MEM_LEVEL, Z_DEFAULT_STRATEGY, version, stream_size);
}

int deflateInit2_(z_streamp strm, int level, int method, int windowBits, int memLevel, int strategy, const char * version, int stream_size)
{
    if (!isVersionCompatible(version, stream_size))
        return Z_VERSION_ERROR;
    if (!strm)
        return Z_STREAM_ERROR;

    strm->msg = nullptr;
    strm->state = nullptr;

    if (level == Z_DEFAULT_COMPRESSION)
        level = 6;

    Wrapper wrapper = Wrapper::Zlib;
    if (windowBits < 0)
    {
        if (windowBits < -15)
            return Z_STREAM_ERROR;
        wrapper = Wrapper::Raw;
        windowBits = -windowBits;
    }
    else if (windowBits > 15)
    {
        wrapper = Wrapper::Gzip;
        windowBits -= 16;
    }

    if (memLevel < 1 || memLevel > MAX_MEM_LEVEL || method != Z_DEFLATED || windowBits < 8 || windowBits > 15
        || level < 0 || level > 9 || strategy < 0 || strategy > Z_FIXED || (windowBits == 8 && wrapper != Wrapper::Zlib))
        return Z_STREAM_ERROR;

    /// The same quirk as in zlib: there is no window of 256 bytes.
    if (windowBits == 8)
        windowBits = 9;

    const Allocator allocator = makeAllocator(strm);
    void * const memory = allocator.allocate(sizeof(DeflateStream));
    if (!memory)
        return Z_MEM_ERROR;

    CompressorOptions options = Compressor::optionsForZlibLevel(level);
    options.window_size = 1U << windowBits;
    options.max_part_size = DEFLATE_PART_SIZE;
    switch (strategy)
    {
        case Z_HUFFMAN_ONLY:
            options.strategy = CompressionStrategy::HuffmanOnly;
            break;
        case Z_RLE:
            options.strategy = CompressionStrategy::RunLength;
            break;
        case Z_FIXED:
            options.strategy = CompressionStrategy::FixedCodes;
            break;
        default:
            break;
    }

    /// The compressor allocates with the functions of the application as well. The allocator is kept in the state,
    /// which does not move.
    DeflateStream * const s = new (memory) DeflateStream(allocator);
    options.memory_functions.allocate = allocateForCompressor;
    options.memory_functions.free = freeForCompressor;
    options.memory_functions.opaque = &s->allocator;
    s->compressor = Compressor(options);
    if (!s->compressor.isValid())
    {
        s->~DeflateStream();
        allocator.deallocate(memory);
        return Z_MEM_ERROR;
    }

    s->wrapper = wrapper;
    s->level = level;
    s->strategy = strategy;
    s->window_bits = windowBits;

    strm->state = reinterpret_cast<internal_state *>(s);
    return deflateResetImpl(strm);
}

int deflateReset(z_streamp strm)
{
    if (!strm || !strm->state)
        return Z_STREAM_ERROR;
    return deflateResetImpl(strm);
}

int deflateEnd(z_streamp strm)
{
    if (!strm || !strm->state)
        return Z_STREAM_ERROR;

    DeflateStream * const s = deflateState(strm);
    const bool was_busy = s->status == DeflateStream::Status::Busy;
    const Allocator allocator = s->allocator;

    allocator.deallocate(s->in_buf);
    allocator.deallocate(s->out_buf);
    s->~DeflateStream();
    allocator.deallocate(s);
    strm->state = nullptr;

    return was_busy ? Z_DATA_ERROR : Z_OK;
}

int deflateSetDictionary(z_streamp strm, const Bytef * dictionary, uInt dictLength)
{
    if (!strm || !strm->state || !dictionary)
        return Z_STREAM_ERROR;

    DeflateStream & s = *deflateState(strm);
    if (s.wrapper == Wrapper::Gzip || s.status != DeflateStream::Status::Init || s.has_history || s.in_end != 0)
        return Z_STREAM_ERROR;

    if (s.wrapper == Wrapper::Zlib)
    {
        s.dictionary_id = DB::Deflate::adler32(1, dictionary, dictLength);
        /// As in zlib, an empty dictionary is not announced in the header: there is nothing to refer to.
        s.has_dictionary = dictLength != 0;
        strm->adler = s.dictionary_id;
    }

    /// Only the end of the dictionary can be referred to.
    const size_t size = std::min<size_t>(dictLength, (1U << s.window_bits));
    if (size == 0)
        return Z_OK;
    if (!ensureInputBuffer(s))
        return Z_MEM_ERROR;

    memcpy(s.in_buf, dictionary + dictLength - size, size);
    s.in_end = size;
    s.in_pending_begin = size;
    s.compressor.resetStreamWithDictionary(s.in_buf, size);
    s.has_history = true;
    return Z_OK;
}

uLong deflateBound(z_streamp strm, uLong sourceLen)
{
    /// The data may be compressed in parts, and every part may end with a block that is shorter than the minimum.
    const uLong parts = sourceLen / DEFLATE_PART_SIZE + 1;
    /// `uLong` is 32-bit on Windows; the bound wraps around there as it does in zlib.
    uLong bound = static_cast<uLong>(Compressor::compressBound(sourceLen) + parts * 6 + DEFLATE_TAIL_SIZE);

    Wrapper wrapper = Wrapper::Gzip;
    if (strm && strm->state)
        wrapper = deflateState(strm)->wrapper;

    if (wrapper == Wrapper::Zlib)
        bound += ZLIB_MIN_OVERHEAD + ZLIB_DICTID_SIZE;
    else if (wrapper == Wrapper::Gzip)
        bound += GZIP_MIN_OVERHEAD;
    return bound;
}

int deflate(z_streamp strm, int flush)
{
    using Status = DeflateStream::Status;

    if (!strm || !strm->state || flush > Z_BLOCK || flush < 0)
        return Z_STREAM_ERROR;

    DeflateStream & s = *deflateState(strm);

    if (!strm->next_out || (strm->avail_in != 0 && !strm->next_in) || (s.status == Status::Finished && flush != Z_FINISH))
    {
        strm->msg = "stream error";
        return Z_STREAM_ERROR;
    }
    if (strm->avail_out == 0)
    {
        strm->msg = "buffer error";
        return Z_BUF_ERROR;
    }

    const int old_flush = s.last_flush;
    s.last_flush = flush;

    /// The same rules as in zlib about calls that cannot make progress.
    if (s.out_begin != s.out_end)
    {
        deliverOutput(strm, s);
        if (strm->avail_out == 0)
        {
            s.last_flush = -1;
            return Z_OK;
        }
    }
    else if (strm->avail_in == 0 && flushRank(flush) <= flushRank(old_flush) && flush != Z_FINISH)
    {
        strm->msg = "buffer error";
        return Z_BUF_ERROR;
    }

    if (s.status == Status::Finished && strm->avail_in != 0)
    {
        strm->msg = "buffer error";
        return Z_BUF_ERROR;
    }

    if (s.status == Status::Init)
    {
        /// The header goes through the buffer: it is small.
        UInt8 header[16];
        const size_t header_size = writeHeader(s, header);
        if (header_size)
        {
            if (strm->avail_out >= header_size)
            {
                memcpy(strm->next_out, header, header_size);
                strm->next_out += header_size;
                strm->avail_out -= static_cast<uInt>(header_size);
                strm->total_out += header_size;
            }
            else
            {
                if (!ensureOutputBuffer(s, Compressor::compressBlocksBound(DEFLATE_PART_SIZE) + DEFLATE_TAIL_SIZE))
                    return Z_MEM_ERROR;
                memcpy(s.out_buf, header, header_size);
                s.out_end = header_size;
                deliverOutput(strm, s);
            }
        }
        s.status = Status::Busy;
    }

    while (s.status == Status::Busy)
    {
        /// The buffer of the output must be empty before something is compressed.
        if (s.out_begin != s.out_end)
        {
            deliverOutput(strm, s);
            if (s.out_begin != s.out_end)
            {
                s.last_flush = -1;
                return Z_OK;
            }
        }

        /// The whole input at once, and nothing was compressed before it: compress it in place,
        /// unless it is large and the result would have to be kept in a buffer.
        if (flush == Z_FINISH && !s.has_history && s.in_end == 0
            && (strm->avail_in <= DEFLATE_PART_SIZE || strm->avail_out >= Compressor::compressBlocksBound(strm->avail_in) + DEFLATE_TAIL_SIZE))
        {
            const UInt8 * const data = reinterpret_cast<const UInt8 *>(strm->next_in);
            const size_t size = strm->avail_in;
            updateChecksum(strm, s, data, size);
            strm->next_in += size;
            strm->avail_in = 0;
            strm->total_in += size;
            if (!compressPart(strm, s, data, size, Z_FINISH))
                return Z_MEM_ERROR;
            break;
        }

        if (strm->avail_in)
        {
            if (!ensureInputBuffer(s))
                return Z_MEM_ERROR;

            if (s.in_end == s.in_capacity)
            {
                /// The buffer is full of the compressed data (it happens after a dictionary or a flush).
                slideInput(s);
            }

            const size_t size = std::min<size_t>(strm->avail_in, s.in_capacity - s.in_end);
            memcpy(s.in_buf + s.in_end, strm->next_in, size);
            updateChecksum(strm, s, s.in_buf + s.in_end, size);
            s.in_end += size;
            strm->next_in += size;
            strm->avail_in -= static_cast<uInt>(size);
            strm->total_in += size;
            s.input_since_flush = true;

            if (s.in_end == s.in_capacity && (strm->avail_in || flush == Z_NO_FLUSH))
            {
                /// A full part, and it is not the last one.
                if (!compressPart(strm, s, s.in_buf + s.in_pending_begin, s.in_end - s.in_pending_begin, Z_NO_FLUSH))
                    return Z_MEM_ERROR;
                slideInput(s);
            }
            continue;
        }

        /// All the input is taken.
        if (flush == Z_NO_FLUSH)
            break;

        if (!s.input_since_flush && flushRank(flush) <= flushRank(s.completed_flush))
            break;

        if (!compressPart(strm, s, s.in_buf + s.in_pending_begin, s.in_end - s.in_pending_begin, flush))
            return Z_MEM_ERROR;
        s.in_pending_begin = s.in_end;
        s.completed_flush = flush;
        s.input_since_flush = false;
        if (flush == Z_FULL_FLUSH)
        {
            /// The previous data is not the history anymore.
            s.in_end = 0;
            s.in_pending_begin = 0;
        }
        break;
    }

    if (s.out_begin != s.out_end)
    {
        deliverOutput(strm, s);
        if (s.out_begin != s.out_end)
        {
            s.last_flush = -1;
            return Z_OK;
        }
    }

    /// As in zlib: after the output became full, a call with the same flush mode and no input is not an error.
    if (strm->avail_out == 0)
        s.last_flush = -1;

    if (flush != Z_FINISH)
        return Z_OK;
    return s.status == Status::Finished ? Z_STREAM_END : Z_OK;
}


int inflateInit_(z_streamp strm, const char * version, int stream_size)
{
    return inflateInit2_(strm, MAX_WBITS, version, stream_size);
}

int inflateInit2_(z_streamp strm, int windowBits, const char * version, int stream_size)
{
    if (!isVersionCompatible(version, stream_size))
        return Z_VERSION_ERROR;
    if (!strm)
        return Z_STREAM_ERROR;

    strm->msg = nullptr;
    strm->state = nullptr;

    Wrapper wrapper = Wrapper::Zlib;
    int bits = 0;
    if (!parseInflateWindowBits(windowBits, wrapper, bits))
        return Z_STREAM_ERROR;

    const Allocator allocator = makeAllocator(strm);
    void * const memory = allocator.allocate(sizeof(InflateStream));
    if (!memory)
        return Z_MEM_ERROR;

    InflateStream * const s = new (memory) InflateStream(allocator);
    s->configured_wrapper = wrapper;
    s->window_bits = bits;

    strm->state = reinterpret_cast<internal_state *>(s);
    return inflateResetImpl(strm);
}

int inflateReset(z_streamp strm)
{
    if (!strm || !strm->state)
        return Z_STREAM_ERROR;

    return inflateResetImpl(strm);
}

int inflateReset2(z_streamp strm, int windowBits)
{
    if (!strm || !strm->state)
        return Z_STREAM_ERROR;

    InflateStream & s = *inflateState(strm);
    Wrapper wrapper = Wrapper::Zlib;
    int bits = 0;
    if (!parseInflateWindowBits(windowBits, wrapper, bits))
        return Z_STREAM_ERROR;
    s.configured_wrapper = wrapper;
    s.window_bits = bits;
    return inflateResetImpl(strm);
}

int inflateEnd(z_streamp strm)
{
    if (!strm || !strm->state)
        return Z_STREAM_ERROR;

    InflateStream * const s = inflateState(strm);
    const Allocator allocator = s->allocator;
    allocator.deallocate(s->buffer);
    s->~InflateStream();
    allocator.deallocate(s);
    strm->state = nullptr;
    return Z_OK;
}

int inflateSetDictionary(z_streamp strm, const Bytef * dictionary, uInt dictLength)
{
    using Stage = InflateStream::Stage;

    if (!strm || !strm->state || !dictionary)
        return Z_STREAM_ERROR;

    InflateStream & s = *inflateState(strm);

    if (s.wrapper == Wrapper::Raw)
    {
        /// For a raw stream, the dictionary is given before the data.
        if (s.stage != Stage::Body || strm->total_out != 0 || s.buffer_end != 0)
            return Z_STREAM_ERROR;
    }
    else
    {
        if (s.stage != Stage::NeedDictionary)
            return Z_STREAM_ERROR;
        if (adler32(1, dictionary, dictLength) != s.dictionary_id)
            return Z_DATA_ERROR;
    }

    const size_t size = std::min<size_t>(dictLength, INFLATE_WINDOW_SIZE);
    if (size)
    {
        if (!s.buffer)
        {
            s.buffer = static_cast<UInt8 *>(s.allocator.allocate(INFLATE_BUFFER_SIZE));
            if (!s.buffer)
                return Z_MEM_ERROR;
        }
        memcpy(s.buffer, dictionary + dictLength - size, size);
        s.buffer_end = size;
        s.deliver_pos = size;
    }

    if (s.stage == Stage::NeedDictionary)
    {
        s.checksum = 1;
        strm->adler = 1;
        s.stage = Stage::Body;
    }
    return Z_OK;
}

int inflate(z_streamp strm, int flush)
{
    using Stage = InflateStream::Stage;

    if (!strm || !strm->state || !strm->next_out || (!strm->next_in && strm->avail_in != 0))
        return Z_STREAM_ERROR;

    /// Stopping at the boundaries of blocks (`Z_BLOCK`, `Z_TREES`) is not implemented: the decoder takes the input
    /// ahead of the boundary, so the framing that the application expects cannot be kept. Reject it explicitly
    /// instead of silently decoding past the boundary.
    if (flush < Z_NO_FLUSH || flush > Z_FINISH)
        return Z_STREAM_ERROR;

    InflateStream & s = *inflateState(strm);

    const uInt in_before = strm->avail_in;
    const uInt out_before = strm->avail_out;

    /// If nothing of the stream was decoded yet, it is decoded straight into the output of the application.
    const Bytef * const direct_begin = s.buffer_end == 0 ? strm->next_out : nullptr;

    int ret = Z_OK;
    while (ret == Z_OK)
    {
        if (s.stage == Stage::Header)
        {
            ret = readHeader(strm, s);
            if (ret != Z_OK || s.stage == Stage::Header)
                break;
        }
        else if (s.stage == Stage::NeedDictionary)
        {
            ret = Z_NEED_DICT;
        }
        else if (s.stage == Stage::Body)
        {
            ret = inflateBody(strm, s, s.buffer_end == 0 ? direct_begin : nullptr);
            if (ret != Z_OK || s.stage == Stage::Body)
                break;
        }
        else if (s.stage == Stage::Trailer)
        {
            ret = readTrailer(strm, s);
            if (ret == Z_OK)
                break;
        }
        else if (s.stage == Stage::Done)
        {
            ret = Z_STREAM_END;
        }
        else
        {
            ret = Z_DATA_ERROR;
        }
    }

    /// The stream goes on: what was written straight to the output is the window for the next calls.
    if (direct_begin && s.buffer_end == 0 && s.stage == Stage::Body && !s.body_finished && strm->next_out != direct_begin)
    {
        if (!saveDirectOutput(s, direct_begin, strm->next_out))
            return Z_MEM_ERROR;
    }

    if (s.wrapper != Wrapper::Raw && s.stage != Stage::NeedDictionary && s.stage != Stage::Header)
        strm->adler = s.checksum;

    strm->data_type = static_cast<int>(s.decompressor.getUnusedBits())
        + (s.decompressor.isInLastBlock() ? 64 : 0)
        + (s.stage == Stage::Body && s.decompressor.isAtBlockBoundary() && !s.body_finished ? 128 : 0);

    /// No progress, or the stream did not end although the application said that it gave everything.
    if (ret == Z_OK && ((in_before == strm->avail_in && out_before == strm->avail_out) || flush == Z_FINISH))
        ret = Z_BUF_ERROR;
    return ret;
}


int compress2(Bytef * dest, uLongf * destLen, const Bytef * source, uLong sourceLen, int level)
{
    z_stream stream;
    memset(&stream, 0, sizeof(stream));

    int err = deflateInit_(&stream, level, ZLIB_VERSION, static_cast<int>(sizeof(z_stream)));
    if (err != Z_OK)
        return err;

    const uLong capacity = *destLen;
    stream.next_out = dest;
    stream.next_in = source;
    uLong in_remaining = sourceLen;
    uLong out_remaining = capacity;

    /// The sizes of the buffers of a stream are 32-bit.
    do
    {
        if (stream.avail_out == 0)
        {
            stream.avail_out = static_cast<uInt>(std::min<uLong>(out_remaining, UINT32_MAX));
            out_remaining -= stream.avail_out;
        }
        if (stream.avail_in == 0)
        {
            stream.avail_in = static_cast<uInt>(std::min<uLong>(in_remaining, UINT32_MAX));
            in_remaining -= stream.avail_in;
        }
        err = deflate(&stream, in_remaining ? Z_NO_FLUSH : Z_FINISH);
    } while (err == Z_OK);

    *destLen = stream.total_out;
    deflateEnd(&stream);
    return err == Z_STREAM_END ? Z_OK : (err == Z_OK || err == Z_BUF_ERROR ? Z_BUF_ERROR : err);
}

int compress(Bytef * dest, uLongf * destLen, const Bytef * source, uLong sourceLen)
{
    return compress2(dest, destLen, source, sourceLen, Z_DEFAULT_COMPRESSION);
}

uLong compressBound(uLong sourceLen)
{
    return deflateBound(nullptr, sourceLen);
}

int uncompress2(Bytef * dest, uLongf * destLen, const Bytef * source, uLong * sourceLen)
{
    if (!destLen || !sourceLen || (!source && *sourceLen != 0) || (!dest && *destLen != 0))
        return Z_STREAM_ERROR;

    Decompressor decompressor;
    size_t in_used = 0;
    size_t out_used = 0;
    const Result result = DB::Deflate::decompress(decompressor, Format::Zlib, source, *sourceLen, dest, *destLen, &in_used, &out_used);

    switch (result)
    {
        case Result::Success:
            /// Not more than the sizes passed in, so they fit into `uLong`, which is 32-bit on Windows.
            *sourceLen = static_cast<uLong>(in_used);
            *destLen = static_cast<uLongf>(out_used);
            return Z_OK;
        case Result::InsufficientSpace:
            return Z_BUF_ERROR;
        default:
            return Z_DATA_ERROR;
    }
}

int uncompress(Bytef * dest, uLongf * destLen, const Bytef * source, uLong sourceLen)
{
    return uncompress2(dest, destLen, source, &sourceLen);
}


uLong adler32_z(uLong adler, const Bytef * buf, z_size_t len)
{
    if (!buf)
        return 1;
    return DB::Deflate::adler32(static_cast<UInt32>(adler), buf, len);
}

uLong adler32(uLong adler, const Bytef * buf, uInt len)
{
    return adler32_z(adler, buf, len);
}

uLong adler32_combine(uLong adler1, uLong adler2, z_off_t len2)
{
    if (len2 < 0)
        return 0xFFFFFFFF;
    return adler32Combine(static_cast<UInt32>(adler1), static_cast<UInt32>(adler2), static_cast<UInt64>(len2));
}

uLong crc32_z(uLong crc, const Bytef * buf, z_size_t len)
{
    if (!buf)
        return 0;
    return DB::Deflate::crc32(static_cast<UInt32>(crc), buf, len);
}

uLong crc32(uLong crc, const Bytef * buf, uInt len)
{
    return crc32_z(crc, buf, len);
}

uLong crc32_combine(uLong crc1, uLong crc2, z_off_t len2)
{
    return crc32Combine(static_cast<UInt32>(crc1), static_cast<UInt32>(crc2), static_cast<UInt64>(len2));
}

}
