#include <bzlib.h>

#include <IO/Bzip2/Bzip2.h>

#include <memory>
#include <new>


/// The implementation of the API of libbzip2 for the third-party libraries, see `bzlib.h`.

using namespace DB;
using namespace DB::Bzip2;

namespace
{

enum class CompressionMode : UInt8
{
    Idle,
    Running,
    Flushing,
    Finishing,
};

struct CompressionState
{
    explicit CompressionState(bz_stream * stream_, int level)
        : stream(stream_)
        , encoder(level)
    {
    }

    /// To check that the structure was not copied.
    bz_stream * stream;
    Encoder encoder;
    CompressionMode mode = CompressionMode::Running;
    /// The size of the input that was given with a flush or a finish and is not consumed yet.
    unsigned int expected_avail_in = 0;
};

struct DecompressionState
{
    explicit DecompressionState(bz_stream * stream_)
        : stream(stream_)
    {
    }

    bz_stream * stream;
    Decoder decoder;
};

void addToTotal(unsigned int & low, unsigned int & high, size_t count)
{
    const UInt64 total = ((static_cast<UInt64>(high) << 32) | low) + count;
    low = static_cast<unsigned int>(total);
    high = static_cast<unsigned int>(total >> 32);
}

void resetTotals(bz_stream * strm)
{
    strm->total_in_lo32 = 0;
    strm->total_in_hi32 = 0;
    strm->total_out_lo32 = 0;
    strm->total_out_hi32 = 0;
}

/// Runs the encoder on the buffers of the stream. Returns whether something was consumed or produced.
bool runEncoder(bz_stream * strm, CompressionState & state, Action action, Status & status)
{
    const UInt8 * in = reinterpret_cast<const UInt8 *>(strm->next_in);
    const UInt8 * const in_begin = in;
    UInt8 * out = reinterpret_cast<UInt8 *>(strm->next_out);
    UInt8 * const out_begin = out;

    status = state.encoder.encode(in, in + strm->avail_in, out, out + strm->avail_out, action);

    const size_t consumed = in - in_begin;
    const size_t produced = out - out_begin;
    strm->next_in += consumed;
    strm->avail_in -= static_cast<unsigned int>(consumed);
    strm->next_out += produced;
    strm->avail_out -= static_cast<unsigned int>(produced);
    addToTotal(strm->total_in_lo32, strm->total_in_hi32, consumed);
    addToTotal(strm->total_out_lo32, strm->total_out_hi32, produced);
    return consumed || produced;
}

}

extern "C"
{

int BZ2_bzCompressInit(bz_stream * strm, int blockSize100k, int /*verbosity*/, int workFactor)
{
    if (!strm || blockSize100k < MIN_LEVEL || blockSize100k > MAX_LEVEL || workFactor < 0 || workFactor > 250)
        return BZ_PARAM_ERROR;

    try
    {
        strm->state = new CompressionState(strm, blockSize100k);
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: the function is called from C code, the error is returned as a code.
    {
        return BZ_MEM_ERROR;
    }

    resetTotals(strm);
    return BZ_OK;
}

int BZ2_bzCompress(bz_stream * strm, int action)
{
    if (!strm || !strm->state)
        return BZ_PARAM_ERROR;
    CompressionState & state = *static_cast<CompressionState *>(strm->state);
    if (state.stream != strm)
        return BZ_PARAM_ERROR;

    Status status = Status::Ok;

    if (state.mode == CompressionMode::Running)
    {
        if (action == BZ_RUN)
            return runEncoder(strm, state, Action::Run, status) ? BZ_RUN_OK : BZ_PARAM_ERROR;

        if (action != BZ_FLUSH && action != BZ_FINISH)
            return BZ_PARAM_ERROR;
        state.expected_avail_in = strm->avail_in;
        state.mode = action == BZ_FLUSH ? CompressionMode::Flushing : CompressionMode::Finishing;
    }

    switch (state.mode)
    {
        case CompressionMode::Idle:
        case CompressionMode::Running:
            return BZ_SEQUENCE_ERROR;

        case CompressionMode::Flushing:
        {
            if (action != BZ_FLUSH || state.expected_avail_in != strm->avail_in)
                return BZ_SEQUENCE_ERROR;
            runEncoder(strm, state, Action::Flush, status);
            state.expected_avail_in = strm->avail_in;
            if (state.encoder.hasPendingFlush())
                return BZ_FLUSH_OK;
            state.mode = CompressionMode::Running;
            return BZ_RUN_OK;
        }

        case CompressionMode::Finishing:
        {
            if (action != BZ_FINISH || state.expected_avail_in != strm->avail_in)
                return BZ_SEQUENCE_ERROR;
            const bool progress = runEncoder(strm, state, Action::Finish, status);
            state.expected_avail_in = strm->avail_in;
            /// A call without any progress is an error in libbzip2, even if it is the call that completes the stream.
            if (!progress)
                return BZ_SEQUENCE_ERROR;
            if (status != Status::StreamEnd)
                return BZ_FINISH_OK;
            state.mode = CompressionMode::Idle;
            return BZ_STREAM_END;
        }
    }

    return BZ_SEQUENCE_ERROR;
}

int BZ2_bzCompressEnd(bz_stream * strm)
{
    if (!strm || !strm->state)
        return BZ_PARAM_ERROR;
    CompressionState * state = static_cast<CompressionState *>(strm->state);
    if (state->stream != strm)
        return BZ_PARAM_ERROR;

    delete state;
    strm->state = nullptr;
    return BZ_OK;
}

int BZ2_bzDecompressInit(bz_stream * strm, int verbosity, int small)
{
    if (!strm || (small != 0 && small != 1) || verbosity < 0 || verbosity > 4)
        return BZ_PARAM_ERROR;

    try
    {
        strm->state = new DecompressionState(strm);
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: the function is called from C code, the error is returned as a code.
    {
        return BZ_MEM_ERROR;
    }

    resetTotals(strm);
    return BZ_OK;
}

int BZ2_bzDecompress(bz_stream * strm)
{
    if (!strm || !strm->state)
        return BZ_PARAM_ERROR;
    DecompressionState & state = *static_cast<DecompressionState *>(strm->state);
    if (state.stream != strm)
        return BZ_PARAM_ERROR;

    const UInt8 * in = reinterpret_cast<const UInt8 *>(strm->next_in);
    const UInt8 * const in_begin = in;
    UInt8 * out = reinterpret_cast<UInt8 *>(strm->next_out);
    UInt8 * const out_begin = out;

    Status status = Status::Ok;
    try
    {
        /// The memory for a block is allocated when the header of the stream is read.
        status = state.decoder.decode(in, in + strm->avail_in, out, out + strm->avail_out);
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: the function is called from C code, the error is returned as a code.
    {
        return BZ_MEM_ERROR;
    }

    const size_t consumed = in - in_begin;
    const size_t produced = out - out_begin;
    strm->next_in += consumed;
    strm->avail_in -= static_cast<unsigned int>(consumed);
    strm->next_out += produced;
    strm->avail_out -= static_cast<unsigned int>(produced);
    addToTotal(strm->total_in_lo32, strm->total_in_hi32, consumed);
    addToTotal(strm->total_out_lo32, strm->total_out_hi32, produced);

    switch (status)
    {
        case Status::Ok: return BZ_OK;
        case Status::StreamEnd: return BZ_STREAM_END;
        case Status::DataError: return BZ_DATA_ERROR;
        case Status::MagicError: return BZ_DATA_ERROR_MAGIC;
        case Status::SequenceError: return BZ_SEQUENCE_ERROR;
    }
    return BZ_SEQUENCE_ERROR;
}

int BZ2_bzDecompressEnd(bz_stream * strm)
{
    if (!strm || !strm->state)
        return BZ_PARAM_ERROR;
    DecompressionState * state = static_cast<DecompressionState *>(strm->state);
    if (state->stream != strm)
        return BZ_PARAM_ERROR;

    delete state;
    strm->state = nullptr;
    return BZ_OK;
}

int BZ2_bzBuffToBuffCompress(
    char * dest, unsigned int * destLen, char * source, unsigned int sourceLen, int blockSize100k, int verbosity, int workFactor)
{
    if (!dest || !destLen || !source || blockSize100k < MIN_LEVEL || blockSize100k > MAX_LEVEL || verbosity < 0 || verbosity > 4
        || workFactor < 0 || workFactor > 250)
        return BZ_PARAM_ERROR;

    bz_stream strm{};
    int res = BZ2_bzCompressInit(&strm, blockSize100k, verbosity, workFactor);
    if (res != BZ_OK)
        return res;

    strm.next_in = source;
    strm.avail_in = sourceLen;
    strm.next_out = dest;
    strm.avail_out = *destLen;

    res = BZ2_bzCompress(&strm, BZ_FINISH);
    const unsigned int remaining = strm.avail_out;
    BZ2_bzCompressEnd(&strm);

    if (res == BZ_FINISH_OK)
        return BZ_OUTBUFF_FULL;
    if (res != BZ_STREAM_END)
        return res;

    *destLen -= remaining;
    return BZ_OK;
}

int BZ2_bzBuffToBuffDecompress(char * dest, unsigned int * destLen, char * source, unsigned int sourceLen, int small, int verbosity)
{
    if (!dest || !destLen || !source || (small != 0 && small != 1) || verbosity < 0 || verbosity > 4)
        return BZ_PARAM_ERROR;

    bz_stream strm{};
    int res = BZ2_bzDecompressInit(&strm, verbosity, small);
    if (res != BZ_OK)
        return res;

    strm.next_in = source;
    strm.avail_in = sourceLen;
    strm.next_out = dest;
    strm.avail_out = *destLen;

    res = BZ2_bzDecompress(&strm);
    const unsigned int remaining = strm.avail_out;
    BZ2_bzDecompressEnd(&strm);

    if (res == BZ_OK)
        return remaining > 0 ? BZ_UNEXPECTED_EOF : BZ_OUTBUFF_FULL;
    if (res != BZ_STREAM_END)
        return res;

    *destLen -= remaining;
    return BZ_OK;
}

const char * BZ2_bzlibVersion(void)
{
    /// The version of libbzip2 whose behavior is implemented, in its format: the version, a comma, and anything else.
    return "1.0.8, ClickHouse";
}

}
