#include <lzma.h>

#include <IO/LZMA/Check.h>
#include <IO/LZMA/LZMA.h>

#include <cstdlib>
#include <cstring>
#include <new>


/// The implementation of the API of liblzma for the third-party libraries, see `lzma.h`.

using namespace DB;
using namespace DB::LZMA;

struct lzma_internal_s
{
    CoderPtr coder;
};

namespace
{

lzma_ret toResult(Status status)
{
    switch (status)
    {
        case Status::Ok: return LZMA_OK;
        case Status::StreamEnd: return LZMA_STREAM_END;
        case Status::MemoryLimitError: return LZMA_MEMLIMIT_ERROR;
        case Status::FormatError: return LZMA_FORMAT_ERROR;
        case Status::OptionsError: return LZMA_OPTIONS_ERROR;
        case Status::DataError: return LZMA_DATA_ERROR;
        case Status::BufferError: return LZMA_BUF_ERROR;
        case Status::ProgramError: return LZMA_PROG_ERROR;
    }
    return LZMA_PROG_ERROR;
}

bool isLZMAFilter(lzma_vli id)
{
    return id == LZMA_FILTER_LZMA1 || id == LZMA_FILTER_LZMA1EXT || id == LZMA_FILTER_LZMA2;
}

bool isBCJFilter(lzma_vli id)
{
    return id == LZMA_FILTER_X86 || id == LZMA_FILTER_POWERPC || id == LZMA_FILTER_IA64 || id == LZMA_FILTER_ARM
        || id == LZMA_FILTER_ARMTHUMB || id == LZMA_FILTER_SPARC || id == LZMA_FILTER_ARM64 || id == LZMA_FILTER_RISCV;
}

/// Returns `LZMA_OK`, or an error if the options are not supported.
lzma_ret convertLZMAOptions(const lzma_options_lzma & from, lzma_vli id, LZMAOptions & to)
{
    if (from.preset_dict != nullptr && from.preset_dict_size > 0)
        return LZMA_OPTIONS_ERROR;

    to.dict_size = from.dict_size;
    to.lc = from.lc;
    to.lp = from.lp;
    to.pb = from.pb;
    to.mode = static_cast<Mode>(from.mode);
    to.nice_len = from.nice_len;
    to.match_finder = static_cast<MatchFinderType>(from.mf);
    to.depth = from.depth;

    if (id == LZMA_FILTER_LZMA1EXT)
    {
        if (from.ext_flags & ~LZMA_LZMA1EXT_ALLOW_EOPM)
            return LZMA_OPTIONS_ERROR;
        to.uncompressed_size = from.ext_size_low + (static_cast<UInt64>(from.ext_size_high) << 32);
        to.allow_end_marker = (from.ext_flags & LZMA_LZMA1EXT_ALLOW_EOPM) != 0;
    }

    return LZMA_OK;
}

lzma_ret convertFilter(const lzma_filter & from, Filter & to)
{
    to.id = static_cast<FilterID>(from.id);

    if (isLZMAFilter(from.id))
    {
        if (!from.options)
            return LZMA_PROG_ERROR;
        return convertLZMAOptions(*static_cast<const lzma_options_lzma *>(from.options), from.id, to.lzma);
    }

    if (from.id == LZMA_FILTER_DELTA)
    {
        if (!from.options)
            return LZMA_OPTIONS_ERROR;
        const auto & options = *static_cast<const lzma_options_delta *>(from.options);
        if (options.type != LZMA_DELTA_TYPE_BYTE || options.dist < LZMA_DELTA_DIST_MIN || options.dist > LZMA_DELTA_DIST_MAX)
            return LZMA_OPTIONS_ERROR;
        to.delta_distance = options.dist;
        return LZMA_OK;
    }

    if (isBCJFilter(from.id))
    {
        to.start_offset = from.options ? static_cast<const lzma_options_bcj *>(from.options)->start_offset : 0;
        return LZMA_OK;
    }

    return LZMA_OPTIONS_ERROR;
}

lzma_ret convertFilters(const lzma_filter * from, FilterChain & to)
{
    if (!from || from[0].id == LZMA_VLI_UNKNOWN)
        return LZMA_PROG_ERROR;

    for (size_t i = 0; from[i].id != LZMA_VLI_UNKNOWN; ++i)
    {
        if (i == FILTERS_MAX)
            return LZMA_OPTIONS_ERROR;

        Filter filter;
        lzma_ret result = convertFilter(from[i], filter);
        if (result != LZMA_OK)
            return result;
        to.add(filter);
    }

    return LZMA_OK;
}

/// Creates a coder and attaches it to the stream. Exceptions (memory allocation) are not allowed to go to the C code.
template <typename Create>
lzma_ret initialize(lzma_stream * strm, Create && create)
{
    if (!strm)
        return LZMA_PROG_ERROR;

    try
    {
        Status status = Status::Ok;
        CoderPtr coder = create(status);
        if (!coder)
            return status == Status::Ok ? LZMA_PROG_ERROR : toResult(status);

        if (!strm->internal)
            strm->internal = new lzma_internal_s;
        strm->internal->coder = std::move(coder);
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: the function is called from C code, the error is returned as a code.
    {
        return LZMA_MEM_ERROR;
    }

    strm->total_in = 0;
    strm->total_out = 0;
    return LZMA_OK;
}

}


extern "C"
{

lzma_bool lzma_lzma_preset(lzma_options_lzma * options, uint32_t preset)
{
    LZMAOptions result;
    if (!result.setPreset(preset))
        return 1;

    options->preset_dict = nullptr;
    options->preset_dict_size = 0;
    options->dict_size = result.dict_size;
    options->lc = result.lc;
    options->lp = result.lp;
    options->pb = result.pb;
    options->mode = static_cast<lzma_mode>(result.mode);
    options->nice_len = result.nice_len;
    options->mf = static_cast<lzma_match_finder>(result.match_finder);
    options->depth = result.depth;
    return 0;
}

lzma_ret lzma_stream_decoder(lzma_stream * strm, uint64_t memlimit, uint32_t flags)
{
    /// Reporting the type of the check to the caller in the middle of the decoding is not supported.
    if (flags & ~(LZMA_CONCATENATED | LZMA_IGNORE_CHECK))
        return LZMA_OPTIONS_ERROR;

    UInt32 decoder_flags = 0;
    if (flags & LZMA_CONCATENATED)
        decoder_flags |= DECODER_CONCATENATED;
    if (flags & LZMA_IGNORE_CHECK)
        decoder_flags |= DECODER_IGNORE_CHECK;

    return initialize(strm, [&](Status & status) { return createStreamDecoder(memlimit, decoder_flags, status); });
}

lzma_ret lzma_alone_decoder(lzma_stream * strm, uint64_t memlimit)
{
    return initialize(strm, [&](Status & status) { return createAloneDecoder(memlimit, status); });
}

lzma_ret lzma_raw_decoder(lzma_stream * strm, const lzma_filter * filters)
{
    FilterChain chain;
    lzma_ret result = convertFilters(filters, chain);
    if (result != LZMA_OK)
        return result;

    return initialize(strm, [&](Status & status) { return createRawDecoder(chain, status); });
}

lzma_ret lzma_stream_encoder(lzma_stream * strm, const lzma_filter * filters, lzma_check check)
{
    FilterChain chain;
    lzma_ret result = convertFilters(filters, chain);
    if (result != LZMA_OK)
        return result;

    if (static_cast<unsigned>(check) > LZMA_CHECK_ID_MAX)
        return LZMA_PROG_ERROR;
    if (!Check::isSupported(static_cast<UInt8>(check)))
        return LZMA_UNSUPPORTED_CHECK;

    return initialize(strm, [&](Status & status) { return createStreamEncoder(chain, static_cast<CheckType>(check), status); });
}

lzma_ret lzma_easy_encoder(lzma_stream * strm, uint32_t preset, lzma_check check)
{
    lzma_options_lzma options;
    memset(&options, 0, sizeof(options));
    if (lzma_lzma_preset(&options, preset))
        return LZMA_OPTIONS_ERROR;

    const lzma_filter filters[2] = {{LZMA_FILTER_LZMA2, &options}, {LZMA_VLI_UNKNOWN, nullptr}};
    return lzma_stream_encoder(strm, filters, check);
}

lzma_ret lzma_alone_encoder(lzma_stream * strm, const lzma_options_lzma * options)
{
    if (!options)
        return LZMA_PROG_ERROR;

    LZMAOptions converted;
    lzma_ret result = convertLZMAOptions(*options, LZMA_FILTER_LZMA1, converted);
    if (result != LZMA_OK)
        return result;

    return initialize(strm, [&](Status & status) { return createAloneEncoder(converted, status); });
}

lzma_ret lzma_raw_encoder(lzma_stream * strm, const lzma_filter * filters)
{
    FilterChain chain;
    lzma_ret result = convertFilters(filters, chain);
    if (result != LZMA_OK)
        return result;

    return initialize(strm, [&](Status & status) { return createRawEncoder(chain, status); });
}

lzma_ret lzma_code(lzma_stream * strm, lzma_action action)
{
    if (!strm || !strm->internal || !strm->internal->coder || (!strm->next_in && strm->avail_in != 0)
        || (!strm->next_out && strm->avail_out != 0))
        return LZMA_PROG_ERROR;

    if (action != LZMA_RUN && action != LZMA_FINISH)
        return LZMA_PROG_ERROR;

    const UInt8 * const in_begin = reinterpret_cast<const UInt8 *>(strm->next_in);
    UInt8 * const out_begin = reinterpret_cast<UInt8 *>(strm->next_out);
    const UInt8 * in = in_begin;
    UInt8 * out = out_begin;

    Status status = Status::Ok;
    try
    {
        status = strm->internal->coder->code(
            in, in_begin + strm->avail_in, out, out_begin + strm->avail_out, action == LZMA_FINISH ? Action::Finish : Action::Run);
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: the function is called from C code, the error is returned as a code.
    {
        return LZMA_MEM_ERROR;
    }

    const size_t in_used = static_cast<size_t>(in - in_begin);
    const size_t out_used = static_cast<size_t>(out - out_begin);

    if (strm->next_in)
        strm->next_in += in_used;
    strm->avail_in -= in_used;
    strm->total_in += in_used;

    if (strm->next_out)
        strm->next_out += out_used;
    strm->avail_out -= out_used;
    strm->total_out += out_used;

    return toResult(status);
}

void lzma_end(lzma_stream * strm)
{
    if (strm && strm->internal)
    {
        delete strm->internal;
        strm->internal = nullptr;
    }
}

uint64_t lzma_memusage(const lzma_stream * strm)
{
    if (!strm || !strm->internal || !strm->internal->coder)
        return 0;
    return strm->internal->coder->memoryUsage();
}

lzma_ret lzma_properties_size(uint32_t * size, const lzma_filter * filter)
{
    if (isLZMAFilter(filter->id))
    {
        *size = filter->id == LZMA_FILTER_LZMA2 ? 1 : 5;
        return LZMA_OK;
    }

    if (filter->id == LZMA_FILTER_DELTA)
    {
        *size = 1;
        return LZMA_OK;
    }

    if (isBCJFilter(filter->id))
    {
        const auto * options = static_cast<const lzma_options_bcj *>(filter->options);
        *size = options && options->start_offset != 0 ? 4 : 0;
        return LZMA_OK;
    }

    return filter->id <= LZMA_VLI_MAX ? LZMA_OPTIONS_ERROR : LZMA_PROG_ERROR;
}

lzma_ret lzma_properties_encode(const lzma_filter * filter, uint8_t * props)
{
    Filter converted;
    lzma_ret result = convertFilter(*filter, converted);
    if (result != LZMA_OK)
        return result;

    /// The buffer of the caller has the size returned by `lzma_properties_size`.
    UInt8 buffer[8];
    ssize_t size = encodeFilterProperties(converted, buffer);
    if (size < 0)
        return LZMA_PROG_ERROR;
    if (size > 0)
        memcpy(props, buffer, static_cast<size_t>(size));
    return LZMA_OK;
}

lzma_ret lzma_properties_decode(lzma_filter * filter, const lzma_allocator *, const uint8_t * props, size_t props_size)
{
    filter->options = nullptr;

    Filter converted;
    converted.id = static_cast<FilterID>(filter->id);

    if (!isLZMAFilter(filter->id) && filter->id != LZMA_FILTER_DELTA && !isBCJFilter(filter->id))
        return LZMA_OPTIONS_ERROR;

    if (!decodeFilterProperties(converted, reinterpret_cast<const UInt8 *>(props), props_size))
        return LZMA_OPTIONS_ERROR;

    /// The caller frees the options with `free`.
    if (isLZMAFilter(filter->id))
    {
        auto * options = static_cast<lzma_options_lzma *>(calloc(1, sizeof(lzma_options_lzma)));
        if (!options)
            return LZMA_MEM_ERROR;
        options->dict_size = converted.lzma.dict_size;
        options->lc = converted.lzma.lc;
        options->lp = converted.lzma.lp;
        options->pb = converted.lzma.pb;
        filter->options = options;
    }
    else if (filter->id == LZMA_FILTER_DELTA)
    {
        auto * options = static_cast<lzma_options_delta *>(calloc(1, sizeof(lzma_options_delta)));
        if (!options)
            return LZMA_MEM_ERROR;
        options->type = LZMA_DELTA_TYPE_BYTE;
        options->dist = converted.delta_distance;
        filter->options = options;
    }
    else if (converted.start_offset != 0)
    {
        auto * options = static_cast<lzma_options_bcj *>(calloc(1, sizeof(lzma_options_bcj)));
        if (!options)
            return LZMA_MEM_ERROR;
        options->start_offset = converted.start_offset;
        filter->options = options;
    }

    return LZMA_OK;
}

uint32_t lzma_crc32(const uint8_t * buf, size_t size, uint32_t crc)
{
    return crc32(reinterpret_cast<const UInt8 *>(buf), size, crc);
}

uint64_t lzma_crc64(const uint8_t * buf, size_t size, uint64_t crc)
{
    return crc64(reinterpret_cast<const UInt8 *>(buf), size, crc);
}

uint32_t lzma_version_number(void)
{
    return LZMA_VERSION;
}

const char * lzma_version_string(void)
{
    return LZMA_VERSION_STRING;
}

}
