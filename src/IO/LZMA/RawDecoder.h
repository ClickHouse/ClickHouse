#pragma once

#include <IO/LZMA/Filters.h>
#include <IO/LZMA/LZMA.h>
#include <IO/LZMA/LZMADecoder.h>

#include <memory>


namespace DB::LZMA
{

/** Decodes the data of a chain of filters: the LZMA1 or LZMA2 decoder, and then the BCJ and delta filters.
  * The filters are applied in place, right in the buffer of the caller, so they do not cost an extra copy.
  * A filter can leave a few bytes at the end unprocessed until more data arrives:
  * these bytes are taken back from the output and prepended to the next portion of the data.
  */
class RawDecoder
{
public:
    explicit RawDecoder(const CodecMemory & memory_ = {}) : memory(memory_) {}

    /// Returns `Ok`, or `OptionsError` if the chain is not supported.
    Status init(const FilterChain & chain);

    /** Returns `Ok`, `StreamEnd` or an error. If it returns `Ok` and there is room in the output,
      * all the input was consumed and more is needed.
      */
    Status decode(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end);

    /// Whether there is decoded data that did not fit to the output.
    [[nodiscard]] bool hasPendingOutput() const { return pending_pos < pending_size; }

    static UInt64 memoryUsage(const FilterChain & chain);

private:
    /// Decodes to the buffer that has to have room for the unprocessed tails of all the filters and something more.
    Status decodeStep(const UInt8 *& in, const UInt8 * in_end, UInt8 * dst, UInt8 * dst_end, size_t & produced);

    /// If the output has less room than this, the data goes through the intermediate buffer.
    static constexpr size_t MIN_DIRECT_OUTPUT = 256;
    static constexpr size_t PENDING_BUFFER_SIZE = 4096;

    CodecMemory memory;

    std::unique_ptr<DictionaryDecoder> lz;

    /// In the order of application when decoding, which is the reverse of the order in the chain.
    InPlaceFilterChain filters;

    bool lz_finished = false;

    std::unique_ptr<UInt8[]> pending;
    size_t pending_pos = 0;
    size_t pending_size = 0;
};

}
