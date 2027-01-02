#pragma once

#include <IO/LZMA/Filters.h>
#include <IO/LZMA/LZMA.h>
#include <IO/LZMA/LZMAEncoder.h>
#include <IO/LZMA/MatchFinder.h>

#include <memory>


namespace DB::LZMA
{

/** Encodes the data with a chain of filters: the BCJ and delta filters, and then LZMA1 or LZMA2.
  * The input is copied to the window of the match finder, and the filters are applied there in place.
  * The output is byte-identical to the output of liblzma with the same options.
  */
class RawEncoder
{
public:
    explicit RawEncoder(const CodecMemory & memory_ = {}) : memory(memory_) {}

    /// Returns `Ok`, or `OptionsError` if the chain is not supported.
    Status init(const FilterChain & chain);

    /// Returns `Ok` or `StreamEnd`. The latter is possible only with `Action::Finish`, when everything is written.
    Status encode(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action action);

    static UInt64 memoryUsage(const FilterChain & chain);

private:
    enum class Sequence : UInt8
    {
        Init,
        LZMAEncode,
        LZMACopy,
        UncompressedHeader,
        UncompressedCopy,
    };

    void fillWindow(const UInt8 *& in, const UInt8 * in_end, Action action);

    Status encodeFromWindow(UInt8 *& out, UInt8 * out_end);
    Status encodeLZMA1(UInt8 *& out, UInt8 * out_end);
    Status encodeLZMA2(UInt8 *& out, UInt8 * out_end);

    void writeLZMA2Header();
    void writeLZMA2UncompressedHeader();

    CodecMemory memory;

    MatchFinder mf;
    std::unique_ptr<LZMAEncoder> lzma;
    InPlaceFilterChain filters;

    bool is_lzma2 = false;
    LZMAOptions options;

    /// For LZMA2: one chunk with its header. For LZMA1: the output that was not taken yet.
    CodecArray<UInt8> buf;
    size_t buf_capacity = 0;

    /// The state of LZMA2.
    Sequence sequence = Sequence::Init;
    bool need_properties = true;
    bool need_state_reset = false;
    bool need_dictionary_reset = true;
    size_t uncompressed_size = 0;
    size_t compressed_size = 0;
    size_t buf_pos = 0;

    /// The state of LZMA1.
    size_t lzma1_size = 0;
    size_t lzma1_pos = 0;
    bool lzma1_finished = false;
};

}
