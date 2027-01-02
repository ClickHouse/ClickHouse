#pragma once

#include <IO/LZMA/LZMA.h>
#include <IO/LZMA/LZMACommon.h>

#include <memory>


namespace DB::LZMA
{

/** The sliding window of the decoder: a ring buffer with the latest decoded data.
  * The decoder writes to it linearly from `pos` to `limit`, and the owner copies the data out
  * and wraps the position when it reaches the end.
  * The size of the buffer is a multiple of 16, so the position inside the buffer has the same
  * lowest bits as the position in the uncompressed data, and it can be used for the context of the model.
  */
struct Dictionary
{
    /// The byte before the start is accessible: it holds the previous byte of the data for the position zero.
    UInt8 * buf = nullptr;
    /// The size of the buffer. It is larger than the maximum distance, so the fast copying
    /// can write a few bytes past the end of a match without damaging the data that can still be referenced.
    size_t size = 0;
    /// Distances have to be less than this. This is the dictionary size from the header of the stream.
    size_t max_distance = 0;
    size_t pos = 0;
    /// The decoder must not write at or beyond this position.
    size_t limit = 0;
    /// Whether the buffer was filled completely at least once, so all its bytes are valid as match sources.
    bool wrapped = false;
    /// Set by the decoder to request forgetting the history after the decoded data is taken out.
    bool need_reset = false;

    [[nodiscard]] bool empty() const { return pos == 0 && !wrapped; }
};

/// What liblzma reports as the memory usage of its LZMA decoder: the probabilities and the state.
inline constexpr UInt64 LZMA_DECODER_MEMORY_USAGE = 28352;

/// The decoder of the raw LZMA stream: the range decoder and the model.
class LZMADecoder /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
{
public:
    /// Resets the model and the range decoder for a new stream (or for a new LZMA2 chunk that requires it).
    void reset(UInt32 lc_, UInt32 lp_, UInt32 pb_);

    /// Prepares the range decoder for the next LZMA2 chunk, keeping the model.
    void resetRangeDecoder();

    /// `size` can be `UNKNOWN_SIZE`, then the stream has to end with the end marker.
    void setUncompressedSize(UInt64 size, bool allow_end_marker_);

    /** Decodes to the dictionary until its limit is reached, or the input ends, or the stream ends.
      * Never reads more input than the stream needs.
      * Returns `Ok` (more input or more room is needed), `StreamEnd` or `DataError`.
      */
    Status decode(Dictionary & dict, const UInt8 *& in, const UInt8 * in_end);

private:
    /// The decoder needs at most this number of bytes of input for one symbol:
    /// 22 bits coded with probabilities and 26 direct bits.
    static constexpr size_t MAX_SYMBOL_INPUT = 20;

    Probabilities probs;

    UInt32 range = 0xFFFFFFFF;
    UInt32 code = 0;
    UInt32 init_bytes_left = 5;

    UInt32 state = 0;
    UInt32 rep0 = 0;
    UInt32 rep1 = 0;
    UInt32 rep2 = 0;
    UInt32 rep3 = 0;

    UInt32 lc = 0;
    UInt32 literal_mask = 0;
    UInt32 pos_mask = 0;

    UInt64 uncompressed_size = UNKNOWN_SIZE;
    bool allow_end_marker = true;

    /// The part of the match that did not fit to the dictionary before its limit.
    UInt32 pending_len = 0;
    /// The literal that was decoded when there was no room in the dictionary.
    bool has_pending_literal = false;
    UInt8 pending_literal = 0;
    /// The end marker was decoded, only the final check of the range decoder remains.
    bool end_marker_seen = false;

    /// The input bytes of an incomplete symbol, kept until more input arrives.
    UInt8 tail[MAX_SYMBOL_INPUT]{};
    UInt32 tail_size = 0;
};

/// Common part of the LZMA1 and LZMA2 decoders: owns the dictionary and moves the decoded data to the output.
class DictionaryDecoder
{
public:
    virtual ~DictionaryDecoder();

    /// Returns `Ok`, `StreamEnd` or an error. `Ok` means that the input has ended or the output is full.
    Status decode(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end);

    static UInt64 memoryUsage(UInt32 dict_size);

protected:
    DictionaryDecoder(UInt32 dict_size, const CodecMemory & memory);

    virtual Status decodeToDictionary(const UInt8 *& in, const UInt8 * in_end) = 0;

    Dictionary dict;

private:
    void resetDictionary();

    CodecArray<UInt8> buffer_holder;
};

class LZMA1Decoder final : public DictionaryDecoder
{
public:
    LZMA1Decoder(const LZMAOptions & options, bool has_ext_size, const CodecMemory & memory);

private:
    Status decodeToDictionary(const UInt8 *& in, const UInt8 * in_end) override;

    std::unique_ptr<LZMADecoder> lzma;
};

class LZMA2Decoder final : public DictionaryDecoder
{
public:
    LZMA2Decoder(const LZMAOptions & options, const CodecMemory & memory);

private:
    Status decodeToDictionary(const UInt8 *& in, const UInt8 * in_end) override;

    enum class Sequence : UInt8
    {
        Control,
        Uncompressed1,
        Uncompressed2,
        Compressed0,
        Compressed1,
        Properties,
        LZMA,
        Copy,
    };

    std::unique_ptr<LZMADecoder> lzma;

    Sequence sequence = Sequence::Control;
    Sequence next_sequence = Sequence::Control;
    UInt32 uncompressed_size = 0;
    UInt32 compressed_size = 0;
    bool need_properties = true;
    bool need_dictionary_reset = true;
    UInt32 lc = 0;
    UInt32 lp = 0;
    UInt32 pb = 0;
};

}
