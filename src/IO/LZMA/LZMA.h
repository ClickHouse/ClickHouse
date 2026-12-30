#pragma once

#include <IO/CodecMemory.h>

#include <base/types.h>

#include <memory>


/** An implementation of the LZMA and LZMA2 compression algorithms, the `.xz` and `.lzma` container formats,
  * and the BCJ and delta filters. It is compatible with XZ Utils (liblzma) and the LZMA SDK: it reads everything
  * they write, and what it writes with a given set of options is byte-identical to the output of liblzma.
  *
  * The library is self-contained: it depends only on the headers from `base`, does not throw exceptions by itself
  * (the only exceptions that can leave it come from memory allocations), and reports errors with `Status`.
  * The wrappers for the rest of the code are `LZMAInflatingReadBuffer` and `LZMADeflatingWriteBuffer`.
  * Third-party libraries (`libarchive`, `avro`) use it through the facade in `compat/lzma.h`.
  *
  * The formats and the algorithms are by Igor Pavlov (LZMA SDK) and Lasse Collin (XZ Utils), both of which
  * were released into the public domain (the recent versions of XZ Utils are under the 0BSD license).
  * To give the same output, the encoder makes the same decisions as the encoder of XZ Utils 5.8,
  * and the tables of the prices of bits and the constants for folding CRC with carry-less multiplication
  * are the same as there.
  */
namespace DB::LZMA
{

enum class Status : UInt8
{
    /// The operation made progress, or it needs more input or more room in the output.
    Ok,
    /// The end of the compressed stream was reached (decoding), or everything was written (encoding).
    StreamEnd,
    /// The decoder would need more memory than allowed.
    MemoryLimitError,
    /// The input is not in the expected container format.
    FormatError,
    /// The input is in the right format, but it uses options that are not supported.
    OptionsError,
    /// The input is corrupted.
    DataError,
    /// No progress is possible: the input is truncated, or the output has no room.
    BufferError,
    /// The library is used incorrectly.
    ProgramError,
};

const char * toString(Status status);

enum class Action : UInt8
{
    /// More input may follow.
    Run,
    /// The input that was passed is the last one.
    Finish,
};

/// The kind of integrity check of the uncompressed data inside the `.xz` container.
enum class CheckType : UInt8
{
    None = 0,
    CRC32 = 1,
    CRC64 = 4,
    SHA256 = 10,
};

/// Identifiers of the filters, the same as in the `.xz` format.
enum class FilterID : UInt64
{
    Delta = 0x03,
    X86 = 0x04,
    PowerPC = 0x05,
    IA64 = 0x06,
    ARM = 0x07,
    ARMThumb = 0x08,
    SPARC = 0x09,
    ARM64 = 0x0A,
    RISCV = 0x0B,
    LZMA2 = 0x21,
    /// These two do not exist in the `.xz` format, they are for raw streams and the `.lzma` format.
    LZMA1 = 0x4000000000000001ULL,
    /// LZMA1 with a known uncompressed size and an optional end marker.
    LZMA1Ext = 0x4000000000000002ULL,
};

enum class Mode : UInt8
{
    Fast = 1,
    Normal = 2,
};

enum class MatchFinderType : UInt8
{
    HC3 = 0x03,
    HC4 = 0x04,
    BT2 = 0x12,
    BT3 = 0x13,
    BT4 = 0x14,
};

inline constexpr UInt64 UNKNOWN_SIZE = ~0ULL;

inline constexpr UInt32 DICT_SIZE_MIN = 4096;
inline constexpr UInt32 DICT_SIZE_DEFAULT = 1U << 23;
inline constexpr UInt32 LCLP_MAX = 4;
inline constexpr UInt32 PB_MAX = 4;
inline constexpr UInt32 PRESET_DEFAULT = 6;
inline constexpr UInt32 PRESET_LEVEL_MASK = 0x1F;
inline constexpr UInt32 PRESET_EXTREME = 1U << 31;
inline constexpr size_t FILTERS_MAX = 4;

/// Options of the LZMA1 and LZMA2 filters.
struct LZMAOptions
{
    /// Preset dictionaries are not supported.
    UInt32 dict_size = DICT_SIZE_DEFAULT;
    /// The number of literal context bits, literal position bits, and position bits.
    UInt32 lc = 3;
    UInt32 lp = 0;
    UInt32 pb = 2;
    Mode mode = Mode::Normal;
    /// A match of at least this length is taken without looking for a better one.
    UInt32 nice_len = 64;
    MatchFinderType match_finder = MatchFinderType::BT4;
    /// The limit of the search depth of the match finder, zero means a default that depends on the other options.
    UInt32 depth = 0;
    /// Only for `FilterID::LZMA1Ext`: the uncompressed size if it is known, and whether the end marker can be present anyway.
    UInt64 uncompressed_size = UNKNOWN_SIZE;
    bool allow_end_marker = true;

    /// Fills the options from a preset (a compression level from 0 to 9, optionally with `PRESET_EXTREME`).
    /// Returns false if the preset is not supported.
    bool setPreset(UInt32 preset);
};

struct Filter
{
    FilterID id = FilterID::LZMA2;
    /// For the LZMA filters.
    LZMAOptions lzma;
    /// For the delta filter: the distance between the bytes to subtract, from 1 to 256.
    UInt32 delta_distance = 1;
    /// For the BCJ filters: the offset of the start of the data.
    UInt32 start_offset = 0;
};

/// A chain of filters in the order they are applied when compressing. The last one is always LZMA1 or LZMA2.
struct FilterChain
{
    Filter filters[FILTERS_MAX];
    size_t size = 0;

    void add(const Filter & filter)
    {
        if (size < FILTERS_MAX)
            filters[size] = filter;
        ++size;
    }

    /// Whether the chain has a supported structure and options.
    [[nodiscard]] bool isValid() const;
};

/// A streaming coder. Every call consumes some input and produces some output, advancing both pointers.
class Coder
{
public:
    virtual ~Coder() = default;

    /** Returns `Status::Ok` if more calls are needed. Then, if there is room left in the output,
      * the coder has consumed all the input and wants more.
      * With `Action::Finish`, the input is considered complete, and the coder has to be called
      * with the remaining input (possibly empty) until it returns `Status::StreamEnd` or an error.
      * If a call makes no progress, it returns `Status::Ok` the first time and `Status::BufferError` the next time.
      */
    Status code(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action action);

    /// An estimation of the memory used by the coder.
    [[nodiscard]] virtual UInt64 memoryUsage() const { return 0; }

protected:
    virtual Status codeImpl(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action action) = 0;

private:
    bool finished = false;
    bool failed = false;
    bool finishing = false;
    bool allow_buffer_error = false;
};

using CoderPtr = std::unique_ptr<Coder>;

enum DecoderFlags : UInt32
{
    /// Decode several concatenated `.xz` streams (with optional padding between them) as one.
    DECODER_CONCATENATED = 1,
    /// Do not verify the integrity check of the uncompressed data.
    DECODER_IGNORE_CHECK = 2,
};

/** Factories. If the options are not supported, they return nullptr and write the reason to `status`.
  * `memory` is used for the arrays whose size depends on the options or on the compressed data.
  */

/// The `.xz` format.
CoderPtr createStreamDecoder(UInt64 memory_limit, UInt32 flags, Status & status, const CodecMemory & memory = {});
CoderPtr createStreamEncoder(const FilterChain & filters, CheckType check, Status & status, const CodecMemory & memory = {});

/// The legacy `.lzma` format.
CoderPtr createAloneDecoder(UInt64 memory_limit, Status & status, const CodecMemory & memory = {});
CoderPtr createAloneEncoder(const LZMAOptions & options, Status & status, const CodecMemory & memory = {});

/// Raw data of a filter chain without any container.
CoderPtr createRawDecoder(const FilterChain & filters, Status & status);
CoderPtr createRawEncoder(const FilterChain & filters, Status & status);

/// The estimated memory usage of a filter chain, or `UNKNOWN_SIZE` if the chain is not supported.
UInt64 rawDecoderMemoryUsage(const FilterChain & filters);
UInt64 rawEncoderMemoryUsage(const FilterChain & filters);

/** The properties of a filter, as they are stored in the `.xz` block header, in the `.lzma` header, and in the 7z and zip archives.
  * `encodeFilterProperties` returns the size, or -1 if the filter is not supported; the buffer has to have room for 5 bytes.
  */
ssize_t encodeFilterProperties(const Filter & filter, UInt8 * out);
bool decodeFilterProperties(Filter & filter, const UInt8 * props, size_t props_size);

/** The total size of the uncompressed data of an `.xz` stream that is completely in memory.
  * It is taken from the index at the end of the stream, without decompression.
  * If there are several concatenated streams, this is the size of the last one.
  * Returns false if the end of the data does not look like a valid stream.
  */
bool getStreamUncompressedSize(const UInt8 * data, size_t size, UInt64 & uncompressed_size);

}
