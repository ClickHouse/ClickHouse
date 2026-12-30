#include <Compression/CompressionFactory.h>
#include <Compression/CompressionInfo.h>
#include <Compression/FFOR.h>
#include <Compression/ICompressionCodec.h>
#include <Compression/registerCompressionCodecs.h>
#include <DataTypes/IDataType.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/IAST.h>
#include <base/arithmeticOverflow.h>
#include <base/sanitizer_defs.h>
#include <base/unaligned.h>
#include <Common/CacheLine.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/TargetSpecific.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>

namespace DB
{
/**
 * ALP (Adaptive Lossless floating-Point) compression codec.
 *
 * This implementation is based on the ALP paper (https://ir.cwi.nl/pub/33334) and implements both ALP variants for Float32 and Float64.
 * Standard ALP variant encodes floating-point values as scaled integers (plus a small set of exceptions), then applies Frame-of-Reference + bit-packing.
 * RD (real doubles) ALP variant encodes doubles as a pair of integers (left and right bits) and applies dictionary encoding to the left parts.
 *
 * Overall Stream Layout
 *   [ALP codec header]
 *   [ALP block 0]
 *   [ALP block 1]
 *   ...
 *   [ALP block N-1]
 *
 * ALP codec header (4 bytes):
 *   - meta byte (1 byte):
 *     - bits 0-3: codec version (currently 1)
 *     - bit 4:    variant flag (0 = ALP (STD), 1 = ALP RD)
 *     - bits 5-7: reserved (must be 0)
 *   - float width (1 byte):
 *     - 4 or 8 bytes (Float32 / Float64)
 *   - block float count (2 bytes):
 *     - number of floats per block (UInt16), currently fixed to 1024, other values are not supported.
 *
 * The input column is split into blocks of up to ALP_BLOCK_MAX_FLOAT_COUNT values (1024).
 * Each block is encoded independently and can be either compressed or left raw, depending on the estimated gain.
 *
 * ---
 *
 * STANDARD ALP Variant (STD)
 * Core Idea: Decimal-Based Integerization
 * The ALP paper observes that most stored doubles originate as decimals. For a block, we try to represent each float value as an integer:
 *   d = (Int64) round(v * 10^e * 10^(-f))
 * where:
 *   - v is the original floating-point value
 *   - d is the encoded integer
 *   - e controls the decimal scaling up
 *   - f controls how many trailing decimal zeros we effectively “cut off” again
 * A value is considered exactly encodable if:
 *   decodeValue<T>(encodeValue(v, e, f), e, f) == v
 * Encodable values become part of the integer stream; non-encodable values become exceptions stored verbatim.
 * Encodable eligibility is based on bit-exact equality, not epsilon-based closeness, because the codec is lossless.
 *
 * Two-Level Sampling to Select (e,f)
 * ALP’s adaptivity over a block is driven by a two-level sampling scheme:
 *   1) Global pre-sampling over the entire column:
 *     - Take ALP_PARAMS_ESTIMATION_SAMPLES disjoint sub-samples from the column (each up to ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS values).
 *     - For each sub-sample, brute-force over all valid (e,f) pairs with 0 <= e < ALPFloatTraits<T>::EXPONENT_COUNT and 0 <= f <= e.
 *     - For each (e,f), estimate the encoded size and keep track of the best (e,f) for that sub-sample.
 *     - The result is a small, global candidate set of (e,f) pairs (up to 5) that are likely good for this column.
 *   2) Per-block refinement
 *     - For each block of up to 1024 values, take a local sample
 *     - Evaluate only the global candidate (e,f) list for that sample to choose the best (e,f) for that block.
 *
 * Per-Block Encoding Schema (Compressed Case)
 *   - 1 byte: exponent (e) (UInt8)
 *   - 1 byte: fraction (f) (UInt8)
 *   - 2 bytes: exceptions count (UInt16)
 *   - 1 byte:  FOR bit-width (UInt8)
 *   - 8 bytes: FOR base value (Int64)
 *   - Compressed block payload:
 *     * Bit-packed values: (encoded_value - FOR_base) for each successfully encoded float, using bit-width bits per value.
 *     * Exceptions (for values that couldn't round-trip losslessly):
 *       - UInt16 index (position in source block - offset)
 *       - raw value (float or double)
 *
 * Per-Block Encoding Schema (Uncompressed Case)
 *   - 1 byte: 255 (uncompressed block marker)
 *   - Raw numbers for the block
 *
 * ---
 *
 * REAL DOUBLES ALP Variant (RD)
 * Core Idea: Bit-Split with Dictionary Encoding of the High Bits
 * Instead of treating values as decimals, it reinterprets every floating-point value as an unsigned integer (32/64-bit)
 * and splits the bit pattern into two parts at a chosen cut point `left_bits` (1–16) and `right_bits` (remaining bits):
 *
 *   value_bits = left_part (top left_bits bits) | right_part (remaining right_bits bits)
 *
 * The key observation is that in many float columns the high bits — sign, exponent, and top mantissa — repeat heavily across values in a column.
 * The left parts therefore form a small vocabulary that can be represented as a compact dictionary (up to 8 entries), while the right parts are bit-packed directly.
 *
 * Stream-Level left_bits Selection
 * The encoder selects a single `left_bits` split point for the whole compress block (controlled by `min_compress_block_size` and `max_compress_block_size`) that minimises the estimated encoded size.
 * It samples up to ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS values evenly from the compress block and evaluates every candidate left_bits from 1 to ALP_RD_CUTTING_LIMIT (16).
 *
 * Per-Stream RD Header (written once before all blocks)
 *   - 1 byte:  left bit-width (UInt8, valid range 1–16)
 *   - 1 byte:  dictionary size (UInt8, valid range 0–8)
 *   - Dictionary: dict_size × 2 bytes (UInt16), each a left-part bit pattern, ordered by frequency descending (index 0 = most frequent)
 *
 * Per-Block Encoding Schema (Compressed Case)
 *   - 2 bytes: exception count (UInt16)
 *   - Bit-packed dictionary indices: FFOR payload, "bit-width of (dictionary size - 1)" bits per slot, always sized for ALP_BLOCK_MAX_FLOAT_COUNT (1024) slots and base 0
 *   - Bit-packed right parts: FFOR payload, right_bits per slot, always sized for ALP_BLOCK_MAX_FLOAT_COUNT (1024) slots and base 0
 *   - Exceptions (one per non-dictionary value):
 *       - UInt16 index (position in source block)
 *       - raw value (float or double)
 *
 * Per-Block Encoding Schema (Uncompressed Case)
 *   - 2 bytes: 0xFFFF (uncompressed block marker)
 *   - Raw numbers for the block
 *
 * ---
 *
 * Notes
 *   - Supported types: 4 and 8 bytes floating point.
 *   - The scheme is fully lossless: all non-exception values are proven round-trip encodable; all others are stored as raw exceptions.
 */
class CompressionCodecALP final : public ICompressionCodec
{
public:
    enum class Variant : UInt8
    {
        DEFAULT = 0, /// No explicit argument, behaves as AUTO.
        AUTO = 1, /// Selects STD or RD per compress block based on the estimated compressed size.
        STD = 2, /// Standard ALP variant with decimal-based integerization.
        RD = 3 /// Real Doubles ALP variant with bit-split and dictionary encoding of the high bits.
    };

    explicit CompressionCodecALP(UInt8 float_width_, Variant variant_);
    [[nodiscard]] uint8_t getMethodByte() const override;
    [[nodiscard]] ASTPtr getCodecDescription() const override;
    void updateHash(SipHash & hash) const override;

protected:
    UInt32 doCompressData(const char * source, UInt32 source_size, char * dest) const override;
    UInt32 doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const override;
    [[nodiscard]] UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const override;
    [[nodiscard]] bool isCompression() const override { return true; }
    [[nodiscard]] bool isGenericCompression() const override { return false; }
    [[nodiscard]] bool isFloatingPointTimeSeriesCodec() const override { return true; }
    [[nodiscard]] String getDescription() const override;

private:
    UInt8 float_width;
    Variant variant;
};

namespace ErrorCodes
{
extern const int CANNOT_COMPRESS;
extern const int CANNOT_DECOMPRESS;
extern const int BAD_ARGUMENTS;
extern const int ILLEGAL_SYNTAX_FOR_CODEC_TYPE;
extern const int LOGICAL_ERROR;
}

namespace
{
constexpr UInt8 ALP_CODEC_VERSION = 1;

/**
 * ALP codec header size in bytes: meta (1) + float width (1) + block float count (2)
 */
constexpr UInt32 ALP_CODEC_HEADER_SIZE = 2 * sizeof(UInt8) + sizeof(UInt16);

/**
 * ALP block header size in bytes: exponent (1) + fraction (1) + exception count (2) + bit-width (1) + FOR base (8)
 */
constexpr UInt32 ALP_BLOCK_HEADER_SIZE = 3 * sizeof(UInt8) + sizeof(UInt16) + sizeof(Int64);

constexpr UInt32 ALP_UNENCODED_BLOCK_HEADER_SIZE = sizeof(UInt8);
constexpr UInt8 ALP_UNENCODED_BLOCK_EXPONENT = 255;

/**
 * Maximum number of floats per ALP block. Reference FastLanes implementation uses 1024 values only.
 * Exactly the same size is used for FastLanes FFOR.
 * Changing this value affects compatibility with FastLanes, and it likely won't auto-vectorise. Don't do it.
 */
constexpr UInt32 ALP_BLOCK_MAX_FLOAT_COUNT = Compression::FFOR::DEFAULT_VALUES;

constexpr UInt32 ALP_PARAMS_ESTIMATION_SAMPLES = 8;
constexpr UInt32 ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS = 32;
constexpr UInt32 ALP_PARAMS_ESTIMATION_CANDIDATES = 5;

constexpr UInt8 ALP_RD_CUTTING_LIMIT = 16;
/**
 * Limit the dictionary size to 8 entries (3 bits to encode the dictionary index).
 */
constexpr UInt8 ALP_RD_MAX_DICT_BITS = 3;
constexpr UInt8 ALP_RD_MAX_DICT_SIZE = (1 << ALP_RD_MAX_DICT_BITS); /// 8

/**
 * ALP RD header size in bytes: left bit-width (1) + dictionary size (1)
 */
constexpr UInt32 ALP_RD_HEADER_MIN_SIZE = 2 * sizeof(UInt8);
/**
 * ALP RD maximum header size in bytes: left bit-width (1) + dictionary size (1) + dictionary entries (8 * 2)
 */
constexpr UInt32 ALP_RD_HEADER_TOTAL_MAX_SIZE = ALP_RD_HEADER_MIN_SIZE + ALP_RD_MAX_DICT_SIZE * sizeof(UInt16);

/**
 * ALP RD block header size in bytes: exception count (2)
 */
constexpr UInt32 ALP_RD_BLOCK_HEADER_SIZE = sizeof(UInt16);

constexpr UInt32 ALP_RD_UNENCODED_BLOCK_HEADER_SIZE = sizeof(UInt16);
constexpr UInt16 ALP_RD_UNENCODED_BLOCK_MARKER = 0xFFFF;

/**
 * Alignment for internal ALP buffers. Used to align buffers for FFOR encoding/decoding.
 * \note FastLanes FFOR requires 64-byte alignment for optimal performance.
 */
constexpr UInt8 ALP_BUFFER_ALIGNMENT = 64;

template <typename T>
concept FLOAT = std::is_same_v<T, Float32> || std::is_same_v<T, Float64>;

/**
 * ALP per-type parameters.
 */
template <FLOAT T>
struct ALPFloatTraits
{
    static constexpr bool IS_FLOAT32 = std::is_same_v<T, Float32>;

    /// Scaling is limited to 10^9 (Float32) / 10^18 (Float64).
    static constexpr UInt8 EXPONENT_COUNT = IS_FLOAT32 ? 10 : 19;

    /// `AUTO` falls back to `RD` when the best estimated `STD` size per sampled value exceeds this threshold.
    /// The 22-bit (`Float32`) / 48-bit (`Float64`) limit follows the ALP paper (https://ir.cwi.nl/pub/33334 §3.4).
    static constexpr size_t RD_SIZE_THRESHOLD_LIMIT = (IS_FLOAT32 ? 22 : 48) * ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS;

    /**
     * Unsigned integer type with the same size as the float type, used for bit-level operations and reinterpretation.
     */
    using Unsigned = std::conditional_t<IS_FLOAT32, UInt32, UInt64>;
};

/**
 * Scaling arithmetic for the STD variant.
 *
 * The reference implementation scales `Float32` natively, but the constant fl32(10^-e) is too inexact.
 * E.g. 0.05f encodes to the integer 5, yet 5 * fl32(0.01) decodes to the neighboring float 0.049999997f.
 * Such values fail the bit-exact round-trip and are stored as exceptions (similar to the 8.0605 example in section 2.5 of the ALP paper).
 * `Float64` constants are about half a billion times more precise, so the decode error can never reach a neighboring `Float32`.
 */
struct ALPFloatUtils
{
    /// Size of the shared constants tables, covering the `Float64` range.
    /// The per-type search space is bounded separately by `ALPFloatTraits<T>::EXPONENT_COUNT` (10 for `Float32`).
    static constexpr UInt8 EXPONENT_COUNT = ALPFloatTraits<Float64>::EXPONENT_COUNT;

    static constexpr std::array<Float64, EXPONENT_COUNT> EXPONENTS
        = {1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18};
    static constexpr std::array<Float64, EXPONENT_COUNT> FRACTIONS
        = {1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15, 1e-16, 1e-17, 1e-18};
    static_assert(EXPONENTS[EXPONENT_COUNT - 1] == 1e18 && FRACTIONS[EXPONENT_COUNT - 1] == 1e-18);

    /// The largest magnitude whose rounding (num + magic - magic) cannot overflow the cast to Int64.
    /// The reference implementation uses 2^63 − 1024, which does overflow.
    static constexpr Float64 UPPER = (1ull << 63) - 2048;
    static constexpr Float64 LOWER = -UPPER;

    static constexpr Float64 ROUND_MAGIC = (1ull << 51) + (1ull << 52);

    /// For |x| < 2^51: `round(x) = bits(x + ROUND_MAGIC) - bits(ROUND_MAGIC)`, as doubles in [2^52, 2^53] are spaced by 1.
    /// Avoids the `Float64` -> `Int64` conversion, which has no SIMD form before AVX-512.
    static constexpr Float64 FAST_ENCODE_LIMIT = 1ull << 51;

    /// d = round(v * 10^e * 10^-f)
    static ALWAYS_INLINE Int64 encodeValue(Float32 value, UInt8 exponent, UInt8 fraction)
    {
        return encodeValue(static_cast<Float64>(value), exponent, fraction); /// the promotion is exact
    }

    static Int64 encodeValue(Float64 value, UInt8 exponent, UInt8 fraction)
    {
        Float64 value_enc = value * EXPONENTS[exponent] * FRACTIONS[fraction];

        const bool invalid
            = std::isnan(value_enc) || value_enc < LOWER || value_enc > UPPER || (value_enc == 0.0 && std::signbit(value_enc));

        if (unlikely(invalid))
            return static_cast<Int64>(UPPER);

        /// Fast rounding to integer by adding and subtracting a large constant
        value_enc = value_enc + ROUND_MAGIC - ROUND_MAGIC;
        return static_cast<Int64>(value_enc);
    }

    /// v = d * 10^f * 10^-e
    template <FLOAT T>
    static T decodeValue(Int64 value, UInt8 exponent, UInt8 fraction)
    {
        /// It's important to keep two multiplication steps as float multiplication is not associative.
        Float64 value_dec = static_cast<Float64>(value) * EXPONENTS[fraction] * FRACTIONS[exponent];
        return static_cast<T>(value_dec);
    }

    /// True if every value of at least this magnitude encodes to `UPPER` and does not decode back
    template <FLOAT T>
    static bool isAlwaysException(Float64 magnitude, UInt8 exponent, UInt8 fraction)
    {
        return magnitude * EXPONENTS[exponent] * FRACTIONS[fraction] > UPPER
            && magnitude > static_cast<Float64>(decodeValue<T>(static_cast<Int64>(UPPER), exponent, fraction));
    }
};

template <FLOAT T>
struct ALPUtils
{
    /**
     * Calculate the number of bits required to encode the given value, based on the position of the most significant bit.
     */
    static UInt8 calculateBitWidth(const UInt64 value) { return static_cast<UInt8>(std::bit_width(value)); }

    /**
     * Calculate the bit-width required to encode dictionary indices for a given dictionary size.
     * Dictionary indices are from 0 to dict_size - 1, so the bit-width is calculated based on dict_size - 1, which equals ceil(log2(dict_size)).
     */
    static UInt8 calcRdDictBits(const UInt8 dict_size) { return calculateBitWidth(dict_size - 1); }

    /**
     * Calculate the number of right bits for RD encoding based on the left bits.
     */
    static UInt8 calcRdRightBits(const UInt8 left_bits) { return static_cast<UInt8>(sizeof(T) * 8 - left_bits); }

    /// Writes the positions of the set flags of a block, returns their count.
    /// Exceptions are rare, so 8 flags without any are skipped at once.
    static UInt32 collectExceptionIndices(const UInt8 * is_exception, UInt16 * exception_indices)
    {
        UInt32 count = 0;
        for (UInt32 group = 0; group < ALP_BLOCK_MAX_FLOAT_COUNT; group += sizeof(UInt64))
        {
            if (unalignedLoad<UInt64>(is_exception + group) == 0)
                continue;

            for (UInt32 i = group; i < group + sizeof(UInt64); ++i)
            {
                exception_indices[count] = static_cast<UInt16>(i);
                count += is_exception[i];
            }
        }
        return count;
    }

    /**
     * Write an unencoded block to the destination buffer.
     * Returns the pointer to the end of the written block.
     */
    static char * writeUnencoded(const char * source, const UInt16 float_count, char * dest)
    {
        const size_t block_size = float_count * sizeof(T);
        memcpy(dest, source, block_size);
        dest += block_size;

        return dest;
    }

    /**
     * Decompress an unencoded block from the source buffer to the destination buffer.
     * Returns the end of the block in the source buffer. Throws an exception if the source buffer does not have the whole block.
     */
    static const char * decompressUnencodedBlock(const char * source, const char * source_end, char * dest, const UInt16 float_count)
    {
        const size_t block_size = float_count * sizeof(T);
        if (unlikely(static_cast<size_t>(source_end - source) < block_size))
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ALP-encoded data, incomplete uncompressed block");

        memcpy(dest, source, block_size);
        return source + block_size;
    }

    /// Writes the exceptions of a block as (index, value) pairs. Returns the end of the output.
    static char * writeExceptions(const char * source, const UInt16 * exception_indices, const UInt32 exception_count, char * dest)
    {
        for (UInt32 i = 0; i < exception_count; ++i)
        {
            const UInt16 index = exception_indices[i];
            unalignedStoreLittleEndian<UInt16>(dest, index);
            unalignedStoreLittleEndian<T>(dest + sizeof(UInt16), unalignedLoadLittleEndian<T>(source + index * sizeof(T)));
            dest += sizeof(UInt16) + sizeof(T);
        }

        return dest;
    }

    /// Reads the exceptions of a block and writes them over the decoded values at `dest`. Returns the end of the exceptions.
    static const char *
    readExceptions(const char * source, const UInt16 exception_count, char * dest, const UInt16 float_count, std::string_view codec_name)
    {
        for (UInt16 i = 0; i < exception_count; ++i)
        {
            const UInt16 exception_index = unalignedLoadLittleEndian<UInt16>(source);
            const T exception_value = unalignedLoadLittleEndian<T>(source + sizeof(UInt16));
            source += sizeof(UInt16) + sizeof(T);

            if (unlikely(exception_index >= float_count))
                throw Exception(
                    ErrorCodes::CANNOT_DECOMPRESS,
                    "Cannot decompress {}-encoded data, invalid exception index, index: {}, float count: {}",
                    codec_name,
                    exception_index,
                    float_count);

            unalignedStoreLittleEndian<T>(dest + exception_index * sizeof(T), exception_value);
        }

        return source;
    }
};

template <FLOAT T>
class ALPCodecEncoder
{
public:
    /// Not `= default`: `ALPCodecEncoder<T>()` would then zero the block buffers for every chunk
    ALPCodecEncoder() { } /// NOLINT(modernize-use-equals-default,hicpp-use-equals-default)

    /// Encodes the blocks with the candidates of `estimateParamCandidates`. Returns the size of the output.
    UInt32 encodeBlocks(const char * source, UInt32 float_count, char * dest)
    {
        const char * dest_start = dest;

        while (float_count >= ALP_BLOCK_MAX_FLOAT_COUNT)
        {
            dest = encodeBlock(source, ALP_BLOCK_MAX_FLOAT_COUNT, dest);
            source += ALP_BLOCK_MAX_FLOAT_COUNT * sizeof(T);
            float_count -= ALP_BLOCK_MAX_FLOAT_COUNT;
        }

        if (float_count > 0)
            dest = encodeBlock(source, static_cast<UInt16>(float_count), dest);

        return static_cast<UInt32>(dest - dest_start);
    }

private:
    using Unsigned = ALPFloatTraits<T>::Unsigned;

    struct EncodingParams
    {
        UInt8 exponent;
        UInt8 fraction;

        bool operator==(const EncodingParams &) const = default;
    };

    /// Range of the encoded values that are not exceptions (`min > max` if there a and the number of exceptions
    struct EncodedRange
    {
        Int64 min;
        Int64 max;
        UInt32 exception_count;
    };

    struct BlockState
    {
        EncodingParams params;

        alignas(ALP_BUFFER_ALIGNMENT) Int64 encoded_floats[ALP_BLOCK_MAX_FLOAT_COUNT];

        UInt8 bits;
        Int64 frame_of_reference;
        UInt32 bitpacked_bytes;

        UInt8 is_exception[ALP_BLOCK_MAX_FLOAT_COUNT];
        UInt16 exception_indices[ALP_BLOCK_MAX_FLOAT_COUNT];
        UInt32 exceptions_count;
    };

    std::array<EncodingParams, ALP_PARAMS_ESTIMATION_CANDIDATES> param_candidates;
    UInt32 param_candidate_count = 0;
    /// `BlockState` contains tens of KiB of buffers (`encoded_floats`, `exception_indices`) that
    /// are overwritten by `encodeBlockToState` before being read. Default-initialization here would
    /// zero them on every chunk on the compression hot path; skip it deliberately.
    BlockState block; /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)

    char * encodeBlock(const char * source, const UInt16 float_count, char * dest)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
            encodeBlockToState_x86_64_v4(source, float_count);
        else
#endif
            encodeBlockToState(source, float_count);

        /// Check if encoding yields size reduction
        const size_t total_encoded_size
            = ALP_BLOCK_HEADER_SIZE + block.bitpacked_bytes + block.exceptions_count * (sizeof(UInt16) + sizeof(T));
        const size_t total_unencoded_size = ALP_UNENCODED_BLOCK_HEADER_SIZE + float_count * sizeof(T);
        if (total_encoded_size >= total_unencoded_size) /// No compression gain
        {
            *dest = ALP_UNENCODED_BLOCK_EXPONENT; /// Unencoded block marker
            ++dest;
            return ALPUtils<T>::writeUnencoded(source, float_count, dest);
        }

        /// Exponent and Fraction Indices
        *dest = block.params.exponent;
        ++dest;
        *dest = block.params.fraction;
        ++dest;

        /// Exception Count
        unalignedStoreLittleEndian<UInt16>(dest, static_cast<UInt16>(block.exceptions_count));
        dest += sizeof(UInt16);

        /// Encoding Bit-Width
        *dest = block.bits;
        ++dest;

        /// Frame of Reference Value
        unalignedStoreLittleEndian<Int64>(dest, block.frame_of_reference);
        dest += sizeof(Int64);

        /// Write Encoded Values, bit-packed straight into the output
        Compression::FFOR::bitPack<ALP_BLOCK_MAX_FLOAT_COUNT>(
            reinterpret_cast<const UInt64 *>(block.encoded_floats), reinterpret_cast<UInt64 *>(dest), block.bits, block.frame_of_reference);
        dest += block.bitpacked_bytes;

        return ALPUtils<T>::writeExceptions(source, block.exception_indices, block.exceptions_count, dest);
    }

    void encodeBlockToState(const char * source, const UInt16 float_count)
    {
        block.params = selectBlockParams(source, float_count);

        /// A block out of the range of `tryEncodeValuesFast` is usually out of it from the start, so a few values are tried first
        const UInt16 probe_count = std::min<UInt16>(float_count, 32);
        if (!tryEncodeValuesFast<std::endian::little>(source, probe_count, block.params, block.encoded_floats, block.is_exception)
            || !tryEncodeValuesFast<std::endian::little>(source, float_count, block.params, block.encoded_floats, block.is_exception))
        {
            for (UInt16 i = 0; i < float_count; ++i, source += sizeof(T))
            {
                const T value = unalignedLoadLittleEndian<T>(source);
                const Int64 value_enc = ALPFloatUtils::encodeValue(value, block.params.exponent, block.params.fraction);
                const T value_dec = ALPFloatUtils::decodeValue<T>(value_enc, block.params.exponent, block.params.fraction);

                block.encoded_floats[i] = value_enc;
                block.is_exception[i] = value != value_dec;
            }
        }

        const EncodedRange range = findMinMax(block.encoded_floats, block.is_exception, float_count);

        block.frame_of_reference = range.min;
        block.bits = calculateEncodeBits(range.min, range.max);
        block.bitpacked_bytes = Compression::FFOR::calculateBitpackedBytes<ALP_BLOCK_MAX_FLOAT_COUNT>(block.bits);

        std::fill(block.is_exception + float_count, block.is_exception + ALP_BLOCK_MAX_FLOAT_COUNT, 0);
        block.exceptions_count = ALPUtils<T>::collectExceptionIndices(block.is_exception, block.exception_indices);

        /// Fill exceptions positions with frame_of_reference value, it becomes zero after FOR encoding
        for (UInt32 i = 0; i < block.exceptions_count; ++i)
            block.encoded_floats[block.exception_indices[i]] = block.frame_of_reference;

        /// Fill remaining positions with min value (if any), FFOR always encodes 1024 values even if block is partial
        std::fill(block.encoded_floats + float_count, block.encoded_floats + ALP_BLOCK_MAX_FLOAT_COUNT, block.frame_of_reference);
    }

#if USE_X86_64_MULTITARGET_CODE
    /// `Float64` <-> `Int64` conversions don't vectorise on AVX2, so the block encoding is also compiled for AVX-512.
    X86_64_V4_FUNCTION_SPECIFIC_ATTRIBUTE void encodeBlockToState_x86_64_v4(const char * source, const UInt16 float_count)
    {
        [[clang::always_inline]] encodeBlockToState(source, float_count);
    }
#endif

    EncodingParams selectBlockParams(const char * source, const UInt32 float_count)
    {
        chassert(param_candidate_count > 0);
        if (param_candidate_count == 1)
            return param_candidates[0];

        /// Sample up to ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS values from the block for local parameter estimation.
        /// Evenly select sample values across the block and copy them into a temporary buffer for evaluation.
        T sample[ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS];
        const UInt32 sample_count = std::min<UInt32>(float_count, ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS);
        const UInt32 sample_step = std::max(float_count / sample_count, 1u);
        for (UInt32 i = 0; i < sample_count; ++i)
            sample[i] = unalignedLoadLittleEndian<T>(&source[i * sample_step * sizeof(T)]);
        const Float64 sample_max_magnitude = magnitudeRange(sample, sample_count).max;

        EncodingParams best_params = {0, 0};
        size_t best_size = std::numeric_limits<size_t>::max();
        bool is_prev_worse = false;

        for (UInt32 i = 0; i < param_candidate_count; ++i)
        {
            const EncodingParams params = param_candidates[i];
            const size_t estimated_size = estimateEncodedSize(sample, sample_count, sample_max_magnitude, params);
            if (estimated_size < best_size)
            {
                best_size = estimated_size;
                best_params = params;
                is_prev_worse = false;
            }
            else if (estimated_size == best_size)
                is_prev_worse = false;
            else
            {
                if (is_prev_worse)
                    break; /// Early stop if two consecutive candidates are worse
                is_prev_worse = true;
            }
        }

        return best_params;
    }

public:
    /// Selects the (exponent, fraction) candidates for `encodeBlocks` from samples of the data.
    /// Returns false if `STD` is estimated to need too many bits per value: `AUTO` leaves such data to `RD`.
    bool estimateParamCandidates(const char * source, const UInt32 float_count)
    {
        struct Estimation
        {
            EncodingParams params;
            UInt32 occurred_times;
        };
        /// At most one per sample
        std::array<Estimation, ALP_PARAMS_ESTIMATION_SAMPLES> estimations{};
        UInt32 estimation_count = 0;

        /// Take ALP_PARAMS_ESTIMATION_SAMPLES samples from the entire column for global parameter estimation.
        /// Evenly select sample positions across the column.
        const UInt32 sample_step = float_count > ALP_PARAMS_ESTIMATION_SAMPLES * ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS
            ? (float_count - ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS) / (ALP_PARAMS_ESTIMATION_SAMPLES - 1)
            : ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS;

        T sample[ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS];

        size_t best_size = std::numeric_limits<size_t>::max();
        EncodingParams previous_best_params = {0, 0};

        /// For each sample, brute-force over all valid (exponent, fraction) pairs to find the best parameters for that sample.
        for (UInt32 i = 0; i < ALP_PARAMS_ESTIMATION_SAMPLES; ++i)
        {
            const UInt32 sample_start_index = i * sample_step;
            if (sample_start_index >= float_count)
                break;

            const char * sample_pos = source + sample_start_index * sizeof(T);
            const UInt32 sample_float_count = std::min<UInt32>(ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS, float_count - sample_start_index);

            for (UInt32 j = 0; j < sample_float_count; ++j, sample_pos += sizeof(T))
            {
                /// Arithmetic on denormals is slow. `Float32` denormal promoted to `Float64` is normal.
                /// For `Float64`, replace them with NaN. Both are exceptions with any parameters, so the estimate is the same.
                const T value = unalignedLoadLittleEndian<T>(sample_pos);
                const bool is_denormal = !ALPFloatTraits<T>::IS_FLOAT32 && value != 0 && std::fabs(value) < std::numeric_limits<T>::min();
                sample[j] = is_denormal ? std::numeric_limits<T>::quiet_NaN() : value;
            }
            const auto [sample_min_magnitude, sample_max_magnitude] = magnitudeRange(sample, sample_float_count);

            Estimation best_estimation = {{0, 0}, 0};
            size_t sample_best_size = std::numeric_limits<size_t>::max();

            /// Start from the best pair of the previous sample. `+ 1` keeps an earlier pair of the same size eligible.
            if (best_size <= ALPFloatTraits<T>::RD_SIZE_THRESHOLD_LIMIT)
                sample_best_size = estimateEncodedSize(sample, sample_float_count, sample_max_magnitude, previous_best_params) + 1;

            for (UInt8 exponent = 0; exponent < ALPFloatTraits<T>::EXPONENT_COUNT; ++exponent)
            {
                for (UInt8 fraction = 0; fraction <= exponent; ++fraction)
                {
                    /// Every value is an exception. The first pair stays, so that such a sample has a winner.
                    if (exponent != 0 && ALPFloatUtils::isAlwaysException<T>(sample_min_magnitude, exponent, fraction))
                        continue;

                    const Estimation estimation{{exponent, fraction}, 1};
                    const size_t estimated_size
                        = estimateEncodedSize(sample, sample_float_count, sample_max_magnitude, estimation.params, sample_best_size);

                    if (estimated_size < sample_best_size)
                    {
                        sample_best_size = estimated_size;
                        best_estimation = estimation;
                    }
                }
            }

            chassert(best_estimation.occurred_times == 1);
            previous_best_params = best_estimation.params;

            /// Scale partial tail samples s.t. comparison against RD_SIZE_THRESHOLD_LIMIT below does not favour STD because the sample was short.
            best_size = std::min(best_size, sample_best_size * ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS / sample_float_count);

            const auto estimations_end = estimations.begin() + estimation_count;
            const auto it = std::find_if(
                estimations.begin(), estimations_end, [&](const Estimation & e) { return e.params == best_estimation.params; });
            if (it != estimations_end)
                ++it->occurred_times;
            else
            {
                estimations[estimation_count] = best_estimation;
                ++estimation_count;
            }
        }

        /// Sort estimations by occurred times desc, exponent asc, fraction asc
        std::sort(
            estimations.begin(),
            estimations.begin() + estimation_count,
            [](const Estimation & a, const Estimation & b)
            {
                if (a.occurred_times == b.occurred_times)
                {
                    if (a.params.exponent == b.params.exponent)
                        return a.params.fraction < b.params.fraction;
                    return a.params.exponent < b.params.exponent;
                }
                return a.occurred_times > b.occurred_times;
            });

        /// Keep top ALP_PARAMS_ESTIMATION_CANDIDATES candidates
        param_candidate_count = std::min(estimation_count, ALP_PARAMS_ESTIMATION_CANDIDATES);
        for (UInt32 i = 0; i < param_candidate_count; ++i)
            param_candidates[i] = estimations[i].params;

        return best_size <= ALPFloatTraits<T>::RD_SIZE_THRESHOLD_LIMIT;
    }

private:
    struct MagnitudeRange
    {
        Float64 min;
        Float64 max;
    };

    /// NaN is skipped
    static MagnitudeRange magnitudeRange(const T * const source, const UInt32 float_count)
    {
        MagnitudeRange range{std::numeric_limits<Float64>::infinity(), 0};
        for (UInt32 i = 0; i < float_count; ++i)
        {
            const Float64 magnitude = std::fabs(static_cast<Float64>(source[i]));
            range.min = std::min(range.min, magnitude);
            range.max = std::max(range.max, magnitude);
        }
        return range;
    }

    /// Encodes the values without `Float64` <-> `Int64` conversions; a value that changes when decoded back is an exception.
    /// Returns false if |v * 10^e * 10^-f| >= 2^51 for some value as the result is not exact then, see `FAST_ENCODE_LIMIT`.
    /// `endian` is the byte order of `source`: little for column data, native for values that are already loaded.
    template <std::endian endian, typename Flag>
    static ALWAYS_INLINE bool
    tryEncodeValuesFast(const char * source, const UInt32 float_count, const EncodingParams & params, Int64 * encoded, Flag * is_exception)
    {
        const Float64 encode_exponent = ALPFloatUtils::EXPONENTS[params.exponent];
        const Float64 encode_fraction = ALPFloatUtils::FRACTIONS[params.fraction];
        const Float64 decode_exponent = ALPFloatUtils::EXPONENTS[params.fraction];
        const Float64 decode_fraction = ALPFloatUtils::FRACTIONS[params.exponent];

        bool is_out_of_range = false;
        for (UInt32 i = 0; i < float_count; ++i, source += sizeof(T))
        {
            const T value = unalignedLoadEndian<endian, T>(source);
            const Float64 scaled = static_cast<Float64>(value) * encode_exponent * encode_fraction;
            const Float64 shifted = scaled + ALPFloatUtils::ROUND_MAGIC;
            const T value_dec = static_cast<T>((shifted - ALPFloatUtils::ROUND_MAGIC) * decode_exponent * decode_fraction);

            /// The subtraction can overflow for a value out of the range
            encoded[i] = common::subIgnoreOverflow(std::bit_cast<Int64>(shifted), std::bit_cast<Int64>(ALPFloatUtils::ROUND_MAGIC));

            /// NaN decodes to NaN and -0.0 to +0.0: both are exceptions, so the values are compared both ways
            is_exception[i] = (value != value_dec) | (std::bit_cast<Unsigned>(value) != std::bit_cast<Unsigned>(value_dec));

            /// False for NaN, which is an exception with any encoding
            is_out_of_range |= std::abs(scaled) >= ALPFloatUtils::FAST_ENCODE_LIMIT;
        }

        return !is_out_of_range;
    }

    template <typename Flag>
    static ALWAYS_INLINE EncodedRange findMinMax(const Int64 * encoded, const Flag * is_exception, const UInt32 float_count)
    {
        /// An exception is replaced with the identity of min/max, so that the loop has no branches
        Int64 min = std::numeric_limits<Int64>::max();
        Int64 max = std::numeric_limits<Int64>::min();
        UInt32 exception_count = 0;
        for (UInt32 i = 0; i < float_count; ++i)
        {
            min = std::min(min, is_exception[i] ? std::numeric_limits<Int64>::max() : encoded[i]);
            max = std::max(max, is_exception[i] ? std::numeric_limits<Int64>::min() : encoded[i]);
            exception_count += is_exception[i] != 0;
        }

        return {min, max, exception_count};
    }

    /**
     * The same range as `findEncodedRangeImpl`, without `Float64` <-> `Int64` conversions and branches.
     * Exact only if |v * 10^e * 10^-f| < 2^51 for every value that is not NaN.
     */
    static EncodedRange findEncodedRangeFast(const T * const source, const UInt32 float_count, const EncodingParams & params)
    {
        chassert(float_count <= ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS);

        Int64 encoded[ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS];
        Int64 is_exception[ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS];
        [[maybe_unused]] const bool is_exact
            = tryEncodeValuesFast<std::endian::native>(reinterpret_cast<const char *>(source), float_count, params, encoded, is_exception);
        chassert(is_exact);

        return findMinMax(encoded, is_exception, float_count);
    }

    static ALWAYS_INLINE EncodedRange
    findEncodedRange(const T * const source, const UInt32 float_count, const Float64 max_magnitude, const EncodingParams & params)
    {
#if USE_X86_64_MULTITARGET_CODE
        /// Faster than the bit trick below and exact for any values
        if (isArchSupported(TargetArch::x86_64_v4))
            return findEncodedRangeImpl_x86_64_v4(source, float_count, params);
#endif

        const Float64 max_scaled = max_magnitude * ALPFloatUtils::EXPONENTS[params.exponent] * ALPFloatUtils::FRACTIONS[params.fraction];
        if (max_scaled < ALPFloatUtils::FAST_ENCODE_LIMIT)
            return findEncodedRangeFast(source, float_count, params);

        return findEncodedRangeImpl(source, float_count, params);
    }

    static EncodedRange findEncodedRangeImpl(const T * const source, const UInt32 float_count, const EncodingParams & params)
    {
        Int64 min = std::numeric_limits<Int64>::max();
        Int64 max = std::numeric_limits<Int64>::min();
        UInt32 exception_count = 0;

#if defined(__aarch64__) && !defined(DEBUG_OR_SANITIZER_BUILD)
#pragma clang loop vectorize(enable)
#endif
        for (UInt32 i = 0; i < float_count; ++i)
        {
            const T value = source[i];
            const Int64 value_enc = ALPFloatUtils::encodeValue(value, params.exponent, params.fraction);
            const T value_dec = ALPFloatUtils::decodeValue<T>(value_enc, params.exponent, params.fraction);

            if (likely(value == value_dec))
            {
                min = std::min(value_enc, min);
                max = std::max(value_enc, max);
            }
            else
                ++exception_count;
        }

        return {min, max, exception_count};
    }

#if USE_X86_64_MULTITARGET_CODE
    /// `Float64` <-> `Int64` conversions don't vectorise on AVX2, so the loop is also compiled for AVX-512.
    X86_64_V4_FUNCTION_SPECIFIC_ATTRIBUTE static EncodedRange
    findEncodedRangeImpl_x86_64_v4(const T * const source, const UInt32 float_count, const EncodingParams & params)
    {
        [[clang::always_inline]] return findEncodedRangeImpl(source, float_count, params);
    }
#endif

    /**
     * Estimate the encoded size in bits for a given set of parameters on a sample.
     * Returns `size_limit` if half of the sample shows that the size cannot be smaller: the range and the exceptions only grow.
     */
    static ALWAYS_INLINE size_t estimateEncodedSize(
        const T * const source,
        const UInt32 float_count,
        const Float64 max_magnitude,
        const EncodingParams & params,
        const size_t size_limit = std::numeric_limits<size_t>::max())
    {
        static constexpr size_t EXCEPTION_BITS = (sizeof(UInt16) + sizeof(T)) * 8;

        /// Half of the sample is looked at first if that many exceptions are enough to reject the pair
        const UInt32 half_count = float_count / 2;
        const UInt32 head_count = size_limit <= half_count * EXCEPTION_BITS ? half_count : float_count;

        EncodedRange range = findEncodedRange(source, head_count, max_magnitude, params);

        if (head_count < float_count)
        {
            /// No bits until a value encodes, not the 64 bits of `calculateEncodeBits`
            const UInt8 bits_lower_bound = range.min <= range.max ? calculateEncodeBits(range.min, range.max) : 0;
            if (float_count * bits_lower_bound + range.exception_count * EXCEPTION_BITS >= size_limit)
                return size_limit;

            const EncodedRange tail = findEncodedRange(source + head_count, float_count - head_count, max_magnitude, params);
            range.min = std::min(range.min, tail.min);
            range.max = std::max(range.max, tail.max);
            range.exception_count += tail.exception_count;
        }

        return float_count * calculateEncodeBits(range.min, range.max) + range.exception_count * EXCEPTION_BITS;
    }

    NO_SANITIZE_UNSIGNED_OVERFLOW
    static UInt8 calculateEncodeBits(const Int64 min_value, const Int64 max_value)
    {
        if (unlikely(min_value > max_value))
            return sizeof(Int64) * 8; /// Edge case when no values are encoded or overflow happened.

        /// Cast to UInt64 to correctly handle the full Int64 range and potential overflow when values are close to the limits.
        const UInt64 diff = static_cast<UInt64>(max_value) - static_cast<UInt64>(min_value);

        const UInt8 bits = ALPUtils<T>::calculateBitWidth(diff);
        return bits;
    }
};

template <FLOAT T>
class ALPCodecDecoder
{
public:
    ALPCodecDecoder() { } /// NOLINT(modernize-use-equals-default,hicpp-use-equals-default)

    UInt32 decode(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size)
    {
        if (uncompressed_size % sizeof(T) != 0)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ALP-encoded data, invalid uncompressed size");

        const char * source_end = source + source_size;
        const char * dest_start = dest;
        const char * dest_end = dest + uncompressed_size;

        while (dest < dest_end)
        {
            const UInt16 block_float_count
                = static_cast<UInt16>(std::min<size_t>(ALP_BLOCK_MAX_FLOAT_COUNT, (dest_end - dest) / sizeof(T)));
            source = decodeBlock(source, source_end, dest, block_float_count);
            dest += block_float_count * sizeof(T);
        }

        if (source != source_end || dest != dest_end)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ALP-encoded data, stream size mismatch");

        return static_cast<UInt32>(dest - dest_start);
    }

private:
    struct BlockState
    {
        alignas(ALP_BUFFER_ALIGNMENT) Int64 encoded[ALP_BLOCK_MAX_FLOAT_COUNT];
    };

    BlockState block;

    /// Returns the end of the block in `source`
    const char * decodeBlock(const char * source, const char * source_end, char * dest, const UInt16 float_count)
    {
        if (unlikely(source_end - source < ALP_UNENCODED_BLOCK_HEADER_SIZE))
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ALP-encoded data, incomplete block header");

        /// Read exponent byte and check for unencoded block marker
        const UInt8 exponent = static_cast<UInt8>(*source);
        ++source;
        if (exponent == ALP_UNENCODED_BLOCK_EXPONENT)
            return ALPUtils<T>::decompressUnencodedBlock(source, source_end, dest, float_count);
        if (unlikely(exponent >= ALPFloatTraits<T>::EXPONENT_COUNT))
            throw Exception(
                ErrorCodes::CANNOT_DECOMPRESS,
                "Cannot decompress ALP-encoded data, invalid exponent value: {}, max allowed: {}",
                static_cast<UInt32>(exponent),
                static_cast<UInt32>(ALPFloatTraits<T>::EXPONENT_COUNT - 1));

        if (unlikely(source_end - source < ALP_BLOCK_HEADER_SIZE - ALP_UNENCODED_BLOCK_HEADER_SIZE))
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ALP-encoded data, incomplete block header (encoded)");

        /// Read fraction
        const UInt8 fraction = static_cast<UInt8>(*source);
        ++source;
        if (unlikely(fraction >= ALPFloatTraits<T>::EXPONENT_COUNT))
            throw Exception(
                ErrorCodes::CANNOT_DECOMPRESS,
                "Cannot decompress ALP-encoded data, invalid fraction value: {}, max allowed: {}",
                static_cast<UInt32>(fraction),
                static_cast<UInt32>(ALPFloatTraits<T>::EXPONENT_COUNT - 1));

        /// Read exception count
        const UInt16 exception_count = unalignedLoadLittleEndian<UInt16>(source);
        source += sizeof(UInt16);

        /// Read bits
        const UInt8 bits = static_cast<UInt8>(*source);
        ++source;
        if (unlikely(bits > sizeof(UInt64) * 8))
            throw Exception(
                ErrorCodes::CANNOT_DECOMPRESS,
                "Cannot decompress ALP-encoded data, invalid bit-width: {}, max allowed: {}",
                static_cast<UInt32>(bits),
                static_cast<UInt32>(sizeof(UInt64) * 8));

        const UInt32 bitpacked_size = Compression::FFOR::calculateBitpackedBytes<ALP_BLOCK_MAX_FLOAT_COUNT>(bits);

        /// Read frame of reference
        const Int64 frame_of_reference = unalignedLoadLittleEndian<Int64>(source);
        source += sizeof(Int64);

        /// Validate block payload size
        const size_t total_encoded_size = bitpacked_size + exception_count * (sizeof(UInt16) + sizeof(T));
        if (unlikely(static_cast<size_t>(source_end - source) < total_encoded_size))
            throw Exception(
                ErrorCodes::CANNOT_DECOMPRESS,
                "Cannot decompress ALP-encoded data, incomplete block payload, available size: {}, bit-width: {}, exceptions: {}",
                source_end - source,
                static_cast<UInt32>(bits),
                static_cast<UInt32>(exception_count));

        /// FFOR reads the payload in 128-byte jumps, so request its cache lines up front to fetch cold ones in parallel.
        for (size_t offset = 0; offset < bitpacked_size; offset += CH_CACHE_LINE_SIZE)
            __builtin_prefetch(source + offset);

        /// Unpack the bit-packed values straight from the stream
        Compression::FFOR::bitUnpack<ALP_BLOCK_MAX_FLOAT_COUNT>(
            reinterpret_cast<const UInt64 *>(source), reinterpret_cast<UInt64 *>(block.encoded), bits, frame_of_reference);
        source += bitpacked_size;

        /// Write decoded values to output buffer
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
            decodeValues_x86_64_v4(block.encoded, exponent, fraction, float_count, dest);
        else
#endif
            decodeValues(block.encoded, exponent, fraction, float_count, dest);

        return ALPUtils<T>::readExceptions(source, exception_count, dest, float_count, "ALP");
    }

    static void decodeValues(const Int64 * __restrict encoded, UInt8 exponent, UInt8 fraction, UInt16 float_count, char * __restrict dest)
    {
        for (size_t i = 0; i < float_count; ++i, dest += sizeof(T))
            unalignedStoreLittleEndian<T>(dest, ALPFloatUtils::decodeValue<T>(encoded[i], exponent, fraction));
    }

#if USE_X86_64_MULTITARGET_CODE
    /// `Int64` -> `Float64` conversion doesn't vectorise on AVX2, so the loop is also compiled for AVX-512.
    X86_64_V4_FUNCTION_SPECIFIC_ATTRIBUTE static void
    decodeValues_x86_64_v4(const Int64 * encoded, UInt8 exponent, UInt8 fraction, UInt16 float_count, char * dest)
    {
        [[clang::always_inline]] decodeValues(encoded, exponent, fraction, float_count, dest);
    }
#endif
};

template <FLOAT T>
class ALPRDCodecEncoder
{
public:
    ALPRDCodecEncoder() { block.exceptions_count = 0; }

    UInt32 encode(const char * source, UInt32 float_count, char * dest)
    {
        const char * dest_start = dest;

        estimateDictParams(source, float_count);

        dest = encodeDictParams(dest);

        while (float_count >= ALP_BLOCK_MAX_FLOAT_COUNT)
        {
            dest = encodeBlock(source, ALP_BLOCK_MAX_FLOAT_COUNT, dest);
            source += ALP_BLOCK_MAX_FLOAT_COUNT * sizeof(T);
            float_count -= ALP_BLOCK_MAX_FLOAT_COUNT;
        }

        if (float_count > 0)
            dest = encodeBlock(source, static_cast<UInt16>(float_count), dest);

        return static_cast<UInt32>(dest - dest_start);
    }

private:
    using Unsigned = ALPFloatTraits<T>::Unsigned;

    struct DictParamsCandidate
    {
        UInt8 left_bits{};
        UInt8 dict_size{};
        std::pair<UInt16, UInt16> left_part_freq[ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS]{}; /// frequency desc, left part value asc
        double estimated_size{};
    };

    struct DictParams
    {
        UInt8 left_bits{};
        UInt8 dict_size{};
        UInt16 left_parts[ALP_RD_MAX_DICT_SIZE]{}; /// left part value for each dictionary index, sorted by frequency desc
    };

    struct BlockState
    {
        alignas(ALP_BUFFER_ALIGNMENT) UInt16 encoded_left[ALP_BLOCK_MAX_FLOAT_COUNT];
        alignas(ALP_BUFFER_ALIGNMENT) Unsigned encoded_right[ALP_BLOCK_MAX_FLOAT_COUNT];

        UInt8 is_exception[ALP_BLOCK_MAX_FLOAT_COUNT];
        UInt16 exception_indices[ALP_BLOCK_MAX_FLOAT_COUNT];
        UInt32 exceptions_count;
    };

    DictParams dict_params;
    BlockState block;

    char * encodeDictParams(char * dest)
    {
        /// Left Bit-Width
        *dest = dict_params.left_bits;
        ++dest;

        /// Dictionary Size
        *dest = dict_params.dict_size;
        ++dest;

        /// Write Dictionary Values
        for (UInt8 i = 0; i < dict_params.dict_size; ++i)
        {
            unalignedStoreLittleEndian<UInt16>(dest, dict_params.left_parts[i]);
            dest += sizeof(UInt16);
        }

        return dest;
    }

    char * encodeBlock(const char * source, const UInt16 float_count, char * dest)
    {
        encodeBlockToState(source, float_count);

        const UInt16 exception_count = static_cast<UInt16>(block.exceptions_count);
        const UInt8 dict_bits = ALPUtils<T>::calcRdDictBits(dict_params.dict_size);
        const UInt8 right_bits = ALPUtils<T>::calcRdRightBits(dict_params.left_bits);
        const UInt16 bitpacked_left_bytes = Compression::FFOR::calculateBitpackedBytes(dict_bits);
        const UInt16 bitpacked_right_bytes = Compression::FFOR::calculateBitpackedBytes(right_bits);

        /// Check if encoding yields size reduction
        const size_t total_encoded_size = ALP_RD_BLOCK_HEADER_SIZE + bitpacked_left_bytes + bitpacked_right_bytes
            + exception_count * (sizeof(UInt16) + sizeof(T)); /// Exceptions
        const size_t total_unencoded_size = ALP_RD_UNENCODED_BLOCK_HEADER_SIZE + float_count * sizeof(T);
        if (total_encoded_size >= total_unencoded_size) /// No compression gain
        {
            /// Unencoded block marker
            unalignedStoreLittleEndian<UInt16>(dest, ALP_RD_UNENCODED_BLOCK_MARKER);
            dest += sizeof(UInt16);

            return ALPUtils<T>::writeUnencoded(source, float_count, dest);
        }

        /// Exception Count
        unalignedStoreLittleEndian<UInt16>(dest, exception_count);
        dest += sizeof(UInt16);

        /// Write Left Part Bit-Packed Indices, bit-packed straight into the output
        Compression::FFOR::bitPack(block.encoded_left, reinterpret_cast<UInt16 *>(dest), dict_bits, 0);
        dest += bitpacked_left_bytes;

        /// Write Right Part Bit-Packed Values
        Compression::FFOR::bitPack(block.encoded_right, reinterpret_cast<Unsigned *>(dest), right_bits, 0);
        dest += bitpacked_right_bytes;

        return ALPUtils<T>::writeExceptions(source, block.exception_indices, exception_count, dest);
    }

    void encodeBlockToState(const char * source, const UInt16 float_count)
    {
        UInt8 right_bits = ALPUtils<T>::calcRdRightBits(dict_params.left_bits);
        Unsigned right_part_mask = (static_cast<Unsigned>(1) << right_bits) - 1;

        for (UInt16 i = 0; i < float_count; ++i, source += sizeof(T))
        {
            const Unsigned value = unalignedLoadLittleEndian<Unsigned>(source); /// reinterpret float bits as unsigned integer
            block.encoded_left[i] = static_cast<UInt16>(value >> right_bits);
            block.encoded_right[i] = static_cast<Unsigned>(value & right_part_mask); /// right part is what remains after removing the left
        }

        /// A smaller dictionary needs fewer compares per value
        if (dict_params.dict_size <= 2)
            replaceLeftPartsWithIndices<2>(float_count);
        else if (dict_params.dict_size <= 4)
            replaceLeftPartsWithIndices<4>(float_count);
        else
            replaceLeftPartsWithIndices<ALP_RD_MAX_DICT_SIZE>(float_count);

        /// Fill remaining positions with zeros (if any), FFOR always encodes 1024 values even if block is partial
        std::fill(block.encoded_left + float_count, block.encoded_left + ALP_BLOCK_MAX_FLOAT_COUNT, 0);
        std::fill(block.encoded_right + float_count, block.encoded_right + ALP_BLOCK_MAX_FLOAT_COUNT, 0);
        std::fill(block.is_exception + float_count, block.is_exception + ALP_BLOCK_MAX_FLOAT_COUNT, 0);

        block.exceptions_count = ALPUtils<T>::collectExceptionIndices(block.is_exception, block.exception_indices);
    }

    /// Replace every left part with the lowest matching dictionary index. No match: index 0 and an exception.
    template <Int32 dict_size_limit>
    ALWAYS_INLINE void replaceLeftPartsWithIndices(const UInt16 float_count)
    {
        for (UInt16 i = 0; i < float_count; ++i)
        {
            const UInt16 left_part = block.encoded_left[i];
            UInt16 dict_index = 0;
            bool found = false;
            for (Int32 d = dict_size_limit - 1; d >= 0; --d)
            {
                const bool matches = left_part == dict_params.left_parts[d];
                dict_index = matches ? static_cast<UInt16>(d) : dict_index;
                found |= matches;
            }
            block.encoded_left[i] = dict_index;
            block.is_exception[i] = !found;
        }
    }

    void estimateDictParams(const char * source, const UInt32 float_count)
    {
        /// Sample up to ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS values from the block for local parameter estimation.
        /// Evenly select sample values across the block and sort them: equal left parts are then adjacent for every left_bits.
        Unsigned sample[ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS];
        const UInt32 sample_count = std::min<UInt32>(float_count, ALP_PARAMS_ESTIMATION_SAMPLE_FLOATS);
        const UInt32 sample_step = std::max<UInt32>(float_count / sample_count, 1u);
        for (UInt32 i = 0; i < sample_count; ++i)
            sample[i] = unalignedLoadLittleEndian<Unsigned>(&source[i * sample_step * sizeof(T)]);
        std::sort(sample, sample + sample_count);

        DictParamsCandidate best_params{.left_bits = 0, .left_part_freq = {}, .estimated_size = std::numeric_limits<double>::max()};
        bool is_prev_worse = false;

        for (UInt8 left_bits = 1; left_bits <= ALP_RD_CUTTING_LIMIT; ++left_bits)
        {
            auto params = estimateDictParamsCandidate(sample, sample_count, left_bits);
            if (params.estimated_size < best_params.estimated_size)
            {
                best_params = params;
                is_prev_worse = false;
            }
            else if (params.estimated_size == best_params.estimated_size)
                is_prev_worse = false;
            else
            {
                if (is_prev_worse)
                    break; /// Early stop if two consecutive candidates are worse
                is_prev_worse = true;
            }
        }

        dict_params.left_bits = best_params.left_bits;
        dict_params.dict_size = best_params.dict_size;

        /// The lookup compares with all entries, so the unused ones repeat entry 0
        for (UInt8 i = 0; i < ALP_RD_MAX_DICT_SIZE; ++i)
            dict_params.left_parts[i] = best_params.left_part_freq[i < dict_params.dict_size ? i : 0].second;
    }

    static DictParamsCandidate
    estimateDictParamsCandidate(const Unsigned * const sorted_sample, const UInt32 float_count, const UInt8 left_bits)
    {
        DictParamsCandidate params{.left_bits = left_bits, .left_part_freq = {}, .estimated_size = std::numeric_limits<double>::max()};
        UInt8 right_bits = ALPUtils<T>::calcRdRightBits(left_bits);

        /// Count frequency of left part values: equal ones are adjacent
        UInt8 distinct_count = 0;
        for (UInt32 i = 0; i < float_count;)
        {
            UInt16 left_part = static_cast<UInt16>(sorted_sample[i] >> right_bits);
            UInt16 frequency = 0;
            for (; i < float_count && static_cast<UInt16>(sorted_sample[i] >> right_bits) == left_part; ++i)
                ++frequency;
            params.left_part_freq[distinct_count] = {frequency, left_part};
            ++distinct_count;
        }

        /// Sort left part values by frequency desc, left part value asc
        std::sort(
            params.left_part_freq,
            params.left_part_freq + distinct_count,
            [](const auto & a, const auto & b) { return a.first != b.first ? a.first > b.first : a.second < b.second; });

        /// Number of values that cannot be encoded with the current left_bits and would become exceptions
        UInt16 exceptions_count = 0;
        for (UInt8 i = ALP_RD_MAX_DICT_SIZE; i < distinct_count; ++i)
            exceptions_count += params.left_part_freq[i].first;

        /// Trim dictionary to max size and calculate estimated encoding size
        params.dict_size = std::min(distinct_count, ALP_RD_MAX_DICT_SIZE);

        const UInt8 dict_bits = ALPUtils<T>::calcRdDictBits(params.dict_size);

        /// Estimated size is calculated as the sum of: left part bit-width, right part bit-width, and average exception size in bits per float
        params.estimated_size = static_cast<double>(dict_bits) + static_cast<double>(right_bits)
            + static_cast<double>(exceptions_count * (sizeof(UInt16) + sizeof(T)) * 8) / static_cast<double>(float_count);

        return params;
    }
};

template <FLOAT T>
class ALPRDCodecDecoder
{
public:
    ALPRDCodecDecoder() { } /// NOLINT(modernize-use-equals-default,hicpp-use-equals-default)

    UInt32 decode(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size)
    {
        if (uncompressed_size % sizeof(T) != 0)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ALP(RD)-encoded data, invalid uncompressed size");

        const char * source_end = source + source_size;
        const char * dest_start = dest;
        const char * dest_end = dest + uncompressed_size;

        source = decodeDictParams(source, source_end);

        while (dest < dest_end)
        {
            const UInt16 block_float_count
                = static_cast<UInt16>(std::min<size_t>(ALP_BLOCK_MAX_FLOAT_COUNT, (dest_end - dest) / sizeof(T)));
            source = decodeBlock(source, source_end, dest, block_float_count);
            dest += block_float_count * sizeof(T);
        }

        if (source != source_end || dest != dest_end)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ALP(RD)-encoded data, stream size mismatch");

        return static_cast<UInt32>(dest - dest_start);
    }

private:
    using Unsigned = ALPFloatTraits<T>::Unsigned;

    struct DictParams
    {
        UInt8 left_bits{};
        UInt8 dict_size{};
        UInt16 left_parts[ALP_RD_MAX_DICT_SIZE]{};
    };

    struct BlockState
    {
        alignas(ALP_BUFFER_ALIGNMENT) UInt16 encoded_left[ALP_BLOCK_MAX_FLOAT_COUNT];
        alignas(ALP_BUFFER_ALIGNMENT) Unsigned encoded_right[ALP_BLOCK_MAX_FLOAT_COUNT];
    };

    DictParams dict_params;
    BlockState block;

    /// Returns the end of the dictionary in `source`
    const char * decodeDictParams(const char * source, const char * source_end)
    {
        if (unlikely(source_end - source < ALP_RD_HEADER_MIN_SIZE))
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ALP(RD)-encoded data, incomplete RD header");

        /// Read left bit-width
        dict_params.left_bits = static_cast<UInt8>(*source);
        ++source;
        if (unlikely(dict_params.left_bits == 0 || dict_params.left_bits > ALP_RD_CUTTING_LIMIT))
            throw Exception(
                ErrorCodes::CANNOT_DECOMPRESS,
                "Cannot decompress ALP(RD)-encoded data, invalid left bit-width: {}, allowed: {}-{}",
                static_cast<UInt32>(dict_params.left_bits),
                1,
                static_cast<UInt32>(ALP_RD_CUTTING_LIMIT));

        /// Read dictionary size
        const UInt8 dict_size = static_cast<UInt8>(*source);
        ++source;
        if (unlikely(dict_size == 0))
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ALP(RD)-encoded data, invalid dictionary size: 0");
        if (unlikely(dict_size > ALP_RD_MAX_DICT_SIZE))
            throw Exception(
                ErrorCodes::CANNOT_DECOMPRESS,
                "Cannot decompress ALP(RD)-encoded data, invalid dictionary size: {}, max allowed: {}",
                static_cast<UInt32>(dict_size),
                static_cast<UInt32>(ALP_RD_MAX_DICT_SIZE));

        /// Validate dictionary values size
        if (unlikely(static_cast<size_t>(source_end - source) < dict_size * sizeof(UInt16)))
            throw Exception(
                ErrorCodes::CANNOT_DECOMPRESS,
                "Cannot decompress ALP(RD)-encoded data, incomplete dictionary values, available size: {}, expected size: {}",
                source_end - source,
                dict_size * sizeof(UInt16));

        /// Read dictionary values
        const UInt32 dict_value_limit = 1 << dict_params.left_bits;

        dict_params.dict_size = dict_size;
        for (UInt16 i = 0; i < dict_size; ++i)
        {
            const UInt16 dict_entry = unalignedLoadLittleEndian<UInt16>(source);
            if (unlikely(dict_entry >= dict_value_limit))
                throw Exception(
                    ErrorCodes::CANNOT_DECOMPRESS,
                    "Cannot decompress ALP(RD)-encoded data, invalid dictionary value: {}, limit: {}",
                    dict_entry,
                    dict_value_limit - 1);

            source += sizeof(UInt16);

            dict_params.left_parts[i] = dict_entry;
        }

        /// The lookup in `decodeBlock` reads all entries, so the unused ones repeat entry 0
        std::fill(dict_params.left_parts + dict_size, std::end(dict_params.left_parts), dict_params.left_parts[0]);

        return source;
    }

    template <UInt8 dict_size_limit>
    ALWAYS_INLINE void replaceIndicesWithLeftParts(const UInt16 float_count)
    {
#if defined(__aarch64__) && !defined(DEBUG_OR_SANITIZER_BUILD)
#pragma clang loop vectorize(enable)
#endif
        for (UInt16 i = 0; i < float_count; ++i)
        {
            const UInt16 dict_index = block.encoded_left[i];
            UInt16 left_part = dict_params.left_parts[0];
            for (UInt8 d = 1; d < dict_size_limit; ++d)
                left_part = dict_index == d ? dict_params.left_parts[d] : left_part;
            block.encoded_left[i] = left_part;
        }
    }

    /// Returns the end of the block in `source`
    const char * decodeBlock(const char * source, const char * source_end, char * dest, const UInt16 float_count)
    {
        if (unlikely(source_end - source < ALP_RD_UNENCODED_BLOCK_HEADER_SIZE))
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ALP(RD)-encoded data, incomplete block header");

        /// Read exception count
        const UInt16 exception_count = unalignedLoadLittleEndian<UInt16>(source);
        source += sizeof(UInt16);

        if (exception_count == ALP_RD_UNENCODED_BLOCK_MARKER)
            return ALPUtils<T>::decompressUnencodedBlock(source, source_end, dest, float_count);

        /// Calculate additional parameters based on header values
        const UInt8 dict_size = dict_params.dict_size;
        UInt8 dict_bits = ALPUtils<T>::calcRdDictBits(dict_size);
        UInt8 right_bits = ALPUtils<T>::calcRdRightBits(dict_params.left_bits);

        UInt16 bitpacked_left_bytes = Compression::FFOR::calculateBitpackedBytes<ALP_BLOCK_MAX_FLOAT_COUNT>(dict_bits);
        UInt16 bitpacked_right_bytes = Compression::FFOR::calculateBitpackedBytes<ALP_BLOCK_MAX_FLOAT_COUNT>(right_bits);

        /// Validate block payload size
        const size_t total_encoded_size = bitpacked_left_bytes /// Left part bit-packed indices
            + bitpacked_right_bytes /// Right part bit-packed values
            + exception_count * (sizeof(UInt16) + sizeof(T)); /// Exceptions
        if (unlikely(static_cast<size_t>(source_end - source) < total_encoded_size))
            throw Exception(
                ErrorCodes::CANNOT_DECOMPRESS,
                "Cannot decompress ALP(RD)-encoded data, incomplete block payload, available size: {}, left bit-width: {}, dictionary "
                "size: {}, exceptions: {}",
                source_end - source,
                static_cast<UInt32>(dict_params.left_bits),
                static_cast<UInt32>(dict_size),
                static_cast<UInt32>(exception_count));

        /// Unpack left part indices straight from the stream
        Compression::FFOR::bitUnpack(reinterpret_cast<const UInt16 *>(source), block.encoded_left, dict_bits, 0);
        source += bitpacked_left_bytes;

        /// Unpack right part values straight from the stream
        Compression::FFOR::bitUnpack(reinterpret_cast<const Unsigned *>(source), block.encoded_right, right_bits, 0);
        source += bitpacked_right_bytes;

        /// If any dictionary index is invalid, the maximum one is. Checking it up front keeps the loops below branch-free.
        /// With a power-of-two dictionary size, every index of `dict_bits` bits is valid.
        if (!std::has_single_bit(static_cast<unsigned>(dict_size)))
        {
            UInt16 max_dict_index = 0;
            for (UInt16 i = 0; i < float_count; ++i)
                max_dict_index = std::max(max_dict_index, block.encoded_left[i]);
            if (unlikely(max_dict_index >= dict_size))
                throw Exception(
                    ErrorCodes::CANNOT_DECOMPRESS,
                    "Cannot decompress ALP(RD)-encoded data, invalid dictionary index: {}, dict size: {}",
                    max_dict_index,
                    static_cast<UInt16>(dict_size));
        }

        /// A smaller dictionary needs fewer compares per value
        if (dict_size <= 2)
            replaceIndicesWithLeftParts<2>(float_count);
        else if (dict_size <= 4)
            replaceIndicesWithLeftParts<4>(float_count);
        else
            replaceIndicesWithLeftParts<ALP_RD_MAX_DICT_SIZE>(float_count);

        /// Write decoded values to output buffer
        for (UInt16 i = 0; i < float_count; ++i)
        {
            const Unsigned decoded_value = (static_cast<Unsigned>(block.encoded_left[i]) << right_bits) | block.encoded_right[i];
            unalignedStoreLittleEndian<Unsigned>(dest + i * sizeof(T), decoded_value);
        }

        return ALPUtils<T>::readExceptions(source, exception_count, dest, float_count, "ALP(RD)");
    }
};

template <FLOAT T>
UInt32 compressDataForType(CompressionCodecALP::Variant variant, const char * source, UInt32 source_size, char * dest, bool & is_rd)
{
    using Variant = CompressionCodecALP::Variant;

    if (source_size % sizeof(T) != 0)
        throw Exception(
            ErrorCodes::CANNOT_COMPRESS, "Cannot compress with ALP codec, data size {} is not aligned to {}", source_size, sizeof(T));

    const UInt32 float_count = source_size / sizeof(T);

    if (variant == Variant::STD || variant == Variant::DEFAULT || variant == Variant::AUTO)
    {
        ALPCodecEncoder<T> encoder;
        /// `AUTO` leaves the data to `RD` if `STD` is estimated to need too many bits per value
        if (encoder.estimateParamCandidates(source, float_count) || variant == Variant::STD)
            return encoder.encodeBlocks(source, float_count, dest);
    }
    else if (variant != Variant::RD)
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress with codec ALP, unsupported variant {}", variant);

    is_rd = true;
    return ALPRDCodecEncoder<T>().encode(source, float_count, dest);
}

}

CompressionCodecALP::CompressionCodecALP(UInt8 float_width_, Variant variant_)
    : float_width(float_width_)
    , variant(variant_)
{
}

ASTPtr CompressionCodecALP::getCodecDescription() const
{
    ASTs arguments;
    if (variant != Variant::DEFAULT)
    {
        String variant_str;
        switch (variant)
        {
            case Variant::AUTO: variant_str = "AUTO"; break;
            case Variant::STD: variant_str = "STD"; break;
            case Variant::RD: variant_str = "RD"; break;
            default: throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown ALP variant");
        }

        arguments.push_back(make_intrusive<ASTIdentifier>(variant_str));
    }

    return makeCodecDescription("ALP", arguments);
}

uint8_t CompressionCodecALP::getMethodByte() const { return static_cast<uint8_t>(CompressionMethodByte::ALP); }

void CompressionCodecALP::updateHash(SipHash & hash) const
{
    getCodecDescription()->updateTreeHash(hash, /* ignore_aliases */ true);
    hash.update(float_width);
}

String CompressionCodecALP::getDescription() const { return "Adaptive Lossless floating-Point; suitable for time series data."; }

UInt32 CompressionCodecALP::getMaxCompressedDataSize(UInt32 uncompressed_size) const
{
    /// Maximum possible encoding size = uncompressed data + codec header + number of blocks * block header
    const UInt32 num_blocks = uncompressed_size / float_width / ALP_BLOCK_MAX_FLOAT_COUNT + 1;
    return uncompressed_size + ALP_CODEC_HEADER_SIZE + ALP_RD_HEADER_TOTAL_MAX_SIZE
        + num_blocks * std::max(ALP_BLOCK_HEADER_SIZE, ALP_RD_BLOCK_HEADER_SIZE);
}

UInt32 CompressionCodecALP::doCompressData(const char * source, UInt32 source_size, char * dest) const
{
    if (unlikely(source_size == 0))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot compress with ALP codec, source size is 0");

    /// Write ALP header
    char * meta_byte = dest;
    *dest = ALP_CODEC_VERSION;
    ++dest;
    *dest = float_width;
    ++dest;
    unalignedStoreLittleEndian<UInt16>(dest, ALP_BLOCK_MAX_FLOAT_COUNT);
    dest += sizeof(UInt16);

    UInt32 dest_size = 0;
    bool is_rd = false;

    if (float_width == sizeof(Float32))
        dest_size = compressDataForType<Float32>(variant, source, source_size, dest, is_rd);
    else if (float_width == sizeof(Float64))
        dest_size = compressDataForType<Float64>(variant, source, source_size, dest, is_rd);
    else
        throw Exception(
            ErrorCodes::CANNOT_COMPRESS, "Cannot compress with codec ALP, unsupported float width {}", static_cast<size_t>(float_width));

    if (is_rd)
        *meta_byte |= 1 << 4; /// Set variant bit to indicate RD variant

    return dest_size + ALP_CODEC_HEADER_SIZE;
}

UInt32 CompressionCodecALP::doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const
{
    if (source_size < ALP_CODEC_HEADER_SIZE)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ALP-encoded data, data has wrong header");

    const UInt8 meta_byte = static_cast<UInt8>(*source);
    ++source;
    const UInt8 codec_version = meta_byte & 0x0F;
    const UInt8 codec_variant = meta_byte >> 4 & 0x01;
    const bool codec_std_variant = codec_variant == 0;

    if (codec_version != ALP_CODEC_VERSION)
        throw Exception(
            ErrorCodes::CANNOT_DECOMPRESS,
            "Cannot decompress ALP-encoded data, unsupported codec version {}",
            static_cast<UInt32>(codec_version));

    if (meta_byte & 0xE0) /// Check reserved bits (bits 5, 6, 7)
        throw Exception(
            ErrorCodes::CANNOT_DECOMPRESS,
            "Cannot decompress ALP-encoded data, invalid meta byte with reserved bits set: {}",
            static_cast<UInt32>(meta_byte));

    const UInt8 data_float_width = static_cast<UInt8>(*source);
    ++source;

    const UInt16 block_float_count = unalignedLoadLittleEndian<UInt16>(source);
    source += sizeof(UInt16);
    if (block_float_count != ALP_BLOCK_MAX_FLOAT_COUNT)
        throw Exception(
            ErrorCodes::CANNOT_DECOMPRESS,
            "Cannot decompress ALP-encoded data, supported block float count is {}, got {}",
            ALP_BLOCK_MAX_FLOAT_COUNT,
            block_float_count);

    source_size -= ALP_CODEC_HEADER_SIZE;
    UInt32 dest_size = 0;

    if (data_float_width == sizeof(Float32))
    {
        if (codec_std_variant)
            dest_size = ALPCodecDecoder<Float32>().decode(source, source_size, dest, uncompressed_size);
        else
            dest_size = ALPRDCodecDecoder<Float32>().decode(source, source_size, dest, uncompressed_size);
    }
    else if (data_float_width == sizeof(Float64))
    {
        if (codec_std_variant)
            dest_size = ALPCodecDecoder<Float64>().decode(source, source_size, dest, uncompressed_size);
        else
            dest_size = ALPRDCodecDecoder<Float64>().decode(source, source_size, dest, uncompressed_size);
    }
    else
        throw Exception(
            ErrorCodes::CANNOT_DECOMPRESS,
            "Cannot decompress ALP-encoded data, unsupported float width {}",
            static_cast<size_t>(data_float_width));

    return dest_size;
}

namespace
{

bool isApplicableToType(const IDataType & column_type) { return WhichDataType(column_type).isNativeFloat(); }

}

void registerCodecALP(CompressionCodecFactory & factory)
{
    auto method_code = static_cast<UInt8>(CompressionMethodByte::ALP);
    auto codec_builder = [&](const ASTPtr & arguments, const IDataType * column_type) -> CompressionCodecPtr
    {
        if (arguments && arguments->children.size() > 1)
            throw Exception(
                ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE,
                "ALP codec must have zero or one parameter, given {}",
                arguments->children.size());

        UInt8 float_width = sizeof(Float64);
        if (column_type)
        {
            if (!isApplicableToType(*column_type))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Codec ALP is not applicable for {} because the data type is not Float*",
                    column_type->getName());

            float_width = static_cast<UInt8>(column_type->getSizeOfValueInMemory());
        }

        CompressionCodecALP::Variant variant = CompressionCodecALP::Variant::DEFAULT;
        if (arguments && arguments->children.size() == 1)
        {
            const auto * variant_ident = arguments->children[0]->as<ASTIdentifier>();
            if (!variant_ident)
                throw Exception(ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "ALP codec variant must be an identifier: AUTO, STD or RD");

            const String variant_str = variant_ident->shortName();
            if (equalsCaseInsensitive(variant_str, "AUTO"))
                variant = CompressionCodecALP::Variant::AUTO;
            else if (equalsCaseInsensitive(variant_str, "STD"))
                variant = CompressionCodecALP::Variant::STD;
            else if (equalsCaseInsensitive(variant_str, "RD"))
                variant = CompressionCodecALP::Variant::RD;
            else
                throw Exception(
                    ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "ALP codec variant must be AUTO, STD or RD, given {}", variant_str);
        }

        return std::make_shared<CompressionCodecALP>(float_width, variant);
    };
    factory.registerCompressionCodecWithType("ALP", method_code, codec_builder, {.is_applicable_to_type = isApplicableToType});
}

CompressionCodecPtr getCompressionCodecALP(UInt8 float_width)
{
    return std::make_shared<CompressionCodecALP>(float_width, CompressionCodecALP::Variant::DEFAULT);
}

}
