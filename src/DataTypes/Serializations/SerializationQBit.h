#pragma once

#include <DataTypes/Serializations/SerializationNamed.h>
#include <DataTypes/Serializations/SimpleTextSerialization.h>

#include <Core/Field.h>
#include <Common/TargetSpecific.h>
#include <base/sanitizer_defs.h>

#include <bit>
#include <cstring>

namespace DB
{

class SerializationQBit final : public SimpleTextSerialization
{
private:
    friend class ColumnQBit;

    /* Nested tuple serialization that handles all the FixedString columns */
    SerializationPtr nested;
    /* Size of the vector element: 8, 16, 32, 64 */
    size_t element_size;
    /* Number of elements in the vector */
    size_t dimension;
    /* Number of dimensions stored together in one group of streams. Equal to `dimension` when not strided. */
    size_t stride;

    /// Helper template for serialization from Field tuple. Untransposes tuple data and writes floats
    template <typename FloatType>
    void serializeFloatsFromQBitTuple(const Tuple & tuple, WriteBuffer & ostr) const;

    /// Helper template for deserialization to Field tuple. Reads floats and transposes to tuple
    template <typename FloatType>
    Tuple deserializeFloatsToQBitTuple(ReadBuffer & istr) const;

    /// Helper template for serialization. Untransposes QBit data and writes floats. The writer function allows to write in any format
    /// wanted (i.e. comma-separated for text serialization, binary for binary serialization)
    template <typename FloatType, typename WriteFunc>
    void serializeFloatsFromQBit(const IColumn & column, size_t row_num, WriteFunc && write_func) const;

    /// Helper template for deserialization. Reads floats and transposes to QBit format
    template <typename FloatType, typename ReadFunc>
    void deserializeFloatsToQBit(IColumn & column, ReadFunc read) const;

    /// Helper function to validate and read QBit size from buffer for binary deserialization
    size_t validateAndReadQBitSize(ReadBuffer & istr, const FormatSettings & settings) const;

    /// Helper function to dispatch based on element_size to the appropriate float type
    template <typename Func>
    void dispatchByElementSize(Func && func) const;

    SerializationQBit(const SerializationPtr & nested_, size_t element_size_, size_t dimension_, size_t stride_)
        : nested(nested_)
        , element_size(element_size_)
        , dimension(dimension_)
        , stride(stride_)
    {
    }

    /// Number of stride groups. Equal to 1 when not strided.
    size_t getNumStrides() const { return dimension / stride; }

public:
    static UInt128 getHash(const SerializationPtr & nested_, size_t element_size_, size_t dimension_, size_t stride_);
    static SerializationPtr create(const SerializationPtr & nested_, size_t element_size_, size_t dimension_, size_t stride_);

    void serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings &) const override;

    void deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;

    void deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;

    /// Deserializes the string argument passed to QBit(...) and inserts the values in a column
    void deserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, bool whole) const override;

    /// Delegated to SerializationTuple
    void enumerateStreams(EnumerateStreamsSettings & settings, const StreamCallback & callback, const SubstreamData & data) const override;

    void serializeBinaryBulkStatePrefix(
        const IColumn & column, SerializeBinaryBulkSettings & settings, SerializeBinaryBulkStatePtr & state) const override;

    void serializeBinaryBulkStateSuffix(SerializeBinaryBulkSettings & settings, SerializeBinaryBulkStatePtr & state) const override;

    void deserializeBinaryBulkStatePrefix(
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsDeserializeStatesCache * cache) const override;

    void serializeBinaryBulkWithMultipleStreams(
        const IColumn & column,
        size_t offset,
        size_t limit,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void deserializeBinaryBulkWithMultipleStreams(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const override;

    /** Does bit transposition. This is general (inaccurate) idea of how the bits are mapped
      *     1st bit of 1st element -> 1st bit of 1st word
      *     1st bit of 2nd element -> 2nd bit of 1st word
      *     ...
      *     1st bit of 16th element -> 16th bit of 1st word
      *     2nd bit of 1st element  -> 1st bit of 2nd word
      *     etc.
      *
      * In practice, this is what happens
      *
      *   f_{i,j} = bit j of float i
      *
      *       ◄── First FixedString Column ──►   ◄── Second FixedString Column ──►
      *                                        │
      *     ╔════════════════╤════════════════╗ ╔════════════════╤════════════════╗
      *     ║  Upper Byte    │  Lower Byte    ║ ║  Upper Byte    │  Lower Byte    ║
      * ... ╟────────────────┼────────────────╢ ╟────────────────┼────────────────╢ ...
      *     ║ f₀,₈ ... f₀,₁₅ │ f₀,₀ ... f₀,₇  ║ ║ f₁,₈ ... f₁,₁₅ │ f₁,₀ ... f₁,₇  ║
      *     ╚════════════════╧════════════════╝ ╚════════════════╧════════════════╝
      *
      * Notes:
      *  - transposeBits() is a per-value kernel: it maps one float at row i into the bit planes.
      *  - FixedString columns are MSB first, so first column contains the most significant bits of all Floats.
      *  - Bit planes are emitted MSB→LSB overall (higher j first).
      *  - Within each 8-row pack the row order is flipped (…, 16..23, 8..15, 0..7).
      *  - Motivation: this is faster to unpack in the scalar algorithm.
      */
    template <class Word>
    static void transposeBits(Word src, size_t row_i, size_t total_bits, char * const * __restrict dst);

    /// The CPU-dispatched kernel that untransposes one bit plane (see resolveUntransposeBitPlane).
    template <typename T>
    using UntransposeBitPlaneFn = void (*)(const UInt8 * __restrict src, T * __restrict dst, size_t stride_len, T bit_mask);

    /** Resolve the kernel that, for a given FixedString column, reads the packed bytes of that column’s bit plane and "scatters" each bit
      * into the correct positions of the dst buffer, reconstructing the original row-wise bit layout across all elements.
      * The bit_mask T(1) << (sizeof(T) * 8 - 1 - bit) selects which bit in each T to set.
      *
      * The kernel is chosen by CPU capability. Resolve it once and call the function in a loop to keep the check out of the hot path.
      */
    template <typename T>
    static UntransposeBitPlaneFn<T> resolveUntransposeBitPlane();
};

/// clang-format can't deal with function definitions inside macros right now.
// clang-format off

/// Generic kernel that untransposes one bit plane. Defined in the header s.t. it inlines into hot loops.
DECLARE_DEFAULT_CODE(
    template <typename T>
    ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW void untransposeBitPlaneImpl(const UInt8 * __restrict src, T * __restrict dst, size_t stride_len, T bit_mask)
    {
        const size_t bytes_per_fs = stride_len / 8;
        ssize_t row_base = static_cast<ssize_t>(stride_len) - 1;

        for (size_t b = 0; b < bytes_per_fs; ++b, row_base -= 8)
        {
            const uint8_t v = src[b];

            /// Fast out on common all-zeros case
            if (!v)
                continue;

            for (int i = 0; i < 8; ++i)
            {
                /// Mask is 0...0 if current bit is 0, 1...1 if it is 1. Use it to avoid a branch
                T mask = static_cast<T>(-T((v >> i) & 1));
                dst[row_base - 7 + i] |= (mask & bit_mask);
            }
        }
    })
// clang-format on

namespace QBitUntranspose
{

using Bytes [[gnu::vector_size(16)]] = uint8_t;

/// 16 words of type T.
template <typename T> struct WordsOf;
template <> struct WordsOf<uint8_t> { using Type [[gnu::vector_size(16)]] = uint8_t; };
template <> struct WordsOf<UInt16> { using Type [[gnu::vector_size(32)]] = UInt16; };
template <> struct WordsOf<UInt32> { using Type [[gnu::vector_size(64)]] = UInt32; };
template <> struct WordsOf<UInt64> { using Type [[gnu::vector_size(128)]] = UInt64; };

/// Transposes the 8 x 8 bit matrix of every byte lane: if `x[r]` holds plane `7 - r`, bit `7 - j` of `x[i]` becomes bit `i` of plane `j`.
ALWAYS_INLINE inline void transposeBitMatrices(Bytes * x)
{
    const Bytes low_nibbles = Bytes{} + static_cast<uint8_t>(0x0F);
    const Bytes low_pairs = Bytes{} + static_cast<uint8_t>(0x33);
    const Bytes low_bits = Bytes{} + static_cast<uint8_t>(0x55);
    for (size_t r = 0; r < 4; ++r)
    {
        const Bytes a = x[r];
        const Bytes b = x[r + 4];
        x[r] = (a & low_nibbles) | (b << 4);
        x[r + 4] = (a >> 4) | (b & ~low_nibbles);
    }
    for (size_t r : {0, 1, 4, 5})
    {
        const Bytes a = x[r];
        const Bytes b = x[r + 2];
        x[r] = (a & low_pairs) | ((b << 2) & ~low_pairs);
        x[r + 2] = ((a >> 2) & low_pairs) | (b & ~low_pairs);
    }
    for (size_t r : {0, 2, 4, 6})
    {
        const Bytes a = x[r];
        const Bytes b = x[r + 1];
        x[r] = (a & low_bits) | ((b << 1) & ~low_bits);
        x[r + 1] = ((a >> 1) & low_bits) | (b & ~low_bits);
    }
}

/// Byte `8 * m + i` of `out` (8 vectors, 128 bytes) is byte `m` of `x[i]`.
ALWAYS_INLINE inline void interleaveBytes(const Bytes * x, Bytes * out)
{
    using Pairs [[gnu::vector_size(16)]] = UInt16;
    using Quads [[gnu::vector_size(16)]] = UInt32;

    Bytes pairs[8];
    for (size_t k = 0; k < 4; ++k)
    {
        pairs[2 * k] = __builtin_shufflevector(x[2 * k], x[2 * k + 1], 0, 16, 1, 17, 2, 18, 3, 19, 4, 20, 5, 21, 6, 22, 7, 23);
        pairs[2 * k + 1] = __builtin_shufflevector(x[2 * k], x[2 * k + 1], 8, 24, 9, 25, 10, 26, 11, 27, 12, 28, 13, 29, 14, 30, 15, 31);
    }
    for (size_t half = 0; half < 2; ++half)
    {
        Pairs quads[4];
        for (size_t k = 0; k < 2; ++k)
        {
            const auto a = std::bit_cast<Pairs>(pairs[4 * k + half]);
            const auto b = std::bit_cast<Pairs>(pairs[4 * k + 2 + half]);
            quads[2 * k] = __builtin_shufflevector(a, b, 0, 8, 1, 9, 2, 10, 3, 11);
            quads[2 * k + 1] = __builtin_shufflevector(a, b, 4, 12, 5, 13, 6, 14, 7, 15);
        }
        for (size_t q = 0; q < 2; ++q)
        {
            const auto a = std::bit_cast<Quads>(quads[q]);
            const auto b = std::bit_cast<Quads>(quads[2 + q]);
            out[4 * half + 2 * q] = std::bit_cast<Bytes>(Quads(__builtin_shufflevector(a, b, 0, 4, 1, 5)));
            out[4 * half + 2 * q + 1] = std::bit_cast<Bytes>(Quads(__builtin_shufflevector(a, b, 2, 6, 3, 7)));
        }
    }
}

/// The cost of transposing a batch of 8 planes of a 16-byte chunk, in plane bytes of the per-plane kernel.
template <typename T>
constexpr size_t batch_cost = 12 + 4 * sizeof(T);

/// Lane `b` is byte `b` of the chunk; a partial chunk clears the lanes from `count` on.
template <bool full>
ALWAYS_INLINE inline Bytes loadChunk(const UInt8 * src, size_t count)
{
    static constexpr uint8_t lane_masks[32] = {255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255};
    Bytes x;
    memcpy(&x, src, sizeof(x));
    if constexpr (!full)
    {
        Bytes mask;
        memcpy(&mask, lane_masks + 16 - count, sizeof(mask));
        x &= mask;
    }
    return x;
}

/// Untransposes the groups of 8 dimensions [begin, begin + count) of one row; a full chunk is 16 groups.
template <typename T, bool full>
ALWAYS_INLINE inline void untransposeChunk(
    const UInt8 * const * planes, size_t offset, size_t precision, size_t bytes, size_t begin, size_t count, T * __restrict dst)
{
    using Words = typename WordsOf<T>::Type;
    using Lanes = bool __attribute__((ext_vector_type(16)));
    static_assert(sizeof(Lanes) == sizeof(uint16_t));
    constexpr size_t word_bytes = sizeof(T);
    const size_t batches = (precision + 7) / 8;
    /// Byte `b` of a plane holds group `bytes - 1 - b`.
    const size_t first_byte = bytes - begin - count;

    /// The per-plane kernel skips zero bytes, so it is faster on a chunk with few nonzero byte lanes (a sparse vector).
    Bytes any{};
    for (size_t plane = 0; plane < precision; ++plane)
        any |= loadChunk<full>(planes[plane] + offset + first_byte, count);
    uint32_t lanes = std::bit_cast<uint16_t>(__builtin_convertvector(any, Lanes));
    if (2 * static_cast<size_t>(std::popcount(lanes)) * precision < batch_cost<T> * batches)
    {
        memset(dst + 8 * begin, 0, 8 * count * sizeof(T));
        for (; lanes; lanes &= lanes - 1)
        {
            /// A bitcast of `Lanes` puts lane 0 in the most significant bit on a big-endian machine.
            const auto zeros = static_cast<size_t>(std::countr_zero(lanes));
            const size_t b = std::endian::native == std::endian::little ? zeros : 15 - zeros;
            T * out = dst + 8 * (begin + count - 1 - b);
            for (size_t plane = 0; plane < precision; ++plane)
            {
                const T bit_mask = static_cast<T>(T(1) << (8 * word_bytes - 1 - plane));
                TargetSpecific::Default::untransposeBitPlaneImpl<T>(planes[plane] + offset + first_byte + b, out, 8, bit_mask);
            }
        }
        return;
    }

    const size_t skip = 16 - count;
    for (size_t batch = 0; batch < batches; ++batch)
    {
        Bytes x[8];
        for (size_t r = 0; r < 8; ++r)
        {
            const size_t plane = batch * 8 + 7 - r;
            x[r] = plane < precision ? loadChunk<full>(planes[plane] + offset + first_byte, count) : Bytes{};
        }
        /// Lane `m` holds group `begin + m - skip`; the lanes below `skip` of a partial chunk are padding.
        for (auto & v : x)
            v = __builtin_shufflevector(v, v, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0);
        transposeBitMatrices(x);
        Bytes interleaved[8];
        interleaveBytes(x, interleaved);
        /// Batch 0 holds the most significant planes.
        const unsigned shift = static_cast<unsigned>(8 * (word_bytes - 1 - batch));
        /// Vector `o` holds lanes `2 * o` and `2 * o + 1`.
        for (size_t o = skip / 2; o < 8; ++o)
        {
            Words v = __builtin_convertvector(interleaved[o], Words) << shift;
            if (2 * o + 1 == skip)
            {
                /// Only the second lane of this vector, group `begin`, is in the chunk.
                using HalfWords [[gnu::vector_size(sizeof(Words) / 2)]] = T;
                HalfWords h;
                memcpy(&h, reinterpret_cast<const char *>(&v) + sizeof(h), sizeof(h));
                T * out = dst + 8 * begin;
                if (batch != 0)
                {
                    HalfWords prev;
                    memcpy(&prev, out, sizeof(prev));
                    h |= prev;
                }
                memcpy(out, &h, sizeof(h));
                continue;
            }
            T * out = dst + 8 * (begin + 2 * o - skip);
            if (batch != 0)
            {
                Words prev;
                memcpy(&prev, out, sizeof(prev));
                v |= prev;
            }
            memcpy(out, &v, sizeof(v));
        }
    }
}

}

/// Same result as clearing `dst` and calling `untransposeBitPlaneImpl` for each of the `precision` planes.
/// `planes[j] + offset` is the row's `stride_len / 8` bytes of plane `j`; up to 15 bytes past them are read (`PaddedPODArray` padding).
template <typename T>
void untransposeBitPlanes(const UInt8 * const * planes, size_t offset, size_t precision, T * __restrict dst, size_t stride_len)
{
    const size_t bytes = stride_len / 8;
    size_t begin = 0;
    for (; begin + 16 <= bytes; begin += 16)
        QBitUntranspose::untransposeChunk<T, true>(planes, offset, precision, bytes, begin, 16, dst);
    if (begin < bytes)
        QBitUntranspose::untransposeChunk<T, false>(planes, offset, precision, bytes, begin, bytes - begin, dst);
}

}
