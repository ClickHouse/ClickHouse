#include "config.h"

#if USE_BLAKE3

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <base/IPv4andIPv6.h>
#include <Common/TargetSpecific.h>

#include <llvm/Support/BLAKE3.h>

#if USE_BLAKE3 && USE_X86_64_MULTITARGET_CODE
#    define BLAKE3_MULTI_BUFFER 1
#    include <base/simd.h>
#else
#    define BLAKE3_MULTI_BUFFER 0
#endif

#include <algorithm>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}

struct ImplBLAKE3
{
    static constexpr auto name = "BLAKE3";
    enum
    {
        length = 32
    };

    static void apply(const char * begin, size_t size, unsigned char * out_char_data)
    {
        static_assert(LLVM_BLAKE3_OUT_LEN == ImplBLAKE3::length);
        auto & result = *reinterpret_cast<std::array<uint8_t, LLVM_BLAKE3_OUT_LEN> *>(out_char_data);

        llvm::BLAKE3 hasher;
        if (size > 0)
            hasher.update(llvm::StringRef(begin, size));
        hasher.final(result);
    }

    /// Hash all rows of a column at once, see BLAKE3MultiBuffer below. Fewer rows than this are hashed one by one:
    /// a group of lanes costs about as much as hashing 3 or 4 short rows.
    static constexpr size_t min_rows_per_group = 4;
    static void executeStrings(const UInt8 * data, const IColumn::Offset * offsets, size_t rows, UInt8 * out);
    static void executeFixed(const UInt8 * data, size_t row_size, size_t rows, UInt8 * out);
};

#if BLAKE3_MULTI_BUFFER
/// BLAKE3 of many inputs of at most one chunk (1024 bytes) at once, one input per 32-bit lane: 16 with AVX-512, 8 with AVX2.
/// Every lane has its own number of blocks, last block length and flags, and keeps its chaining value after its last block.
/// For an input of one chunk the chaining value after the last block (with the ROOT flag) is the hash.
#    if defined(__AVX2__)
#        define DECLARE_BLAKE3_TARGET_CODE(...) \
            DECLARE_DEFAULT_CODE(__VA_ARGS__) \
            DECLARE_X86_64_V4_SPECIFIC_CODE(__VA_ARGS__)
#    else
#        define DECLARE_BLAKE3_TARGET_CODE(...) DECLARE_X86_64_V4_SPECIFIC_CODE(__VA_ARGS__)
#    endif

DECLARE_BLAKE3_TARGET_CODE(
namespace BLAKE3MultiBuffer
{

constexpr UInt32 IV[8] = {0x6A09E667, 0xBB67AE85, 0x3C6EF372, 0xA54FF53A, 0x510E527F, 0x9B05688C, 0x1F83D9AB, 0x5BE0CD19};

constexpr UInt8 MSG_SCHEDULE[7][16] = {
    {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
    {2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8},
    {3, 4, 10, 12, 13, 2, 7, 14, 6, 5, 9, 0, 11, 15, 8, 1},
    {10, 7, 12, 9, 14, 3, 13, 15, 4, 0, 11, 2, 5, 8, 1, 6},
    {12, 13, 9, 11, 15, 10, 14, 8, 7, 2, 5, 3, 0, 1, 6, 4},
    {9, 14, 11, 5, 8, 12, 15, 1, 13, 3, 0, 10, 2, 6, 4, 7},
    {11, 15, 5, 0, 1, 9, 8, 6, 14, 10, 2, 12, 3, 4, 7, 13},
};

constexpr UInt32 CHUNK_START = 1;
constexpr UInt32 CHUNK_END = 2;
constexpr UInt32 ROOT = 8;
constexpr size_t BLOCK_LEN = 64;
constexpr size_t CHUNK_LEN = 1024;
constexpr size_t OUT_LEN = 32;

/// 64 bytes with all bits set and 64 zero bytes: the 64 bytes at offset 64 - n keep the first n bytes of a block.
alignas(64) constexpr UInt8 KEEP_FIRST_BYTES[2 * BLOCK_LEN] = {
    255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
    255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
    255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
    255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255};

template <int bits, typename V>
ALWAYS_INLINE V rotateRight(V x)
{
    return (x >> bits) | (x << (32 - bits));
}

template <typename V>
ALWAYS_INLINE void g(V & a, V & b, V & c, V & d, V mx, V my)
{
    a = a + b + mx;
    d = rotateRight<16>(d ^ a);
    c = c + d;
    b = rotateRight<12>(b ^ c);
    a = a + b + my;
    d = rotateRight<8>(d ^ a);
    c = c + d;
    b = rotateRight<7>(b ^ c);
}

template <size_t r, typename V>
ALWAYS_INLINE void compressRound(V (&v)[16], const V (&m)[16])
{
    constexpr const UInt8 * s = MSG_SCHEDULE[r];
    g(v[0], v[4], v[8], v[12], m[s[0]], m[s[1]]);
    g(v[1], v[5], v[9], v[13], m[s[2]], m[s[3]]);
    g(v[2], v[6], v[10], v[14], m[s[4]], m[s[5]]);
    g(v[3], v[7], v[11], v[15], m[s[6]], m[s[7]]);
    g(v[0], v[5], v[10], v[15], m[s[8]], m[s[9]]);
    g(v[1], v[6], v[11], v[12], m[s[10]], m[s[11]]);
    g(v[2], v[7], v[8], v[13], m[s[12]], m[s[13]]);
    g(v[3], v[4], v[9], v[14], m[s[14]], m[s[15]]);
}

/// The 64-byte block at `offset` of an input of `size` bytes as 16 words, padded with zeros.
/// A last block shorter than 64 bytes is read whole and masked: the columns allow reading
/// up to 63 bytes after the end of the data (see PaddedSpan).
ALWAYS_INLINE inline void loadBlock(const UInt8 * input, size_t size, size_t offset, UInt32x16 & block)
{
    if (size <= offset)
    {
        block = UInt32x16{};
        return;
    }
    SIMD::load(block, input + offset);
    if (size - offset < BLOCK_LEN)
    {
        UInt32x16 keep;
        SIMD::load(keep, KEEP_FIRST_BYTES + BLOCK_LEN - (size - offset));
        block &= keep;
    }
}

/// Writes the hashes of Lanes::count inputs of at most CHUNK_LEN bytes each to outputs[i].
template <typename Lanes>
ALWAYS_INLINE void hashGroup(const UInt8 * const * inputs, const UInt32 * sizes, UInt8 * const * outputs)
{
    using V = typename Lanes::Vector;
    V size_v{};
    V last_block_v{};
    UInt32 num_blocks = 1;
    for (size_t i = 0; i < Lanes::count; ++i)
    {
        const UInt32 last_block = sizes[i] == 0 ? 0 : static_cast<UInt32>((sizes[i] - 1) / BLOCK_LEN);
        size_v[i] = sizes[i];
        last_block_v[i] = last_block;
        num_blocks = std::max(num_blocks, last_block + 1);
    }
    /// Length of the last block: from 1 to 64 bytes, 0 only for an empty input.
    const V last_block_len_v = size_v - (last_block_v << 6);

    V h[8];
    for (size_t j = 0; j < 8; ++j)
        h[j] = V{} + IV[j];

    for (UInt32 block = 0; block < num_blocks; ++block)
    {
        const V block_v = V{} + block;
        /// All ones in the lanes that have this block, and in those for which it is the last one.
        V active;
        SIMD::greaterOrEqual(last_block_v, block_v, active);
        V last;
        SIMD::equal(block_v, last_block_v, last);
        const V block_len = (last & last_block_len_v) | (~last & static_cast<UInt32>(BLOCK_LEN));
        V flags = last & (CHUNK_END | ROOT);
        if (block == 0)
            flags |= CHUNK_START;

        V m[16];
        Lanes::loadMessages(inputs, sizes, block * BLOCK_LEN, m);

        /// The chunk counter is 0: an input of one chunk is the first chunk.
        V v[16] = {h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7], V{} + IV[0], V{} + IV[1], V{} + IV[2], V{} + IV[3], V{}, V{}, block_len, flags};
        compressRound<0>(v, m);
        compressRound<1>(v, m);
        compressRound<2>(v, m);
        compressRound<3>(v, m);
        compressRound<4>(v, m);
        compressRound<5>(v, m);
        compressRound<6>(v, m);
        for (size_t j = 0; j < 8; ++j)
            h[j] = (active & (v[j] ^ v[j + 8])) | (~active & h[j]);
    }
    Lanes::storeHashes(h, outputs);
}

/// `get_row(i)` returns the data and size of row i. Rows longer than one chunk are hashed one by one.
/// A group runs as many blocks as its longest row, so the other rows are grouped by their number of blocks:
/// otherwise one long row among short ones would keep most lanes idle.
template <typename Lanes, typename GetRow>
ALWAYS_INLINE void hashRows(size_t rows, GetRow && get_row, UInt8 * out)
{
    constexpr size_t max_blocks = CHUNK_LEN / BLOCK_LEN;
    const UInt8 * inputs[max_blocks][Lanes::count];
    UInt32 sizes[max_blocks][Lanes::count];
    UInt8 * outputs[max_blocks][Lanes::count];
    size_t pending[max_blocks] = {};
    for (size_t i = 0; i < rows; ++i)
    {
        const auto [data, size] = get_row(i);
        if (size > CHUNK_LEN)
        {
            ImplBLAKE3::apply(reinterpret_cast<const char *>(data), size, reinterpret_cast<unsigned char *>(out + i * OUT_LEN));
            continue;
        }
        const size_t last_block = size == 0 ? 0 : (size - 1) / BLOCK_LEN;
        size_t & lanes = pending[last_block];
        inputs[last_block][lanes] = data;
        sizes[last_block][lanes] = static_cast<UInt32>(size);
        outputs[last_block][lanes] = out + i * OUT_LEN;
        if (++lanes == Lanes::count)
        {
            hashGroup<Lanes>(inputs[last_block], sizes[last_block], outputs[last_block]);
            lanes = 0;
        }
    }

    /// The remaining rows, fewest blocks first, so that rows of similar length share a group.
    /// Empty rows fill the lanes of the last group.
    const UInt8 * group_inputs[Lanes::count];
    UInt32 group_sizes[Lanes::count];
    UInt8 * group_outputs[Lanes::count];
    UInt8 unused[Lanes::count][OUT_LEN];
    size_t last_block = 0;
    size_t taken = 0;
    while (true)
    {
        size_t lanes = 0;
        while (lanes < Lanes::count && last_block < max_blocks)
        {
            if (taken == pending[last_block])
            {
                ++last_block;
                taken = 0;
                continue;
            }
            group_inputs[lanes] = inputs[last_block][taken];
            group_sizes[lanes] = sizes[last_block][taken];
            group_outputs[lanes] = outputs[last_block][taken];
            ++taken;
            ++lanes;
        }
        if (lanes == 0)
            break;
        /// The last group, if it is too small for the lanes.
        if (lanes < ImplBLAKE3::min_rows_per_group)
        {
            for (size_t k = 0; k < lanes; ++k)
                ImplBLAKE3::apply(
                    reinterpret_cast<const char *>(group_inputs[k]), group_sizes[k], reinterpret_cast<unsigned char *>(group_outputs[k]));
            break;
        }
        for (size_t k = lanes; k < Lanes::count; ++k)
        {
            group_inputs[k] = group_inputs[0];
            group_sizes[k] = 0;
            group_outputs[k] = unused[k];
        }
        hashGroup<Lanes>(group_inputs, group_sizes, group_outputs);
    }
}

template <typename Lanes>
void hashStrings(const UInt8 * data, const IColumn::Offset * offsets, size_t rows, UInt8 * out)
{
    hashRows<Lanes>(
        rows,
        [&](size_t i)
        {
            const auto begin = offsets[static_cast<ssize_t>(i) - 1];
            return std::pair{data + begin, offsets[i] - begin};
        },
        out);
}

template <typename Lanes>
void hashFixed(const UInt8 * data, size_t row_size, size_t rows, UInt8 * out)
{
    hashRows<Lanes>(rows, [&](size_t i) { return std::pair{data + i * row_size, row_size}; }, out);
}

}
) // DECLARE_BLAKE3_TARGET_CODE

#    undef DECLARE_BLAKE3_TARGET_CODE

#    if defined(__AVX2__)
DECLARE_DEFAULT_CODE(
namespace BLAKE3MultiBuffer
{

/// 8 lanes of AVX2. A message block of a lane is two vectors of 8 words; two 8x8 transpositions give the words.
struct Lanes8
{
    static constexpr size_t count = 8;
    using Vector = UInt32x8;

    /// Row i becomes column i. Each step shuffles pairs of vectors: 32-bit words, then pairs of words within each
    /// 128-bit half (`vpunpck*dq`, `vpunpck*qdq`), then the halves (`vperm2i128`).
    static void transpose(Vector (&rows)[8])
    {
        Vector words[8];
        Vector pairs[8];
        for (size_t i = 0; i < 4; ++i)
        {
            words[2 * i] = __builtin_shufflevector(rows[2 * i], rows[2 * i + 1], 0, 8, 1, 9, 4, 12, 5, 13);
            words[2 * i + 1] = __builtin_shufflevector(rows[2 * i], rows[2 * i + 1], 2, 10, 3, 11, 6, 14, 7, 15);
        }
        for (size_t i = 0; i < 2; ++i)
        {
            pairs[4 * i] = __builtin_shufflevector(words[4 * i], words[4 * i + 2], 0, 1, 8, 9, 4, 5, 12, 13);
            pairs[4 * i + 1] = __builtin_shufflevector(words[4 * i], words[4 * i + 2], 2, 3, 10, 11, 6, 7, 14, 15);
            pairs[4 * i + 2] = __builtin_shufflevector(words[4 * i + 1], words[4 * i + 3], 0, 1, 8, 9, 4, 5, 12, 13);
            pairs[4 * i + 3] = __builtin_shufflevector(words[4 * i + 1], words[4 * i + 3], 2, 3, 10, 11, 6, 7, 14, 15);
        }
        for (size_t k = 0; k < 4; ++k)
        {
            rows[k] = __builtin_shufflevector(pairs[k], pairs[4 + k], 0, 1, 2, 3, 8, 9, 10, 11);
            rows[4 + k] = __builtin_shufflevector(pairs[k], pairs[4 + k], 4, 5, 6, 7, 12, 13, 14, 15);
        }
    }

    static void loadMessages(const UInt8 * const * inputs, const UInt32 * sizes, size_t offset, Vector (&m)[16])
    {
        Vector low[8];
        Vector high[8];
        for (size_t i = 0; i < count; ++i)
        {
            UInt32x16 block;
            loadBlock(inputs[i], sizes[i], offset, block);
            low[i] = __builtin_shufflevector(block, block, 0, 1, 2, 3, 4, 5, 6, 7);
            high[i] = __builtin_shufflevector(block, block, 8, 9, 10, 11, 12, 13, 14, 15);
        }
        transpose(low);
        transpose(high);
        for (size_t j = 0; j < 8; ++j)
        {
            m[j] = low[j];
            m[8 + j] = high[j];
        }
    }

    static void storeHashes(const Vector (&h)[8], UInt8 * const * outputs)
    {
        Vector rows[8];
        for (size_t j = 0; j < 8; ++j)
            rows[j] = h[j];
        transpose(rows);
        for (size_t i = 0; i < count; ++i)
            SIMD::store(outputs[i], rows[i]);
    }
};

}
) // DECLARE_DEFAULT_CODE
#    endif

DECLARE_X86_64_V4_SPECIFIC_CODE(
namespace BLAKE3MultiBuffer
{

/// 16 lanes of AVX-512. A message block of a lane is one vector of 16 words; a 16x16 transposition gives the words.
struct Lanes16
{
    static constexpr size_t count = 16;
    using Vector = UInt32x16;

    /// Row i becomes column i, as `transpose_vecs_512` of the BLAKE3 reference implementation. Each step shuffles
    /// pairs of vectors: 32-bit words, then pairs of words within each 128-bit lane (`vpunpck*dq`, `vpunpck*qdq`),
    /// then 128-bit lanes twice (`vshufi32x4`).
    static void transpose(Vector (&rows)[16])
    {
        Vector words[16];
        Vector pairs[16];
        Vector quads[16];
        for (size_t i = 0; i < 8; ++i)
        {
            words[2 * i] = __builtin_shufflevector(rows[2 * i], rows[2 * i + 1], 0, 16, 1, 17, 4, 20, 5, 21, 8, 24, 9, 25, 12, 28, 13, 29);
            words[2 * i + 1] = __builtin_shufflevector(rows[2 * i], rows[2 * i + 1], 2, 18, 3, 19, 6, 22, 7, 23, 10, 26, 11, 27, 14, 30, 15, 31);
        }
        for (size_t i = 0; i < 4; ++i)
        {
            pairs[4 * i] = __builtin_shufflevector(words[4 * i], words[4 * i + 2], 0, 1, 16, 17, 4, 5, 20, 21, 8, 9, 24, 25, 12, 13, 28, 29);
            pairs[4 * i + 1] = __builtin_shufflevector(words[4 * i], words[4 * i + 2], 2, 3, 18, 19, 6, 7, 22, 23, 10, 11, 26, 27, 14, 15, 30, 31);
            pairs[4 * i + 2] = __builtin_shufflevector(words[4 * i + 1], words[4 * i + 3], 0, 1, 16, 17, 4, 5, 20, 21, 8, 9, 24, 25, 12, 13, 28, 29);
            pairs[4 * i + 3] = __builtin_shufflevector(words[4 * i + 1], words[4 * i + 3], 2, 3, 18, 19, 6, 7, 22, 23, 10, 11, 26, 27, 14, 15, 30, 31);
        }
        for (size_t k = 0; k < 4; ++k)
        {
            quads[k] = __builtin_shufflevector(pairs[k], pairs[4 + k], 0, 1, 2, 3, 8, 9, 10, 11, 16, 17, 18, 19, 24, 25, 26, 27);
            quads[4 + k] = __builtin_shufflevector(pairs[k], pairs[4 + k], 4, 5, 6, 7, 12, 13, 14, 15, 20, 21, 22, 23, 28, 29, 30, 31);
            quads[8 + k] = __builtin_shufflevector(pairs[8 + k], pairs[12 + k], 0, 1, 2, 3, 8, 9, 10, 11, 16, 17, 18, 19, 24, 25, 26, 27);
            quads[12 + k] = __builtin_shufflevector(pairs[8 + k], pairs[12 + k], 4, 5, 6, 7, 12, 13, 14, 15, 20, 21, 22, 23, 28, 29, 30, 31);
        }
        for (size_t k = 0; k < 8; ++k)
        {
            rows[k] = __builtin_shufflevector(quads[k], quads[8 + k], 0, 1, 2, 3, 8, 9, 10, 11, 16, 17, 18, 19, 24, 25, 26, 27);
            rows[8 + k] = __builtin_shufflevector(quads[k], quads[8 + k], 4, 5, 6, 7, 12, 13, 14, 15, 20, 21, 22, 23, 28, 29, 30, 31);
        }
    }

    static void loadMessages(const UInt8 * const * inputs, const UInt32 * sizes, size_t offset, Vector (&m)[16])
    {
        Vector rows[16];
        for (size_t i = 0; i < count; ++i)
        {
            /// Through a local vector: loading into `rows[i]` directly keeps the loop rolled and the rows in memory.
            Vector block;
            loadBlock(inputs[i], sizes[i], offset, block);
            rows[i] = block;
        }
        transpose(rows);
        for (size_t j = 0; j < 16; ++j)
            m[j] = rows[j];
    }

    static void storeHashes(const Vector (&h)[8], UInt8 * const * outputs)
    {
        /// The other 8 rows are zeros; after the transposition the first 8 words of row i are the hash of lane i.
        Vector rows[16] = {};
        for (size_t j = 0; j < 8; ++j)
            rows[j] = h[j];
        transpose(rows);
        for (size_t i = 0; i < count; ++i)
            __builtin_memcpy(outputs[i], &rows[i], OUT_LEN);
    }
};

}
) // DECLARE_X86_64_V4_SPECIFIC_CODE
#endif

void ImplBLAKE3::executeStrings(const UInt8 * data, const IColumn::Offset * offsets, size_t rows, UInt8 * out)
{
#    if BLAKE3_MULTI_BUFFER
    if (rows >= min_rows_per_group)
    {
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            TargetSpecific::x86_64_v4::BLAKE3MultiBuffer::hashStrings<TargetSpecific::x86_64_v4::BLAKE3MultiBuffer::Lanes16>(data, offsets, rows, out);
            return;
        }
#        if defined(__AVX2__)
        TargetSpecific::Default::BLAKE3MultiBuffer::hashStrings<TargetSpecific::Default::BLAKE3MultiBuffer::Lanes8>(data, offsets, rows, out);
        return;
#        endif
    }
#    endif
    for (size_t i = 0; i < rows; ++i)
    {
        const auto begin = offsets[static_cast<ssize_t>(i) - 1];
        apply(reinterpret_cast<const char *>(data + begin), offsets[i] - begin, reinterpret_cast<unsigned char *>(out + i * length));
    }
}

void ImplBLAKE3::executeFixed(const UInt8 * data, size_t row_size, size_t rows, UInt8 * out)
{
#    if BLAKE3_MULTI_BUFFER
    if (rows >= min_rows_per_group)
    {
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            TargetSpecific::x86_64_v4::BLAKE3MultiBuffer::hashFixed<TargetSpecific::x86_64_v4::BLAKE3MultiBuffer::Lanes16>(data, row_size, rows, out);
            return;
        }
#        if defined(__AVX2__)
        TargetSpecific::Default::BLAKE3MultiBuffer::hashFixed<TargetSpecific::Default::BLAKE3MultiBuffer::Lanes8>(data, row_size, rows, out);
        return;
#        endif
    }
#    endif
    for (size_t i = 0; i < rows; ++i)
        apply(reinterpret_cast<const char *>(data + i * row_size), row_size, reinterpret_cast<unsigned char *>(out + i * length));
}

class FunctionBLAKE3 final : public IFunction
{
public:
    static constexpr auto name = "BLAKE3";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionBLAKE3>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    [[nodiscard]] String getSignatureString() const override { return "(String | FixedString | IPv6) -> FixedString(32)"; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// Disable default Variant implementation for compatibility.
    /// Hash values must remain stable, so we don't want the Variant adaptor to change hash computation.
    [[nodiscard]] bool useDefaultImplementationForVariant() const override { return false; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        auto col_to = ColumnFixedString::create(ImplBLAKE3::length);
        auto & chars_to = col_to->getChars();
        chars_to.resize(input_rows_count * ImplBLAKE3::length);

        if (const ColumnString * col_from = checkAndGetColumn<ColumnString>(arguments[0].column.get()))
        {
            typename ColumnString::CharsView data = col_from->getChars();
            typename ColumnString::OffsetsView offsets = col_from->getOffsets();
            ImplBLAKE3::executeStrings(data.data(), offsets.data(), input_rows_count, chars_to.data());
            return col_to;
        }

        if (const ColumnFixedString * col_from_fix = checkAndGetColumn<ColumnFixedString>(arguments[0].column.get()))
        {
            typename ColumnFixedString::CharsView data = col_from_fix->getChars();
            ImplBLAKE3::executeFixed(data.data(), col_from_fix->getN(), input_rows_count, chars_to.data());
            return col_to;
        }

        if (const ColumnIPv6 * col_from_ip = checkAndGetColumn<ColumnIPv6>(arguments[0].column.get()))
        {
            typename ColumnIPv6::ContainerView data = col_from_ip->getData();
            ImplBLAKE3::executeFixed(
                reinterpret_cast<const UInt8 *>(data.data()), sizeof(IPv6::UnderlyingType), input_rows_count, chars_to.data());
            return col_to;
        }

        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}", arguments[0].column->getName(), getName());
    }
};

REGISTER_FUNCTION(BLAKE3)
{
    FunctionDocumentation::Description description_BLAKE3  = R"(
Calculates BLAKE3 hash string and returns the resulting set of bytes as FixedString.
This cryptographic hash-function is integrated into ClickHouse with BLAKE3 Rust library.
The function is rather fast and shows approximately two times faster performance compared to SHA-2, while generating hashes of the same length as SHA-256.
It returns a BLAKE3 hash as a byte array with type FixedString(32).
    )";
    FunctionDocumentation::Syntax syntax_BLAKE3 = "BLAKE3(message)";
    FunctionDocumentation::Arguments arguments_BLAKE3 = {
        {"message", "The input string to hash.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_BLAKE3 = {
        "Returns the 32-byte BLAKE3 hash of the input string as a fixed-length string.", {"FixedString(32)"}
    };
    FunctionDocumentation::Examples example_BLAKE3 = {
    {
        "hash",
        R"(
SELECT hex(BLAKE3('ABC'))
        )",
        R"(
┌─hex(BLAKE3('ABC'))───────────────────────────────────────────────┐
│ D1717274597CF0289694F75D96D444B992A096F1AFD8E7BBFA6EBB1D360FEDFC │
└──────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_BLAKE3 = {22, 10};
    FunctionDocumentation::Category category_BLAKE3 = FunctionDocumentation::Category::Hash;
    FunctionDocumentation documentation_BLAKE3 = {description_BLAKE3, syntax_BLAKE3, arguments_BLAKE3, {}, returned_value_BLAKE3, example_BLAKE3, introduced_in_BLAKE3, category_BLAKE3};

    factory.registerFunction<FunctionBLAKE3>(documentation_BLAKE3);
}

}

#endif
