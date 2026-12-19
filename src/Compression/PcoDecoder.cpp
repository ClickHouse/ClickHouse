#include <Compression/Pco.h>

#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <base/defines.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <string_view>
#include <type_traits>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_DECOMPRESS;
}

namespace Pco
{

namespace
{

/// The numbers of a page are coded in batches of this size.
constexpr size_t BATCH_SIZE = 256;
/// The count of the tANS states that take turns in coding the bins of a latent variable.
constexpr size_t ANS_INTERLEAVING = 4;
constexpr UInt32 MAX_ANS_SIZE_LOG = 14;
constexpr UInt32 MAX_CONV1_ORDER = 32;
constexpr UInt32 MAX_CONV1_QUANTIZATION = 31;
constexpr UInt32 MAX_STANDALONE_VERSION = 3;
constexpr UInt8 MAX_FORMAT_VERSION_MAJOR = 4;

/// The stream is read in units: a batch of the bins of a latent variable, a batch of its offsets, a value of the metadata.
/// The position is checked once before a unit, and no unit reads more bytes than this:
/// the offsets of a batch are at most 256 values of 64 bits, plus the two words that the last of them is read with.
constexpr size_t MAX_UNIT_BYTES = BATCH_SIZE * 8 + 32;
/// What a batch of the bins takes, with the word that the last of them is read with.
constexpr size_t ANS_UNIT_BYTES = BATCH_SIZE * MAX_ANS_SIZE_LOG / 8 + 16;

[[noreturn]] void throwCorrupted(std::string_view reason)
{
    throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress PCO-encoded data: {}", reason);
}

[[noreturn]] void throwTruncated()
{
    throwCorrupted("the stream ends early");
}


/** Reads the stream, which is a sequence of bits: the bit number `i` of it is the bit `i % 8`, from the lowest one,
  * of the byte `i / 8`, and a value of several bits has its lowest bit first.
  *
  * The loops that decode a batch read whole words at the position without a check of every read.
  * It is safe because `prepare` is called before each of them: it makes a known count of bytes after the position readable,
  * and when the end of the stream is closer than that, it moves the reading to a copy of the end of the stream
  * that is followed by zeros. It also throws if the position is already after the end, so a damaged stream
  * cannot move the position away from the stream: it reads zeros, and it is found out at the next unit.
  */
class BitReader
{
public:
    BitReader(const char * source_, size_t size_)
        : source(reinterpret_cast<const UInt8 *>(source_))
        , size(size_)
        , readable(source)
        , limit(size_)
    {
    }

    /// The position, in bits from the beginning of the stream.
    size_t bit_pos = 0;

    /// Returns the address of the byte of the position, with at least `bytes` bytes readable from it.
    ALWAYS_INLINE const UInt8 * prepare(size_t bytes)
    {
        size_t byte_pos = bit_pos >> 3;
        if (unlikely(byte_pos + bytes > limit))
            switchToTail(byte_pos, bytes);
        return readable + (byte_pos - readable_pos);
    }

    /// Reads a value of `bits` bits, up to 64.
    template <typename T>
    ALWAYS_INLINE T read(UInt32 bits)
    {
        const UInt8 * pos = prepare(16);
        UInt32 shift = bit_pos & 7;
        UInt64 value = unalignedLoadLittleEndian<UInt64>(pos) >> shift;
        if (bits > 56)
            value |= unalignedLoadLittleEndian<UInt64>(pos + 7) << (56 - shift);
        if (bits < 64)
            value &= (1ULL << bits) - 1;
        bit_pos += bits;
        return static_cast<T>(value);
    }

    UInt8 readAlignedByte()
    {
        chassert(bit_pos % 8 == 0);
        size_t byte_pos = bit_pos >> 3;
        if (byte_pos >= size)
            throwTruncated();
        bit_pos += 8;
        return source[byte_pos];
    }

    /// Copies whole bytes of the stream; the position must be at a byte, and the bytes must be there.
    void readAlignedBytes(void * to, size_t bytes)
    {
        chassert(bit_pos % 8 == 0 && bytes <= remainingBits() / 8);
        if (bytes)
            memcpy(to, source + (bit_pos >> 3), bytes);
        bit_pos += bytes * 8;
    }

    /// Every section of the stream ends at a byte: the rest of the bits of the last byte are zeros.
    void drainEmptyByte(std::string_view what)
    {
        if (bit_pos > size * 8)
            throwTruncated();
        UInt32 shift = bit_pos & 7;
        if (shift)
        {
            if (source[bit_pos >> 3] >> shift)
                throwCorrupted(what);
            bit_pos += 8 - shift;
        }
    }

    [[nodiscard]] size_t remainingBits() const
    {
        return bit_pos > size * 8 ? 0 : size * 8 - bit_pos;
    }

    [[nodiscard]] UInt8 peekAlignedByte() const
    {
        chassert(bit_pos % 8 == 0);
        size_t byte_pos = bit_pos >> 3;
        if (byte_pos >= size)
            throwTruncated();
        return source[byte_pos];
    }

private:
    const UInt8 * const source;
    const size_t size;

    /// The bytes from `readable_pos` to `limit` of the stream are at `readable`.
    /// It is the stream itself, and then, once, the copy of its end.
    const UInt8 * readable;
    size_t readable_pos = 0;
    size_t limit;
    bool in_tail = false;
    UInt8 tail[2 * MAX_UNIT_BYTES] = {};

    NO_INLINE void switchToTail(size_t byte_pos, size_t bytes)
    {
        if (byte_pos > size)
            throwTruncated();

        /// Otherwise the unit fits: the position is inside of the stream, and the copy has `MAX_UNIT_BYTES` of zeros after it.
        chassert(!in_tail && bytes <= MAX_UNIT_BYTES);
        if (in_tail || bytes > MAX_UNIT_BYTES)
            throwCorrupted("the stream cannot be read");

        size_t tail_size = std::min(size, MAX_UNIT_BYTES);
        readable_pos = size - tail_size;
        if (tail_size)
            memcpy(tail, source + readable_pos, tail_size);
        memset(tail + tail_size, 0, MAX_UNIT_BYTES);
        readable = tail;
        limit = size + MAX_UNIT_BYTES;
        in_tail = true;
    }
};


/// The latents are unsigned numbers of 8, 16, 32 or 64 bits.
template <typename L>
constexpr UInt32 BITS = sizeof(L) * 8;

/// The middle of the range of a latent. Adding it (which is the same as flipping the highest bit)
/// maps the signed order to the unsigned one and back.
/// (The outer cast is redundant only for the types that are not promoted to `int`.)
template <typename L>
constexpr L MID = static_cast<L>(static_cast<L>(1) << (BITS<L> - 1)); /// NOLINT(readability-redundant-casting)

/// The type to do arithmetic on latents in: the narrow types would be promoted to `int`, where an overflow is undefined.
template <typename L>
using Wide = std::conditional_t<sizeof(L) < 4, UInt32, L>;

enum class NumberKind : UInt8
{
    Unsigned,
    Signed,
    Float,
};

/// The count of the bits of the significand that are stored in a floating point number of the size of `L`.
/// There are no floating point numbers of one byte: the value for it only lets the code compile.
template <typename L>
constexpr UInt32 FLOAT_PRECISION_BITS = sizeof(L) == 8 ? 52 : (sizeof(L) == 4 ? 23 : (sizeof(L) == 2 ? 10 : 3));

/// A latent that keeps the order of the numbers of a floating point type is: the bits with the sign bit set for a positive
/// number, and all the bits inverted for a negative one. These two convert it from and to the bits of the number.
template <typename L>
ALWAYS_INLINE L floatBitsFromOrdered(L latent)
{
    /// All ones if the highest bit is set.
    L sign_fill = static_cast<L>(static_cast<std::make_signed_t<L>>(latent) >> (BITS<L> - 1));
    return static_cast<L>(latent ^ (MID<L> | static_cast<L>(~sign_fill)));
}

template <typename L>
ALWAYS_INLINE L floatBitsToOrdered(L bits)
{
    L sign_fill = static_cast<L>(static_cast<std::make_signed_t<L>>(bits) >> (BITS<L> - 1));
    return static_cast<L>(bits ^ (MID<L> | sign_fill));
}

/// The bits of the number that the latent `latent` stands for.
template <typename L>
ALWAYS_INLINE L numberFromOrdered(L latent, NumberKind kind)
{
    switch (kind)
    {
        case NumberKind::Unsigned: return latent;
        case NumberKind::Signed: return static_cast<L>(latent ^ MID<L>);
        case NumberKind::Float: return floatBitsFromOrdered(latent);
    }
    UNREACHABLE();
}

/// Half precision numbers are multiplied as single precision ones: the product of two of them is exact there,
/// so it is rounded once, the same as the multiplication of half precision numbers is.
Float32 halfToFloat(UInt16 half)
{
    UInt32 sign = static_cast<UInt32>(half & 0x8000) << 16;
    UInt32 exponent = (half >> 10) & 0x1F;
    UInt32 mantissa = half & 0x3FF;

    UInt32 bits = 0;
    if (exponent == 0)
        /// Zero or a subnormal number: `mantissa` of the units of 2^-24.
        bits = std::bit_cast<UInt32>(static_cast<Float32>(mantissa) * 0x1p-24f);
    else if (exponent == 0x1F)
        bits = 0x7F800000 | (mantissa << 13);
    else
        bits = ((exponent + 112) << 23) | (mantissa << 13);

    return std::bit_cast<Float32>(sign | bits);
}

/// Rounds to the nearest, ties to even.
UInt16 floatToHalf(Float32 value)
{
    UInt32 bits = std::bit_cast<UInt32>(value);
    UInt32 sign = (bits >> 16) & 0x8000;
    UInt32 magnitude = bits & 0x7FFFFFFF;

    if (magnitude >= 0x7F800000)
    {
        /// An infinity, or a NaN, which stays a NaN.
        UInt32 payload = magnitude > 0x7F800000 ? (0x200 | ((magnitude >> 13) & 0x3FF)) : 0;
        return static_cast<UInt16>(sign | 0x7C00 | payload);
    }

    Int32 exponent = static_cast<Int32>(magnitude >> 23) - 127;
    UInt32 mantissa = magnitude & 0x7FFFFF;

    if (exponent > 15)
        return static_cast<UInt16>(sign | 0x7C00);

    UInt32 half = 0;
    UInt32 remainder = 0;
    UInt32 halfway = 0;
    if (exponent >= -14)
    {
        half = (static_cast<UInt32>(exponent + 15) << 10) | (mantissa >> 13);
        remainder = mantissa & 0x1FFF;
        halfway = 0x1000;
    }
    else if (exponent >= -25)
    {
        /// A subnormal result: the significand with its leading one, in the units of 2^-24.
        UInt32 significand = mantissa | 0x800000;
        UInt32 shift = static_cast<UInt32>(-(exponent + 1));
        half = significand >> shift;
        remainder = significand & ((1U << shift) - 1);
        halfway = 1U << (shift - 1);
    }
    else
        return static_cast<UInt16>(sign);

    /// A carry out of the significand goes into the exponent, up to the infinity, as it should.
    if (remainder > halfway || (remainder == halfway && (half & 1)))
        ++half;
    return static_cast<UInt16>(sign | half);
}


enum class Mode : UInt8
{
    /// The number is the only latent variable.
    Classic = 0,
    /// The number is `primary * base + secondary`.
    IntMult = 1,
    /// The floating point number is a whole count of `base`, and `secondary` adjusts the bits of the product.
    FloatMult = 2,
    /// The lowest `k` bits of a floating point number are the secondary latent variable.
    FloatQuant = 3,
    /// The primary latent variable is an index into the dictionary of the numbers.
    Dict = 4,
};

enum class DeltaKind : UInt8
{
    None,
    /// The latents are the differences of the consecutive values, taken `order` times.
    Consecutive,
    /// A latent is the difference with one of the previous values: how far back is told by one more latent variable.
    Lookback,
    /// A latent is the difference with a linear combination of the `order` previous values.
    Conv1,
};

struct DeltaEncoding
{
    DeltaKind kind = DeltaKind::None;
    /// Whether the secondary latent variable is delta encoded as well; the primary one always is.
    bool secondary_uses_delta = false;
    UInt32 order = 0;
    UInt32 window_size_log = 0;
    UInt32 state_size_log = 0;
    UInt32 quantization = 0;
    Int64 bias = 0;
    Int64 weights[MAX_CONV1_ORDER] = {};

    /// The count of the first values of a page that are written as they are, before the latents.
    [[nodiscard]] size_t stateSize() const
    {
        switch (kind)
        {
            case DeltaKind::None: return 0;
            case DeltaKind::Consecutive: return order;
            case DeltaKind::Lookback: return static_cast<size_t>(1) << state_size_log;
            case DeltaKind::Conv1: return order;
        }
        UNREACHABLE();
    }
};

DeltaEncoding readDeltaEncoding(BitReader & reader, UInt8 format_version_major)
{
    DeltaEncoding res;

    if (format_version_major < 3)
    {
        /// Before the version 3 there was only the order of the consecutive differences.
        res.order = reader.read<UInt32>(3);
        if (res.order)
            res.kind = DeltaKind::Consecutive;
        return res;
    }

    UInt32 variant = reader.read<UInt32>(4);
    switch (variant)
    {
        case 0:
            break;
        case 1:
            res.kind = DeltaKind::Consecutive;
            res.order = reader.read<UInt32>(3);
            if (res.order == 0)
                throwCorrupted("the order of the consecutive delta encoding is zero");
            res.secondary_uses_delta = reader.read<UInt32>(1);
            break;
        case 2:
            res.kind = DeltaKind::Lookback;
            res.window_size_log = 1 + reader.read<UInt32>(5);
            res.state_size_log = reader.read<UInt32>(4);
            if (res.state_size_log > res.window_size_log)
                throwCorrupted("the state of the lookback delta encoding is larger than its window");
            res.secondary_uses_delta = reader.read<UInt32>(1);
            break;
        case 3:
            res.kind = DeltaKind::Conv1;
            res.quantization = reader.read<UInt32>(5);
            /// The bias and the weights are signed numbers, written as the latents that keep their order.
            res.bias = static_cast<Int64>(reader.read<UInt64>(64) ^ MID<UInt64>);
            res.order = 1 + reader.read<UInt32>(5);
            for (size_t i = 0; i < res.order; ++i)
                res.weights[i] = static_cast<Int32>(reader.read<UInt32>(32) ^ MID<UInt32>);
            break;
        default:
            throwCorrupted("unknown delta encoding");
    }
    return res;
}


/// A state of the tANS decoder: the bin that it stands for, and how to get to the next state.
/// It is packed into a word, for the decoder to get it with one load, and the fields are placed
/// for the decoder to use them with the least of the instructions:
/// - the lowest 6 bits: the count of the bits of the stream to read, which is at most 14
///   (a shift takes its count from the lowest 6 bits of a register, so the word is the count as it is);
/// - the next 19 bits: where the next state is before those bits of the stream are added, as the offset in bytes in the table;
/// - the highest 7 bits of the lower half: the count of the bits of the offset inside of the bin;
/// - the lower bound of the bin: the upper half of the word, or one more word for the latents of 64 bits.
constexpr UInt32 NODE_BITS_TO_READ_MASK = 63;
constexpr UInt32 NODE_NEXT_SHIFT = 6;
constexpr UInt32 NODE_NEXT_MASK = (1U << 19) - 1;
constexpr UInt32 NODE_OFFSET_BITS_SHIFT = 25;

constexpr UInt32 packNode(UInt32 bits_to_read, UInt32 next, UInt32 offset_bits)
{
    return bits_to_read | (next << NODE_NEXT_SHIFT) | (offset_bits << NODE_OFFSET_BITS_SHIFT);
}

template <typename L, bool wide = sizeof(L) == 8>
struct Node
{
    UInt64 word;

    Node() = default;
    Node(UInt32 packed, L lower_) : word(packed | (static_cast<UInt64>(lower_) << 32)) {}
    [[nodiscard]] ALWAYS_INLINE L lower() const { return static_cast<L>(word >> 32); }
};

template <typename L>
struct Node<L, true>
{
    UInt64 word;
    UInt64 lower_bound;

    Node() = default;
    Node(UInt32 packed, L lower_) : word(packed), lower_bound(lower_) {}
    [[nodiscard]] ALWAYS_INLINE L lower() const { return lower_bound; }
};

template <typename L>
struct Bin
{
    L lower;
    /// The weight of the bin: the count of its states. While the table is built, it counts them further.
    UInt32 next_x;
    UInt32 offset_bits;
};

/// A latent variable of a chunk: a sequence of unsigned numbers, one for a number of the chunk,
/// each written as a bin (coded with tANS) and an offset from the lower bound of the bin.
template <typename L>
struct LatentVar
{
    /// What the chunk tells.
    UInt32 size_log = 0;
    UInt32 num_bins = 0;
    UInt32 max_offset_bits = 0;
    /// The lower bound of the bin if it is the only one, zero if there is none. The table is not built for them.
    L only_lower = 0;
    /// Whether at least a half of the latents are expected to have no offset: the weights of the bins are their frequencies.
    bool sparse_offsets = false;
    PODArray<Bin<L>> bins;
    PODArray<Node<L>> nodes;
    DeltaKind delta_kind = DeltaKind::None;
    size_t state_size = 0;

    /// What the page tells, and where the decoding of the page is.
    /// The states of the tANS decoder, as the offsets in bytes in `nodes`.
    size_t states[ANS_INTERLEAVING] = {};
    /// The moments of the consecutive differences; the last values for `Conv1`; the window of the lookbacks.
    PODArray<L> delta_state;
    size_t window_size = 0;
    size_t window_pos = 0;

    /// The current batch.
    alignas(64) L latents[BATCH_SIZE] = {};
};

/// Reads the bins of a latent variable and builds the table of the tANS decoder.
/// The latents of a delta encoded variable are differences around the middle of the range,
/// and `centered` adds the middle to the lower bounds, so that they are decoded as the plain differences.
template <typename L>
void readBins(BitReader & reader, LatentVar<L> & var, bool centered)
{
    UInt32 size_log = reader.read<UInt32>(4);
    UInt32 num_bins = reader.read<UInt32>(15);

    if (size_log > MAX_ANS_SIZE_LOG)
        throwCorrupted("the tANS table is too large");
    UInt32 table_size = 1U << size_log;
    if (table_size < num_bins)
        throwCorrupted("the tANS table is smaller than the count of the bins");
    if (num_bins <= 1 && size_log > 0)
        throwCorrupted("the tANS table is larger than the only bin");

    UInt32 offset_bits_bits = std::bit_width(BITS<L>);
    if (static_cast<size_t>(num_bins) * (size_log + BITS<L> + offset_bits_bits) > reader.remainingBits())
        throwTruncated();

    const L center = centered ? MID<L> : static_cast<L>(0);

    var.size_log = size_log;
    var.num_bins = num_bins;
    var.max_offset_bits = 0;
    var.only_lower = center;
    var.sparse_offsets = false;

    if (num_bins == 0)
        return;

    if (num_bins == 1)
    {
        var.only_lower = static_cast<L>(reader.read<L>(BITS<L>) + center);
        var.max_offset_bits = reader.read<UInt32>(offset_bits_bits);
        if (var.max_offset_bits > BITS<L>)
            throwCorrupted("the offset of a bin is wider than the latent");
        return;
    }

    var.bins.resize(num_bins);
    var.nodes.resize(table_size);
    Bin<L> * bins = var.bins.data();
    Node<L> * nodes = var.nodes.data();

    /// The states of a bin are spread over the table with a stride that is odd and near 3/5 of the size of the table.
    /// The first pass writes the number of the bin in place of the state.
    UInt32 stride = 3 * table_size / 5;
    if (stride % 2 == 0)
        ++stride;
    UInt32 mask = table_size - 1;
    UInt32 step = 0;
    UInt32 max_offset_bits = 0;
    UInt32 weight_without_offset = 0;

    for (UInt32 bin = 0; bin < num_bins; ++bin)
    {
        UInt32 weight = reader.read<UInt32>(size_log) + 1;
        L lower = reader.read<L>(BITS<L>);
        UInt32 offset_bits = reader.read<UInt32>(offset_bits_bits);

        if (offset_bits > BITS<L>)
            throwCorrupted("the offset of a bin is wider than the latent");
        if (weight > table_size - step)
            throwCorrupted("the weights of the bins do not sum to the size of the tANS table");

        bins[bin] = {static_cast<L>(lower + center), weight, offset_bits};
        max_offset_bits = std::max(max_offset_bits, offset_bits);
        if (offset_bits == 0)
            weight_without_offset += weight;

        for (UInt32 end = step + weight; step < end; ++step)
            nodes[(stride * step) & mask].word = bin;
    }

    if (step != table_size)
        throwCorrupted("the weights of the bins do not sum to the size of the tANS table");

    var.max_offset_bits = max_offset_bits;
    var.sparse_offsets = weight_without_offset * 2 >= table_size;

    /// The state number `x - weight`, of the `weight` states of a bin, in the order of the table, is decoded from
    /// the state `x` of the encoder, which is in [weight, 2 * weight): it reads as many bits as needed
    /// to get back to [table_size, 2 * table_size).
    for (UInt32 state = 0; state < table_size; ++state)
    {
        Bin<L> & bin = bins[nodes[state].word];
        UInt32 x = bin.next_x;
        ++bin.next_x;
        UInt32 bits_to_read = std::countl_zero(x) - std::countl_zero(table_size);
        UInt32 next_state = (x << bits_to_read) - table_size;
        nodes[state] = Node<L>(packNode(bits_to_read, next_state * sizeof(Node<L>), bin.offset_bits), bin.lower);
    }
}

/// Reads what a page tells about a latent variable: the first values, which the delta encoding starts from,
/// and the states of the tANS decoder. `num_coded` is the count of the latents of the variable in the page.
template <typename L>
void readPageMeta(BitReader & reader, LatentVar<L> & var, const DeltaEncoding & delta, size_t num_coded)
{
    size_t state_size = var.delta_kind == DeltaKind::None ? 0 : delta.stateSize();
    var.state_size = state_size;

    if (state_size * BITS<L> > reader.remainingBits())
        throwTruncated();

    switch (var.delta_kind)
    {
        case DeltaKind::None:
            break;
        case DeltaKind::Consecutive:
        case DeltaKind::Conv1:
        {
            var.delta_state.resize(state_size);
            for (size_t i = 0; i < state_size; ++i)
                var.delta_state[i] = reader.read<L>(BITS<L>);
            break;
        }
        case DeltaKind::Lookback:
        {
            /// The window is the last `window_size` values, and it starts with zeros and then the values of the state.
            /// A lookback is at most the size of the window, and the page has no more than `state_size + num_coded`
            /// values, so a window that is larger than that plus one zero is not needed: a lookback that is farther
            /// than this size is before all the values, where the zeros are, and it is taken as this size.
            /// It bounds the memory by the count of the numbers.
            UInt64 window_size = 1ULL << delta.window_size_log;
            var.window_size = std::min<UInt64>(window_size, 1 + state_size + num_coded);
            var.delta_state.assign(2 * std::max(var.window_size, BATCH_SIZE), static_cast<L>(0));
            for (size_t i = 0; i < state_size; ++i)
                var.delta_state[var.window_size - state_size + i] = reader.read<L>(BITS<L>);
            var.window_pos = var.window_size;
            break;
        }
    }

    for (auto & state : var.states)
        state = reader.read<UInt32>(var.size_log) * sizeof(Node<L>);
}


/// How the offsets of the latents of a batch are listed for the pass that reads them.
enum class Offsets : UInt8
{
    /// The bins have no offsets.
    None,
    /// An entry for every latent.
    Dense,
    /// An entry for a latent with an offset that is not empty: for the variables where most of the offsets are empty.
    Sparse,
};

/// An entry of the list: where the offset is, in bits from the first offset of the batch; the number of the latent
/// in the batch (only in the sparse list); the count of the bits of the offset, at the same place as in a state.
constexpr UInt32 ENTRY_POSITION_MASK = 0xFFFF;
constexpr UInt32 ENTRY_INDEX_SHIFT = 16;
constexpr UInt32 ENTRY_INDEX_MASK = 0xFF;
constexpr UInt32 ENTRY_BITS_SHIFT = NODE_OFFSET_BITS_SHIFT;

/// Decodes the bins of `count` latents: puts the lower bounds of the bins to `latents`, and lists the offsets.
/// Returns the count of the entries of the list, and the count of the bits of all the offsets in `total_offset_bits`.
///
/// The latent number `i` is coded by the state number `i % 4`. The four states read from one word, which is enough,
/// because a state reads at most 14 bits, and the position inside of a byte is at most 7. The states do not depend
/// on each other, so the processor runs the four chains of "load the state, take the bits, find the next state" at once.
template <typename L, Offsets offsets>
ALWAYS_INLINE size_t decodeBins(BitReader & reader, LatentVar<L> & var, size_t count, UInt32 * __restrict entries, UInt32 & total_offset_bits)
{
    const char * __restrict table = reinterpret_cast<const char *>(var.nodes.data());
    L * __restrict latents = var.latents;

    const UInt8 * begin = reader.prepare(ANS_UNIT_BYTES);
    const UInt8 * pos = begin;
    UInt64 shift = reader.bit_pos & 7;
    UInt32 position = 0;
    size_t num_entries = 0;

    size_t state_0 = var.states[0];
    size_t state_1 = var.states[1];
    size_t state_2 = var.states[2];
    size_t state_3 = var.states[3];

    auto step = [&](size_t & state, UInt64 word, size_t i) ALWAYS_INLINE
    {
        const Node<L> & node = *reinterpret_cast<const Node<L> *>(table + state);
        const UInt64 packed = node.word;
        latents[i] = node.lower();

        const UInt64 bits_to_read = packed & NODE_BITS_TO_READ_MASK;
        const UInt64 value = (word >> shift) & ~(~0ULL << bits_to_read);
        shift += bits_to_read;
        state = ((packed >> NODE_NEXT_SHIFT) & NODE_NEXT_MASK) + value * sizeof(Node<L>);

        if constexpr (offsets != Offsets::None)
        {
            const UInt32 packed_low = static_cast<UInt32>(packed);
            const UInt32 offset_bits_field = packed_low & (~0U << NODE_OFFSET_BITS_SHIFT);
            if constexpr (offsets == Offsets::Dense)
            {
                entries[i] = position | offset_bits_field;
            }
            else
            {
                /// The entry is written in any case, and it stays in the list if the offset is not empty.
                entries[num_entries] = position | offset_bits_field | static_cast<UInt32>(i << ENTRY_INDEX_SHIFT);
                num_entries += offset_bits_field != 0;
            }
            position += packed_low >> NODE_OFFSET_BITS_SHIFT;
        }
    };

    size_t i = 0;
    for (; i + ANS_INTERLEAVING <= count; i += ANS_INTERLEAVING)
    {
        pos += shift >> 3;
        shift &= 7;
        UInt64 word = unalignedLoadLittleEndian<UInt64>(pos);
        step(state_0, word, i);
        step(state_1, word, i + 1);
        step(state_2, word, i + 2);
        step(state_3, word, i + 3);
    }

    if (i < count)
    {
        pos += shift >> 3;
        shift &= 7;
        UInt64 word = unalignedLoadLittleEndian<UInt64>(pos);
        step(state_0, word, i);
        if (i + 1 < count)
            step(state_1, word, i + 1);
        if (i + 2 < count)
            step(state_2, word, i + 2);
    }

    var.states[0] = state_0;
    var.states[1] = state_1;
    var.states[2] = state_2;
    var.states[3] = state_3;
    reader.bit_pos = (reader.bit_pos & ~static_cast<size_t>(7)) + (pos - begin) * 8 + shift;

    total_offset_bits = position;
    return offsets == Offsets::Dense ? count : num_entries;
}

/// Adds the offsets to the lower bounds of the bins, by the list of them. The iterations do not depend on each other.
/// `Word` is what is read at once: an offset of up to 25 bits fits into 32 bits at any position inside of a byte,
/// and of up to 57 bits into 64 bits.
template <typename L, typename Word, bool sparse>
NO_INLINE void addOffsets(const UInt8 * __restrict pos, UInt32 shift, const UInt32 * __restrict entries, size_t num_entries, L * __restrict latents)
{
    for (size_t i = 0; i < num_entries; ++i)
    {
        const UInt32 entry = entries[i];
        const UInt32 bit = shift + (entry & ENTRY_POSITION_MASK);
        const Word word = unalignedLoadLittleEndian<Word>(pos + (bit >> 3));
        const Word offset = (word >> (bit & 7)) & ~(~static_cast<Word>(0) << (entry >> ENTRY_BITS_SHIFT));
        const size_t index = sparse ? (entry >> ENTRY_INDEX_SHIFT) & ENTRY_INDEX_MASK : i;
        latents[index] = static_cast<L>(latents[index] + static_cast<L>(offset));
    }
}

/// The same for a dense list of the offsets of up to 25 bits, in two loops for the compiler to vectorize them:
/// the first one only collects the words (it is a gather, where the instruction set has it, and plain loads otherwise),
/// and the second one is arithmetic on the arrays.
template <typename L>
NO_INLINE void addNarrowOffsets(const UInt8 * __restrict pos, UInt32 shift, const UInt32 * __restrict entries, size_t num_entries, L * __restrict latents)
{
    alignas(64) UInt32 words[BATCH_SIZE];
    for (size_t i = 0; i < num_entries; ++i)
    {
        const UInt32 bit = shift + (entries[i] & ENTRY_POSITION_MASK);
        words[i] = unalignedLoadLittleEndian<UInt32>(pos + (bit >> 3));
    }

    for (size_t i = 0; i < num_entries; ++i)
    {
        const UInt32 entry = entries[i];
        const UInt32 bit = shift + (entry & ENTRY_POSITION_MASK);
        const UInt32 offset = (words[i] >> (bit & 7)) & ~(~0U << (entry >> ENTRY_BITS_SHIFT));
        latents[i] = static_cast<L>(latents[i] + static_cast<L>(offset));
    }
}

/// The same for the offsets of up to 64 bits: of two words, the second one is 7 bytes after the first one.
template <bool sparse>
NO_INLINE void addWideOffsets(const UInt8 * __restrict pos, UInt32 shift, const UInt32 * __restrict entries, size_t num_entries, UInt64 * __restrict latents)
{
    for (size_t i = 0; i < num_entries; ++i)
    {
        const UInt32 entry = entries[i];
        const UInt32 bit = shift + (entry & ENTRY_POSITION_MASK);
        const UInt8 * from = pos + (bit >> 3);
        const UInt32 bit_in_byte = bit & 7;
        const UInt32 bits = entry >> ENTRY_BITS_SHIFT;
        UInt64 offset = (unalignedLoadLittleEndian<UInt64>(from) >> bit_in_byte) | (unalignedLoadLittleEndian<UInt64>(from + 7) << (56 - bit_in_byte));
        if (bits < 64)
            offset &= ~(~0ULL << bits);
        const size_t index = sparse ? (entry >> ENTRY_INDEX_SHIFT) & ENTRY_INDEX_MASK : i;
        latents[index] += offset;
    }
}

/// Reads `count` values of `bits` bits each, `fields` of them from one word of 64 bits: the word is read from a byte,
/// so that at least 57 bits of it are after the position, and `fields * bits` is at most that.
template <typename L, size_t fields>
ALWAYS_INLINE void readFields(const UInt8 * __restrict pos, size_t bit, UInt32 bits, L lower, L * __restrict latents, size_t count)
{
    const UInt64 mask = (1ULL << bits) - 1;
    size_t i = 0;
    for (; i + fields <= count; i += fields)
    {
        const UInt64 word = unalignedLoadLittleEndian<UInt64>(pos + (bit >> 3)) >> (bit & 7);
        for (size_t j = 0; j < fields; ++j)
            latents[i + j] = static_cast<L>(lower + static_cast<L>((word >> (j * bits)) & mask));
        bit += fields * bits;
    }
    for (; i < count; ++i)
    {
        const UInt64 word = unalignedLoadLittleEndian<UInt64>(pos + (bit >> 3)) >> (bit & 7);
        latents[i] = static_cast<L>(lower + static_cast<L>(word & mask));
        bit += bits;
    }
}

/// Reads `count` values that are whole unsigned numbers of the type `T` at a byte.
template <typename L, typename T>
ALWAYS_INLINE void readWhole(const UInt8 * __restrict pos, L lower, L * __restrict latents, size_t count)
{
    for (size_t i = 0; i < count; ++i)
        latents[i] = static_cast<L>(lower + unalignedLoadLittleEndian<T>(pos + i * sizeof(T)));
}

/// The only bin: every latent is the lower bound of the bin plus an offset of the same width.
/// The positions of the offsets are known without decoding anything, so the iterations do not depend on each other.
template <typename L>
NO_INLINE void readFixedWidth(BitReader & reader, LatentVar<L> & var, size_t count)
{
    const UInt32 bits = var.max_offset_bits;
    const L lower = var.only_lower;
    L * __restrict latents = var.latents;

    const UInt8 * __restrict pos = reader.prepare((7 + count * bits) / 8 + 16);
    const UInt32 shift = reader.bit_pos & 7;

    if (shift == 0 && bits == 64 && sizeof(L) == 8)
        readWhole<L, UInt64>(pos, lower, latents, count);
    else if (shift == 0 && bits == 32 && sizeof(L) >= 4)
        readWhole<L, UInt32>(pos, lower, latents, count);
    else if (shift == 0 && bits == 16 && sizeof(L) >= 2)
        readWhole<L, UInt16>(pos, lower, latents, count);
    else if (shift == 0 && bits == 8)
        readWhole<L, UInt8>(pos, lower, latents, count);
    else if (bits <= 7)
        readFields<L, 8>(pos, shift, bits, lower, latents, count);
    else if (bits <= 14)
        readFields<L, 4>(pos, shift, bits, lower, latents, count);
    else if (bits <= 19)
        readFields<L, 3>(pos, shift, bits, lower, latents, count);
    else if (bits <= 28)
        readFields<L, 2>(pos, shift, bits, lower, latents, count);
    else if (bits <= 57)
        readFields<L, 1>(pos, shift, bits, lower, latents, count);
    else
    {
        const UInt64 mask = bits < 64 ? (1ULL << bits) - 1 : ~0ULL;
        for (size_t i = 0; i < count; ++i)
        {
            size_t bit = shift + i * bits;
            const UInt8 * from = pos + (bit >> 3);
            UInt32 bit_in_byte = bit & 7;
            UInt64 offset = (unalignedLoadLittleEndian<UInt64>(from) >> bit_in_byte) | (unalignedLoadLittleEndian<UInt64>(from + 7) << (56 - bit_in_byte));
            latents[i] = static_cast<L>(lower + static_cast<L>(offset & mask));
        }
    }

    reader.bit_pos += count * bits;
}

/// Decodes `count` latents of the variable, as they are written, to `var.latents`.
template <typename L>
void readLatents(BitReader & reader, LatentVar<L> & var, size_t count)
{
    if (count == 0)
        return;

    if (var.num_bins <= 1)
    {
        if (var.max_offset_bits == 0)
            std::fill_n(var.latents, count, var.only_lower);
        else
            readFixedWidth(reader, var, count);
        return;
    }

    UInt32 total_bits = 0;
    if (var.max_offset_bits == 0)
    {
        decodeBins<L, Offsets::None>(reader, var, count, nullptr, total_bits);
        return;
    }

    alignas(64) UInt32 entries[BATCH_SIZE];
    const bool sparse = var.sparse_offsets;
    const size_t num_entries = sparse
        ? decodeBins<L, Offsets::Sparse>(reader, var, count, entries, total_bits)
        : decodeBins<L, Offsets::Dense>(reader, var, count, entries, total_bits);

    if (total_bits == 0)
        return;

    const UInt8 * pos = reader.prepare((7 + total_bits) / 8 + 16);
    const UInt32 shift = reader.bit_pos & 7;

    if (var.max_offset_bits <= 25)
    {
        if (sparse)
            addOffsets<L, UInt32, true>(pos, shift, entries, num_entries, var.latents);
        else
            addNarrowOffsets<L>(pos, shift, entries, num_entries, var.latents);
    }
    else if (var.max_offset_bits <= 57)
    {
        if (sparse)
            addOffsets<L, UInt64, true>(pos, shift, entries, num_entries, var.latents);
        else
            addOffsets<L, UInt64, false>(pos, shift, entries, num_entries, var.latents);
    }
    else
    {
        if constexpr (sizeof(L) == 8)
        {
            if (sparse)
                addWideOffsets<true>(pos, shift, entries, num_entries, var.latents);
            else
                addWideOffsets<false>(pos, shift, entries, num_entries, var.latents);
        }
    }

    reader.bit_pos += total_bits;
}


/// The differences are already around zero (see `readBins`). A pass turns the differences into the values:
/// a value is the sum of the first one, which is in the state, and of the differences before it.
template <typename L>
void decodeConsecutive(LatentVar<L> & var, size_t count)
{
    L * __restrict latents = var.latents;
    for (size_t order = var.state_size; order > 0;)
    {
        --order;
        L moment = var.delta_state[order];
        for (size_t i = 0; i < count; ++i)
        {
            L difference = latents[i];
            latents[i] = moment;
            moment = static_cast<L>(moment + difference);
        }
        var.delta_state[order] = moment;
    }
}

/// `num_coded` values are computed and appended to the window, and the batch is `count` values of the window
/// that are `state_size` before: the page starts with the values of the state.
template <typename L>
void decodeLookback(LatentVar<L> & var, const DeltaEncoding & delta, const UInt32 * lookbacks, size_t num_coded, size_t count)
{
    L * __restrict window = var.delta_state.data();
    L * __restrict latents = var.latents;
    const size_t window_size = var.window_size;
    /// A window of 2^32 does not fit, and no lookback is in it: the reference implementation does the same.
    const UInt32 max_lookback = static_cast<UInt32>(1ULL << delta.window_size_log);

    size_t pos = var.window_pos;
    if (pos + count > var.delta_state.size())
    {
        memmove(window, window + pos - window_size, window_size * sizeof(L));
        pos = window_size;
    }

    bool out_of_window = false;
    for (size_t i = 0; i < num_coded; ++i)
    {
        size_t lookback = lookbacks[i];
        out_of_window |= lookback > max_lookback;
        lookback = std::min(lookback, window_size);
        window[pos + i] = static_cast<L>(latents[i] + window[pos + i - lookback]);
    }

    if (out_of_window)
        throwCorrupted("a lookback of the delta encoding is larger than the window");

    memcpy(latents, window + pos - var.state_size, count * sizeof(L));
    var.window_pos = pos + count;
}

/// A value is the difference plus the prediction: a linear combination of the previous `order` values,
/// computed in signed integers of the doubled width, where it does not overflow (it is checked for the chunk).
template <typename L>
void decodeConv1(LatentVar<L> & var, const DeltaEncoding & delta, size_t count)
{
    using Conv = std::conditional_t<sizeof(L) == 1, Int16, std::conditional_t<sizeof(L) == 2, Int32, Int64>>;

    const size_t order = delta.order;
    L values[MAX_CONV1_ORDER + BATCH_SIZE];
    memcpy(values, var.delta_state.data(), order * sizeof(L));
    memcpy(values + order, var.latents, count * sizeof(L));

    for (size_t i = order; i < order + count; ++i)
    {
        UInt64 sum = static_cast<UInt64>(delta.bias);
        for (size_t j = 0; j < order; ++j)
            sum += static_cast<UInt64>(delta.weights[j]) * values[i - order + j];

        Conv prediction = std::max<Conv>(static_cast<Conv>(sum), 0);
        values[i] = static_cast<L>(values[i] + static_cast<L>(prediction >> delta.quantization));
    }

    /// The batch is behind by the values of the state, the same as with the other delta encodings.
    memcpy(var.latents, values, count * sizeof(L));
    memcpy(var.delta_state.data(), values + count, order * sizeof(L));
}

/// Decodes the next batch of the page, of which `remaining` values are left, to `var.latents`.
template <typename L>
void readBatch(BitReader & reader, LatentVar<L> & var, const DeltaEncoding & delta, const UInt32 * lookbacks, size_t remaining)
{
    size_t count = std::min(remaining, BATCH_SIZE);
    /// The page has `state_size` latents less than values: the state holds that many values.
    size_t num_coded = std::min(remaining - std::min(remaining, var.state_size), BATCH_SIZE);

    readLatents(reader, var, num_coded);

    if (var.delta_kind == DeltaKind::None)
        return;

    /// The values that come from them are after the end of the page.
    std::fill(var.latents + num_coded, var.latents + count, static_cast<L>(0));

    switch (var.delta_kind)
    {
        case DeltaKind::None:
            break;
        case DeltaKind::Consecutive:
            decodeConsecutive(var, count);
            break;
        case DeltaKind::Lookback:
            decodeLookback(var, delta, lookbacks, num_coded, count);
            break;
        case DeltaKind::Conv1:
            if constexpr (sizeof(L) <= 4)
                decodeConv1(var, delta, count);
            break;
    }
}


/// Writes the numbers that the latents stand for.
template <typename L, typename LatentAt>
ALWAYS_INLINE void storeNumbers(char * __restrict dest, size_t count, NumberKind kind, LatentAt && latent_at)
{
    switch (kind)
    {
        case NumberKind::Unsigned:
            for (size_t i = 0; i < count; ++i)
                unalignedStoreLittleEndian<L>(dest + i * sizeof(L), static_cast<L>(latent_at(i)));
            break;
        case NumberKind::Signed:
            for (size_t i = 0; i < count; ++i)
                unalignedStoreLittleEndian<L>(dest + i * sizeof(L), static_cast<L>(static_cast<L>(latent_at(i)) ^ MID<L>));
            break;
        case NumberKind::Float:
            for (size_t i = 0; i < count; ++i)
                unalignedStoreLittleEndian<L>(dest + i * sizeof(L), floatBitsFromOrdered(static_cast<L>(latent_at(i))));
            break;
    }
}

/// The join of `FloatMult`: the number is `whole * base`, where `whole` is a whole floating point number that the primary
/// latent stands for, and then the secondary latent is added to the latent of the product, to fix the last bits of it.
///
/// The primary latent is the whole number as a signed one plus the middle of the range, with the negative ones one less,
/// for the negative zero to have a latent. The numbers up to 2^(the bits of the significand) are converted to the floating
/// point type, and the larger ones, which are all whole, are told by their bits.
/// `small` is when the bins tell that all the latents of the chunk are of the first kind, which is the usual case.
template <typename L, typename F, bool small>
NO_INLINE void joinFloatMultImpl(char * __restrict dest, const L * __restrict primary, const L * __restrict secondary, size_t count, L base_latent)
{
    using S = std::make_signed_t<L>;
    constexpr UInt32 digits = FLOAT_PRECISION_BITS<L> + 1;
    constexpr L greatest_precise_int = static_cast<L>(static_cast<L>(1) << digits);
    const L greatest_precise_int_bits = std::bit_cast<L>(static_cast<F>(greatest_precise_int));
    const F base = std::bit_cast<F>(floatBitsFromOrdered(base_latent));

    for (size_t i = 0; i < count; ++i)
    {
        const S whole = static_cast<S>(primary[i] ^ MID<L>);
        /// All ones if it is negative.
        const S negative = whole >> (BITS<L> - 1);
        const L sign = static_cast<L>(negative) & MID<L>;

        L bits;
        if constexpr (small)
        {
            /// The conversion of a signed number, and the sign for the negative zero.
            bits = std::bit_cast<L>(static_cast<F>(whole - negative)) | sign;
        }
        else
        {
            const L magnitude = static_cast<L>(whole ^ negative);
            bits = magnitude < greatest_precise_int
                ? std::bit_cast<L>(static_cast<F>(magnitude))
                : static_cast<L>(greatest_precise_int_bits + (magnitude - greatest_precise_int));
            bits ^= sign;
        }

        const L product = std::bit_cast<L>(std::bit_cast<F>(bits) * base);
        const L sum = floatBitsToOrdered(product) + secondary[i];
        /// It is `floatBitsFromOrdered(sum + MID)`: the latent of the number is the sum moved by the half of the range.
        const L number = sum ^ (static_cast<L>(static_cast<S>(sum) >> (BITS<L> - 1)) >> 1);
        unalignedStoreLittleEndian<L>(dest + i * sizeof(L), number);
    }
}

template <typename L>
void joinFloatMult(char * __restrict dest, const L * __restrict primary, const L * __restrict secondary, size_t count, L base_latent, bool small)
{
    if constexpr (sizeof(L) >= 4)
    {
        using F = std::conditional_t<sizeof(L) == 4, Float32, Float64>;
        if (small)
            joinFloatMultImpl<L, F, true>(dest, primary, secondary, count, base_latent);
        else
            joinFloatMultImpl<L, F, false>(dest, primary, secondary, count, base_latent);
    }
    else if constexpr (sizeof(L) == 2)
    {
        const Float32 base = halfToFloat(floatBitsFromOrdered(base_latent));
        for (size_t i = 0; i < count; ++i)
        {
            L latent = primary[i];
            bool negative = latent < MID<L>;
            UInt32 magnitude = negative ? MID<L> - 1 - latent : latent - MID<L>;
            /// 2048 is where the whole numbers are told by their bits: 0x6800 are the bits of it.
            Float32 whole = magnitude < 2048 ? static_cast<Float32>(magnitude) : halfToFloat(static_cast<UInt16>(0x6800 + (magnitude - 2048)));
            if (negative)
                whole = -whole;
            L product = floatToHalf(whole * base);
            L ordered = static_cast<L>(floatBitsToOrdered(product) + secondary[i] + MID<L>);
            unalignedStoreLittleEndian<L>(dest + i * sizeof(L), floatBitsFromOrdered(ordered));
        }
    }
}

/// Whether the bins tell that every latent of the variable is a whole number of `FloatMult` that is converted
/// to the floating point type as it is: its magnitude is less than 2^(the bits of the significand).
template <typename L>
bool allLatentsAreSmallWholeNumbers(const LatentVar<L> & var)
{
    if (var.delta_kind != DeltaKind::None || var.num_bins == 0)
        return false;

    constexpr UInt32 digits = FLOAT_PRECISION_BITS<L> + 1;
    const UInt64 limit = 1ULL << digits;
    auto fits = [&](L lower, UInt32 offset_bits)
    {
        /// The place of the bin in the range of the latents of such numbers, which is `2 * limit` long.
        const L from = static_cast<L>(lower - static_cast<L>(MID<L> - limit));
        return offset_bits <= digits + 1 && from < 2 * limit && from + ((1ULL << offset_bits) - 1) < 2 * limit;
    };

    if (var.num_bins == 1)
        return fits(var.only_lower, var.max_offset_bits);
    for (size_t i = 0; i < var.num_bins; ++i)
        if (!fits(var.bins[i].lower, var.bins[i].offset_bits))
            return false;
    return true;
}


/// Decodes the chunks of a stream of the numbers whose latents are of the type `L`.
template <typename L>
class ChunkDecoder
{
public:
    ChunkDecoder(NumberKind kind_, UInt8 format_version_major_)
        : kind(kind_), format_version_major(format_version_major_)
    {
    }

    /// Reads a chunk of `count` numbers from the position after the count, and writes the numbers to `dest`.
    void decode(BitReader & reader, size_t count, char * dest)
    {
        readMode(reader);
        delta = readDeltaEncoding(reader, format_version_major);

        const bool has_secondary = mode == Mode::IntMult || mode == Mode::FloatMult || mode == Mode::FloatQuant;

        if (delta.kind == DeltaKind::Lookback)
        {
            lookbacks.delta_kind = DeltaKind::None;
            readBins(reader, lookbacks, false);
        }

        if (mode == Mode::Dict)
        {
            dict_indices.delta_kind = delta.kind;
            readBins(reader, dict_indices, delta.kind != DeltaKind::None);
        }
        else
        {
            primary.delta_kind = delta.kind;
            readBins(reader, primary, delta.kind != DeltaKind::None);
        }

        if (has_secondary)
        {
            secondary.delta_kind = delta.secondary_uses_delta ? delta.kind : DeltaKind::None;
            readBins(reader, secondary, secondary.delta_kind != DeltaKind::None);
        }

        whole_numbers_are_small = mode == Mode::FloatMult && allLatentsAreSmallWholeNumbers(primary);

        reader.drainEmptyByte("the metadata of a chunk does not end with zero bits");

        if (mode == Mode::Dict)
            decodePage(reader, dict_indices, has_secondary, count, dest);
        else
            decodePage(reader, primary, has_secondary, count, dest);
    }

private:
    const NumberKind kind;
    const UInt8 format_version_major;

    Mode mode = Mode::Classic;
    /// The base of `IntMult` and `FloatMult`.
    L base = 0;
    /// The count of the lowest bits that `FloatQuant` splits off.
    UInt32 quant_bits = 0;
    /// For `FloatMult`, see `allLatentsAreSmallWholeNumbers`.
    bool whole_numbers_are_small = false;
    /// The numbers of the dictionary, as they are written to the result.
    PODArray<L> dict;
    DeltaEncoding delta;

    LatentVar<UInt32> lookbacks;
    LatentVar<UInt32> dict_indices;
    LatentVar<L> primary;
    LatentVar<L> secondary;

    void readMode(BitReader & reader)
    {
        UInt32 value = reader.read<UInt32>(4);
        if (value > static_cast<UInt32>(Mode::Dict))
            throwCorrupted("unknown mode");
        mode = static_cast<Mode>(value);

        const bool is_float = kind == NumberKind::Float;
        switch (mode)
        {
            case Mode::Classic:
                break;
            case Mode::IntMult:
            {
                /// The version 0 had another meaning of this mode.
                if (format_version_major == 0 || is_float)
                    throwCorrupted("the mode does not fit the type of the numbers");
                base = reader.read<L>(BITS<L>);
                if (base == 0)
                    throwCorrupted("the base of the mode is zero");
                break;
            }
            case Mode::FloatMult:
            {
                if (!is_float)
                    throwCorrupted("the mode does not fit the type of the numbers");
                base = reader.read<L>(BITS<L>);
                /// The base is a finite number that is not zero.
                const L magnitude = static_cast<L>(floatBitsFromOrdered(base) & static_cast<L>(~MID<L>));
                const L infinity = static_cast<L>(static_cast<L>(~MID<L>) >> FLOAT_PRECISION_BITS<L> << FLOAT_PRECISION_BITS<L>);
                if (magnitude == 0 || magnitude >= infinity)
                    throwCorrupted("the base of the mode is not a finite non-zero number");
                break;
            }
            case Mode::FloatQuant:
            {
                if (!is_float)
                    throwCorrupted("the mode does not fit the type of the numbers");
                quant_bits = reader.read<UInt32>(8);
                if (quant_bits == 0 || quant_bits > FLOAT_PRECISION_BITS<L>)
                    throwCorrupted("the count of the quantized bits is out of range");
                break;
            }
            case Mode::Dict:
            {
                size_t dict_size = reader.read<UInt32>(25);
                reader.drainEmptyByte("the size of the dictionary is not followed by zero bits");
                if (dict_size * sizeof(L) > reader.remainingBits() / 8)
                    throwTruncated();
                dict.resize(dict_size);
                reader.readAlignedBytes(dict.data(), dict_size * sizeof(L));
                for (auto & number : dict)
                    number = numberFromOrdered(unalignedLoadLittleEndian<L>(&number), kind);
                break;
            }
        }
    }

    /// The lookbacks are from 1 to the size of the window.
    void checkLookbackBins() const
    {
        const UInt32 max_lookback = static_cast<UInt32>(1ULL << delta.window_size_log);
        auto check = [&](UInt32 lower)
        {
            if (lower < 1 || lower > max_lookback)
                throwCorrupted("a bin of the lookbacks of the delta encoding is out of the window");
        };

        if (lookbacks.num_bins == 1)
            check(lookbacks.only_lower);
        else
            for (size_t i = 0; i < lookbacks.num_bins; ++i)
                check(lookbacks.bins[i].lower);
    }

    /// The prediction of `Conv1` must fit into the type that it is computed in.
    template <typename P>
    void checkConv1() const
    {
        if (sizeof(P) > 4)
            throwCorrupted("the delta encoding does not fit the type of the numbers");

        const UInt32 conv_bits = 2 * BITS<P>;
        if (delta.quantization > std::min(MAX_CONV1_QUANTIZATION, conv_bits - 1))
            throwCorrupted("the quantization of the delta encoding is out of range");

        Float64 sum_of_weights = 0;
        for (size_t i = 0; i < delta.order; ++i)
            sum_of_weights += static_cast<Float64>(std::abs(delta.weights[i]));
        const Float64 max_sum = std::ldexp(1.0, BITS<P>) * sum_of_weights;
        const Float64 max_prediction = std::abs(static_cast<Float64>(delta.bias)) + max_sum;
        if (!(max_prediction < std::ldexp(1.0, conv_bits - 1)))
            throwCorrupted("the weights of the delta encoding can overflow");
    }

    /// A chunk of the standalone format has one page. `P` is the type of the primary latent variable.
    template <typename P>
    void decodePage(BitReader & reader, LatentVar<P> & primary_var, bool has_secondary, size_t count, char * dest)
    {
        if (delta.kind == DeltaKind::Lookback)
            checkLookbackBins();
        else if (delta.kind == DeltaKind::Conv1)
            checkConv1<P>();

        /// The count of the latents of a delta encoded variable.
        const size_t primary_state_size = delta.stateSize();
        const size_t num_coded = count - std::min(count, primary_state_size);

        if (delta.kind == DeltaKind::Lookback)
            readPageMeta(reader, lookbacks, delta, num_coded);
        readPageMeta(reader, primary_var, delta, num_coded);
        if (has_secondary)
            readPageMeta(reader, secondary, delta, num_coded);

        reader.drainEmptyByte("the metadata of a page does not end with zero bits");

        if (num_coded > 0
            && ((delta.kind == DeltaKind::Lookback && lookbacks.num_bins == 0)
                || primary_var.num_bins == 0
                || (has_secondary && secondary.num_bins == 0)))
            throwCorrupted("a latent variable has no bins");

        if (mode == Mode::Classic && delta.kind == DeltaKind::None && primary_var.num_bins <= 1 && primary_var.max_offset_bits == 0)
        {
            /// All the numbers are the same.
            const L number = numberFromOrdered(static_cast<L>(primary_var.only_lower), kind);
            for (size_t i = 0; i < count; ++i)
                unalignedStoreLittleEndian<L>(dest + i * sizeof(L), number);
        }
        else
        {
            size_t remaining = count;
            while (remaining)
            {
                const size_t batch_size = std::min(remaining, BATCH_SIZE);

                if (delta.kind == DeltaKind::Lookback)
                    readLatents(reader, lookbacks, std::min(remaining - std::min(remaining, primary_state_size), batch_size));

                readBatch(reader, primary_var, delta, lookbacks.latents, remaining);
                if (has_secondary)
                    readBatch(reader, secondary, delta, lookbacks.latents, remaining);

                join(primary_var.latents, dest, batch_size);

                dest += batch_size * sizeof(L);
                remaining -= batch_size;
            }
        }

        reader.drainEmptyByte("a page does not end with zero bits");
    }

    /// Makes the numbers of a batch out of its latents.
    template <typename P>
    void join(const P * __restrict primary_latents, char * __restrict dest, size_t count)
    {
        const L * __restrict secondary_latents = secondary.latents;

        switch (mode)
        {
            case Mode::Classic:
            {
                storeNumbers<L>(dest, count, kind, [&](size_t i) ALWAYS_INLINE { return primary_latents[i]; });
                break;
            }
            case Mode::IntMult:
            {
                const Wide<L> wide_base = base;
                storeNumbers<L>(dest, count, kind, [&](size_t i) ALWAYS_INLINE
                {
                    return static_cast<L>(static_cast<Wide<L>>(primary_latents[i]) * wide_base + secondary_latents[i]);
                });
                break;
            }
            case Mode::FloatMult:
            {
                /// The type of the primary latent variable is `L` in this mode.
                joinFloatMult<L>(dest, reinterpret_cast<const L *>(primary_latents), secondary_latents, count, base, whole_numbers_are_small);
                break;
            }
            case Mode::FloatQuant:
            {
                /// The lowest bits of a negative number are written inverted, for the latent to keep the order;
                /// the number is negative if the higher bits are in the lower half.
                const UInt32 bits = quant_bits;
                const L sign_cutoff = static_cast<L>(MID<L> >> bits);
                const L max_lowest = static_cast<L>((static_cast<Wide<L>>(1) << bits) - 1);
                storeNumbers<L>(dest, count, NumberKind::Float, [&](size_t i) ALWAYS_INLINE
                {
                    const L higher = static_cast<L>(primary_latents[i]);
                    const L lowest = higher >= sign_cutoff ? secondary_latents[i] : static_cast<L>(max_lowest - secondary_latents[i]);
                    return static_cast<L>((static_cast<Wide<L>>(higher) << bits) + lowest);
                });
                break;
            }
            case Mode::Dict:
            {
                const size_t dict_size = dict.size();
                P max_index = 0;
                for (size_t i = 0; i < count; ++i)
                    max_index = std::max(max_index, primary_latents[i]);
                if (max_index >= dict_size)
                    throwCorrupted("an index is out of the dictionary");

                const L * __restrict numbers = dict.data();
                for (size_t i = 0; i < count; ++i)
                    unalignedStoreLittleEndian<L>(dest + i * sizeof(L), numbers[primary_latents[i]]);
                break;
            }
        }
    }
};


/// The size and the kind of the numbers of a type; false if there is no such type.
bool getNumberType(UInt8 type, size_t & size, NumberKind & kind)
{
    switch (type)
    {
        case static_cast<UInt8>(NumberType::U8): size = 1; kind = NumberKind::Unsigned; return true;
        case static_cast<UInt8>(NumberType::I8): size = 1; kind = NumberKind::Signed; return true;
        case static_cast<UInt8>(NumberType::U16): size = 2; kind = NumberKind::Unsigned; return true;
        case static_cast<UInt8>(NumberType::I16): size = 2; kind = NumberKind::Signed; return true;
        case static_cast<UInt8>(NumberType::F16): size = 2; kind = NumberKind::Float; return true;
        case static_cast<UInt8>(NumberType::U32): size = 4; kind = NumberKind::Unsigned; return true;
        case static_cast<UInt8>(NumberType::I32): size = 4; kind = NumberKind::Signed; return true;
        case static_cast<UInt8>(NumberType::F32): size = 4; kind = NumberKind::Float; return true;
        case static_cast<UInt8>(NumberType::U64): size = 8; kind = NumberKind::Unsigned; return true;
        case static_cast<UInt8>(NumberType::I64): size = 8; kind = NumberKind::Signed; return true;
        case static_cast<UInt8>(NumberType::F64): size = 8; kind = NumberKind::Float; return true;
        default: return false;
    }
}

/// Decodes the chunks up to the end of the stream.
template <typename L>
void decodeChunks(BitReader & reader, UInt8 number_type, NumberKind kind, UInt8 format_version_major, char * dest, size_t num_values)
{
    ChunkDecoder<L> decoder(kind, format_version_major);

    while (true)
    {
        /// A chunk starts with the type of its numbers, and the stream ends with a zero byte in place of it.
        UInt8 type = reader.readAlignedByte();
        if (type == 0)
            break;
        if (type != number_type)
            throwCorrupted("the chunks hold numbers of different types");

        size_t count = reader.read<UInt32>(24) + 1;
        if (count > num_values)
            throwCorrupted("the stream holds more numbers than expected");

        decoder.decode(reader, count, dest);
        dest += count * sizeof(L);
        num_values -= count;
    }

    if (num_values)
        throwCorrupted("the stream holds less numbers than expected");
    if (reader.remainingBits())
        throwCorrupted("there are bytes after the end of the stream");
}

}


void decompress(const char * source, size_t source_size, char * dest, size_t num_values, size_t value_size, UInt8 expected_number_type)
{
    BitReader reader(source, source_size);

    for (UInt8 byte : {'p', 'c', 'o', '!'})
        if (reader.readAlignedByte() != byte)
            throwCorrupted("it is not a pco stream");

    /// The version of the standalone format was added in its version 2: before that, the version of the format
    /// of the chunks, which was 0 or 1 by then, was at this place.
    UInt8 number_type = 0;
    UInt8 format_version_major = reader.readAlignedByte();
    if (format_version_major >= 2)
    {
        const UInt8 standalone_version = format_version_major;
        if (standalone_version > MAX_STANDALONE_VERSION)
            throwCorrupted("the version of the standalone format is not supported");

        /// The type of the numbers of all the chunks, since the version 3; zero if it is not told.
        if (standalone_version >= 3)
            number_type = reader.readAlignedByte();

        /// The expected count of the numbers: a hint, which is not needed.
        const UInt32 hint_bits = 1 + reader.read<UInt32>(6);
        reader.read<UInt64>(hint_bits);
        reader.drainEmptyByte("the header does not end with zero bits");

        format_version_major = reader.readAlignedByte();
    }

    /// The minor version is there since the version 4, and it does not change how the stream is read.
    if (format_version_major >= 4)
        reader.readAlignedByte();
    if (format_version_major > MAX_FORMAT_VERSION_MAJOR)
        throwCorrupted("the version of the format is not supported");

    /// Without the type in the header, it is the type of the first chunk.
    if (number_type == 0)
    {
        number_type = reader.peekAlignedByte();
        if (number_type == 0)
        {
            /// No chunks.
            if (num_values != 0)
                throwCorrupted("the stream holds less numbers than expected");
            if (reader.remainingBits() != 8)
                throwCorrupted("there are bytes after the end of the stream");
            return;
        }
    }

    size_t number_size = 0;
    NumberKind kind = NumberKind::Unsigned;
    if (!getNumberType(number_type, number_size, kind))
        throwCorrupted("unknown type of the numbers");
    if (expected_number_type != 0 && number_type != expected_number_type)
        throwCorrupted("the numbers are of another type");
    if (number_size != value_size)
        throwCorrupted("the numbers are of another size");

    switch (number_size)
    {
        case 1: decodeChunks<UInt8>(reader, number_type, kind, format_version_major, dest, num_values); break;
        case 2: decodeChunks<UInt16>(reader, number_type, kind, format_version_major, dest, num_values); break;
        case 4: decodeChunks<UInt32>(reader, number_type, kind, format_version_major, dest, num_values); break;
        case 8: decodeChunks<UInt64>(reader, number_type, kind, format_version_major, dest, num_values); break;
        default: UNREACHABLE();
    }
}

}

}
