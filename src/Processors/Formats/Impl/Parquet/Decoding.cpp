#include <Processors/Formats/Impl/Parquet/Decoding.h>
#include <Processors/Formats/Impl/Parquet/ALPEncoding.h>

#include <array>
#include <utility>

#include <base/arithmeticOverflow.h>
#include <base/sanitizer_defs.h>
#include <bit>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsCommon.h>
#include <Common/FloatUtils.h>
#include <Common/StringValueFilter.h>
#include <Common/ProfileEvents.h>
#include <Interpreters/convertFieldToType.h>
#include <Functions/DateTimeTransforms.h>
#include <Processors/TopKThresholdTracker.h>

#include <Common/memcpySmall.h>
#include <base/unaligned.h>
#include <IO/NetUtils.h>
#include <IO/VarInt.h>

namespace ProfileEvents
{
    extern const Event ParquetTopKStringValuesReplaced;
    extern const Event ParquetTopKStringBytesSkipped;
}

namespace DB::ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_PARSE_NUMBER;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

namespace DB::Parquet
{

/// A copy that touches only the bytes it is given, for a source or a destination without padding. Short
/// strings are copied in place: for them the call of `memcpy` costs more than the copy.
static inline void copyStringBytes(char * to, const char * from, size_t size)
{
    if (size <= 16)
        memcpySmall(to, from, size);
    else
        memcpy(to, from, size);
}

#if defined(__aarch64__)
/// Writes n copies of the len-byte value at src to dst through a block of up to 4 KiB of copies on the stack, so
/// that the copies to dst read from L1. Not inlined, so that the block does not enlarge the caller's stack frame.
static NO_INLINE void fillThroughBlock(char * dst, const char * src, size_t len, size_t n)
{
    alignas(64) char block[4096];
    chassert(len <= sizeof(block));
    const size_t block_size = std::min(n, sizeof(block) / len) * len;
    memcpy(block, src, len);
    for (size_t filled = len; filled < block_size;)
    {
        const size_t chunk = std::min(filled, block_size - filled);
        memcpy(block + filled, block, chunk);
        filled += chunk;
    }
    const size_t total = len * n;
    size_t copied = 0;
    for (; copied + block_size <= total; copied += block_size)
        memcpy(dst + copied, block, block_size);
    if (copied < total)
        memcpy(dst + copied, block, total - copied);
}
#endif

/// Appends `n` copies of a string. The first copy comes from the source. The next ones are made from what is
/// already written, twice as much each time, until that is a block of `max_block_bytes`; the rest of the run
/// is copies of this block. So a long run of a short string takes few copies, and what is copied stays in the
/// CPU cache: a copy of a larger and larger part of the output would read it from memory again.
static void appendRepeatedString(ColumnString & col, std::string_view s, size_t n)
{
    auto & chars = col.getChars();
    auto & col_offsets = col.getOffsets();

    const size_t pos = chars.size();
    const size_t old_rows = col_offsets.size();
    const size_t total_bytes = s.size() * n;
    chars.resize(pos + total_bytes);
    col_offsets.resize(old_rows + n);
    for (size_t i = 0; i < n; ++i)
        col_offsets[old_rows + i] = pos + s.size() * (i + 1);

    if (!total_bytes)
        return;

    char * out = reinterpret_cast<char *>(chars.data()) + pos;
#if defined(__aarch64__)
    /// On Graviton the lines just written to `out` are mostly not in L1, so a long run of a value longer than
    /// 32 bytes is not doubled in place: it goes through a block on the stack.
    if (s.size() > 32 && s.size() <= 2048 && n >= 16 && total_bytes >= 2048)
    {
        fillThroughBlock(out, s.data(), s.size(), n);
        return;
    }
#endif

    static constexpr size_t max_block_bytes = 4096;

    copyStringBytes(out, s.data(), s.size());
    size_t filled = s.size();
    while (filled < total_bytes && filled < max_block_bytes)
    {
        const size_t length = std::min(filled, total_bytes - filled);
        copyStringBytes(out + filled, out, length);
        filled += length;
    }

    const size_t block_bytes = filled;
    while (filled < total_bytes)
    {
        const size_t length = std::min(block_bytes, total_bytes - filled);
        copyStringBytes(out + filled, out, length);
        filled += length;
    }
}

template <typename Get>
static void appendStrings(ColumnString & col, size_t n, size_t total_bytes, const char * source_end, Get && get)
{
    auto & chars = col.getChars();
    auto & col_offsets = col.getOffsets();

    size_t pos = chars.size();
    const size_t old_rows = col_offsets.size();
    chars.resize(pos + total_bytes);
    col_offsets.resize(old_rows + n);
    char * out = reinterpret_cast<char *>(chars.data());
    for (size_t i = 0; i < n; ++i)
    {
        std::string_view s = get(i);
        if (likely(size_t(source_end - s.data()) >= s.size() + 15))
            memcpySmallAllowReadWriteOverflow15(out + pos, s.data(), s.size());
        else
            copyStringBytes(out + pos, s.data(), s.size());
        pos += s.size();
        col_offsets[old_rows + i] = pos;
    }
}

namespace
{

template <typename T, size_t bit_width>
void unpackBitsImpl(const UInt8 * in, size_t bit_offset, T * out, size_t count)
{
    if constexpr (bit_width == 0)
    {
        std::fill(out, out + count, T(0));
        return;
    }
    static constexpr UInt64 mask = []
    {
        if constexpr (bit_width == 64)
            return ~UInt64(0);
        else
            return (UInt64(1) << bit_width) - 1;
    }();
    for (size_t i = 0; i < count; ++i)
    {
        const size_t bit = bit_offset + i * bit_width;
        const UInt8 * p = in + bit / 8;
        const size_t shift = bit % 8;
        UInt64 x = unalignedLoadLittleEndian<UInt64>(p) >> shift;
        /// After the shift, the 8-byte load holds at least 57 bits of the value.
        if constexpr (bit_width > 57)
            if (shift)
                x |= UInt64(p[8]) << (64 - shift);
        out[i] = static_cast<T>(x & mask);
    }
}

template <typename T, size_t... widths>
constexpr auto makeUnpackBitsTable(std::index_sequence<widths...>)
{
    return std::array<void (*)(const UInt8 *, size_t, T *, size_t), sizeof...(widths)>{&unpackBitsImpl<T, widths>...};
}

template <size_t num_streams>
void byteStreamSplitDecodeImpl(const UInt8 * in, size_t num_values, size_t stride, UInt8 * out)
{
    for (size_t i = 0; i < num_values; ++i)
        for (size_t stream = 0; stream < num_streams; ++stream)
            out[i * num_streams + stream] = in[stream * stride + i];
}

/// Interleaves `num_streams` byte streams, each `stride` bytes apart in `in`, back into
/// `num_values` values of `num_streams` bytes: byte `stream` of value `i` is `in[stream * stride + i]`.
void byteStreamSplitDecode(const UInt8 * in, size_t num_streams, size_t num_values, size_t stride, UInt8 * out)
{
    switch (num_streams)
    {
        case 2: byteStreamSplitDecodeImpl<2>(in, num_values, stride, out); return;
        case 4: byteStreamSplitDecodeImpl<4>(in, num_values, stride, out); return;
        case 8: byteStreamSplitDecodeImpl<8>(in, num_values, stride, out); return;
        case 16: byteStreamSplitDecodeImpl<16>(in, num_values, stride, out); return;
        default:
            for (size_t i = 0; i < num_values; ++i)
                for (size_t stream = 0; stream < num_streams; ++stream)
                    out[i * num_streams + stream] = in[stream * stride + i];
    }
}

/// Sets bit i of `bits` iff `filter[i]` is nonzero and returns the number of set bits.
/// A zero word follows, so `getFilterBits` may read the word after any position below `size`.
size_t filterToBits(const UInt8 * filter, size_t size, PaddedPODArray<UInt64> & bits)
{
    const size_t words = (size + 63) / 64;
    bits.resize(words + 1);
    size_t pass_count = 0;
    size_t i = 0;
    for (; i + 64 <= size; i += 64)
    {
        const UInt64 word = bytes64MaskToBits64Mask(filter + i);
        bits[i / 64] = word;
        pass_count += std::popcount(word);
    }
    if (i < size)
    {
        UInt64 word = 0;
        for (size_t k = 0; i + k < size; ++k)
            word |= UInt64(filter[i + k] != 0) << k;
        bits[i / 64] = word;
        pass_count += std::popcount(word);
    }
    bits[words] = 0;
    return pass_count;
}

/// The `len` (1..64) bits of `bits` starting at bit `pos`, in the low bits of the result.
ALWAYS_INLINE inline UInt64 getFilterBits(const UInt64 * bits, size_t pos, size_t len)
{
    const size_t word = pos / 64;
    const size_t shift = pos % 64;
    UInt64 x = bits[word] >> shift;
    if (shift)
        x |= bits[word + 1] << (64 - shift);
    if (len < 64)
        x &= (UInt64(1) << len) - 1;
    return x;
}

ALWAYS_INLINE inline size_t countFilterBits(const UInt64 * bits, size_t pos, size_t len)
{
    size_t count = 0;
    for (; len >= 64; pos += 64, len -= 64)
        count += std::popcount(getFilterBits(bits, pos, 64));
    if (len)
        count += std::popcount(getFilterBits(bits, pos, len));
    return count;
}

}

template <typename T>
void unpackBits(const UInt8 * in, const UInt8 * in_end, size_t bit_offset, size_t bit_width, T * out, size_t count)
{
    static constexpr auto table = makeUnpackBitsTable<T>(std::make_index_sequence<sizeof(T) * 8 + 1>());
    chassert(bit_width < table.size());
    chassert(count == 0 || bit_offset + count * bit_width <= size_t(in_end - in) * 8);
    const auto unpack = table[bit_width];

    /// The value starting at bit `b` loads 9 bytes from byte `b / 8`; that is in bounds if `b < (in_size - 8) * 8`.
    static constexpr size_t load_size = 9;
    const size_t in_size = in_end - in;
    size_t fast_count = 0;
    if (bit_width == 0)
        fast_count = count;
    else if (in_size >= load_size)
    {
        const size_t safe_bits = (in_size - load_size + 1) * 8;
        if (bit_offset < safe_bits)
            fast_count = std::min(count, (safe_bits - bit_offset + bit_width - 1) / bit_width);
    }
    unpack(in, bit_offset, out, fast_count);
    if (fast_count == count)
        return;

    /// The remaining values start in the last `load_size - 1` bytes of the input.
    const size_t tail_bit = bit_offset + fast_count * bit_width;
    const size_t tail_byte = tail_bit / 8;
    chassert(in_size - tail_byte < load_size);
    UInt8 tail[2 * load_size] = {};
    memcpy(tail, in + tail_byte, in_size - tail_byte);
    unpack(tail, tail_bit % 8, out + fast_count, count - fast_count);
}

template void unpackBits<UInt32>(const UInt8 *, const UInt8 *, size_t, size_t, UInt32 *, size_t);
template void unpackBits<UInt64>(const UInt8 *, const UInt8 *, size_t, size_t, UInt64 *, size_t);

/// Unpacks `n` values of `W` bits each (least significant bit first), starting at bit `pos` of `data`.
/// Reads 8 bytes at the first byte of each value.
template <size_t W, typename T>
static void unpackBitPacked(const char * __restrict data, size_t pos, size_t n, T * __restrict out)
{
    static_assert(W >= 1 && W <= 32 && W <= 8 * sizeof(T));
    constexpr UInt64 mask = (UInt64(1) << W) - 1;
    auto load = [](const char * p) { return unalignedLoadLittleEndian<UInt64>(p); };

    size_t i = 0;
    for (; i < n && (pos & 7); ++i, pos += W)
        out[i] = static_cast<T>((load(data + (pos >> 3)) >> (pos & 7)) & mask);

    const char * block = data + (pos >> 3);
    for (; i + 8 <= n; i += 8, block += W)
    {
        [&]<size_t... J>(std::index_sequence<J...>)
        {
            ((out[i + J] = static_cast<T>((load(block + J * W / 8) >> (J * W % 8)) & mask)), ...);
        }(std::make_index_sequence<8>{});
    }

    pos = size_t(block - data) * 8;
    for (; i < n; ++i, pos += W)
        out[i] = static_cast<T>((load(data + (pos >> 3)) >> (pos & 7)) & mask);
}

template <typename T>
using UnpackBitPackedFn = void (*)(const char *, size_t, size_t, T *);

/// `unpackBitPacked` for a run-time bit width in [1, 8 * sizeof(T)].
template <typename T>
static UnpackBitPackedFn<T> getUnpackBitPacked(size_t bit_width)
{
    static constexpr auto table = []<size_t... W>(std::index_sequence<W...>)
    {
        return std::array<UnpackBitPackedFn<T>, sizeof...(W)>{&unpackBitPacked<W + 1, T>...};
    }(std::make_index_sequence<std::min<size_t>(32, 8 * sizeof(T))>{});
    chassert(bit_width >= 1 && bit_width <= table.size());
    return table[bit_width - 1];
}

bool TopKStringBound::refresh(Snapshot & snapshot) const
{
    UInt64 version = tracker->getVersion();
    if (version == snapshot.version)
        return version != 0;
    if (!tracker->isSet())
        return snapshot.version != 0;
    /// The threshold of a `Nullable` column may be NULL (NULLS FIRST); then nothing is compared.
    Field value = tracker->getValue();
    if (value.getType() != Field::Types::String)
        return snapshot.version != 0;
    /// `getValue` is at least as new as `version`; a newer value is picked up by the next refresh.
    snapshot.value = std::move(value.safeGet<String>());
    snapshot.version = version;
    return true;
}

/// Used for dictionary indices and repetition/definition levels.
/// Throws if any decoded value is >= `limit`.
template <typename T>
struct BitPackedRLEDecoder : public PageDecoder
{
    size_t limit = 0;
    size_t bit_width = 0;
    size_t run_length = 0;
    size_t run_bytes = 0; // if bit-packed run
    size_t bit_idx = 0; // if bit-packed run
    T val = 0; // if RLE run
    bool run_is_rle = false; // otherwise bit-packed
    /// The filter of the current `decode` call as a bitmask, see `filterToBits`.
    PaddedPODArray<UInt64> filter_bits;
    UnpackBitPackedFn<T> unpack = nullptr; /// Set if bit_width > 0.

    BitPackedRLEDecoder(std::span<const char> data_, size_t limit_, bool has_header_byte, bool has_length_bytes = false)
        : PageDecoder(data_), limit(limit_)
    {
        static_assert(sizeof(T) <= 4);
        chassert(limit <= std::numeric_limits<T>::max());

        if (has_header_byte)
        {
            requireRemainingBytes(1);
            bit_width = size_t(UInt8(*data));
            data += 1;
            if (bit_width > 8 * sizeof(T))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid dict indices bit width: {}", bit_width);
        }
        else
        {
            chassert(limit > 0);
            bit_width = 32 - __builtin_clz(UInt32(limit - 1));
        }

        if (has_length_bytes)
        {
            /// RLE-encoded BOOLEANs have 4-byte length prepended, for some reason. It doesn't add
            /// any useful information, but let's validate it just in case.
            requireRemainingBytes(4);
            const UInt32 len = unalignedLoadLittleEndian<UInt32>(data);
            data += 4;
            if (ssize_t(len) > end - data)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid length of RLE-encoded page: {} > {}", len, end - data);
            end = data + size_t(len);
        }

        chassert(bit_width <= 32);
        if (bit_width > 0)
            unpack = getUnpackBitPacked<T>(bit_width);
    }

    void skip(size_t num_values) override
    {
        skipOrDecode<true>(num_values, nullptr);
    }
    void decode(size_t num_values, IColumn & col, const UInt8 * filter, size_t filter_offset) override
    {
        auto & out = assert_cast<ColumnVector<T> &>(col).getData();
        if (!filter)
        {
            decodeArray(num_values, out);
            return;
        }
        filter += filter_offset;
        const size_t pass_count = filterToBits(filter, num_values, filter_bits);
        size_t start = out.size();
        out.resize(start + pass_count);
        skipOrDecode<false, /*count_zeros=*/ false, /*filtered=*/ true>(num_values, out.data() + start, nullptr, filter_bits.data());
    }
    void decodeArray(size_t num_values, PaddedPODArray<T> & out)
    {
        size_t start = out.size();
        out.resize(start + num_values);
        skipOrDecode<false>(num_values, &out[start]);
    }
    /// Same, but adds the number of zero values to num_zeros.
    void decodeArrayCountingZeros(size_t num_values, PaddedPODArray<T> & out, size_t & num_zeros)
    {
        size_t start = out.size();
        out.resize(start + num_values);
        skipOrDecode<false, /*count_zeros=*/ true>(num_values, &out[start], &num_zeros);
    }

    bool decodeAndIndex(size_t num_values, Dictionary & dictionary, IColumn & out) override
    {
        /// For Mode::Column the gather goes through IColumn::index, which needs the indexes as a
        /// column anyway; let the caller take the unfused path.
        if (dictionary.mode == Dictionary::Mode::Column)
            return false;

        if (bit_width == 0)
        {
            /// All indexes are 0.
            if (limit == 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Dict index or rep/def level out of bounds (rle)");
            dictionary.appendRepeated(0, num_values, out);
            return true;
        }

        const UnpackBitPackedFn<UInt32> unpack_indexes = getUnpackBitPacked<UInt32>(bit_width);
        while (num_values)
        {
            if (run_length == 0)
                startRun();

            size_t n = std::min(run_length, num_values);
            run_length -= n;
            num_values -= n;

            if (run_is_rle)
            {
                /// `val` was bounds-checked in startRun.
                dictionary.appendRepeated(size_t(val), n, out);
            }
            else
            {
                /// Unpack a batch of indexes into a stack buffer, bounds-check the whole batch at
                /// once (keeping the throw out of the inner loop), then gather the batch.
                while (n)
                {
                    constexpr size_t batch = 512;
                    UInt32 buf[batch];
                    size_t m = std::min(n, batch);
                    unpack_indexes(data, bit_idx, m, buf);
                    bit_idx += m * bit_width;
                    UInt32 max_seen = 0;
                    for (size_t i = 0; i < m; ++i)
                        max_seen = std::max(max_seen, buf[i]);
                    if (max_seen >= limit)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Dict index or rep/def level out of bounds (bp)");
                    dictionary.appendIndexes(buf, m, out);
                    n -= m;
                }

                if (!run_length)
                    data += run_bytes;
            }
        }
        return true;
    }

    void startRun()
    {
        UInt64 len = 0;
        data = readVarUInt(len, data, end - data);
        if (len & 1)
        {
            /// Bit-packed run.
            size_t groups = len >> 1;
            if (common::mulOverflow(groups, bit_width, run_bytes))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too long bit-packed run: {} groups of bit width {}", groups, bit_width);
            requireRemainingBytes(run_bytes);
            run_is_rle = false;
            run_length = groups << 3;
            bit_idx = 0;
        }
        else
        {
            const size_t byte_width = (bit_width + 7) / 8;
            chassert(byte_width <= sizeof(T));
            const T value_mask = T((UInt64{1} << bit_width) - 1);

            run_length = len >> 1;
            requireRemainingBytes(byte_width);

            val = unalignedLoadLittleEndian<T>(data) & value_mask;

            if (val >= limit)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Dict index or rep/def level out of bounds (rle)");
            run_is_rle = true;
            data += byte_width;
        }
    }

    /// With filtered, only the values whose bit in `filter_bits_data` is set are written to out, packed.
    template <bool skip, bool count_zeros = false, bool filtered = false>
    void skipOrDecode(size_t num_values, T * out, size_t * num_zeros = nullptr, const UInt64 * filter_bits_data = nullptr)
    {
        /// The skip path below advances `bit_idx` past a bit-packed run without looking at the
        /// values, so it can't count zeros. Counting requires decoding.
        static_assert(!(skip && count_zeros));
        static_assert(!(filtered && (skip || count_zeros)));

        if (bit_width == 0)
        {
            /// bit_width == 0 means all values are 0.
            size_t count = num_values;
            if constexpr (filtered)
                count = countFilterBits(filter_bits_data, 0, num_values);
            if constexpr (!skip)
            {
                if (count && limit == 0)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Dict index or rep/def level out of bounds (rle)");
                memset(out, 0, count * sizeof(T));
            }
            if constexpr (count_zeros)
                *num_zeros += num_values;
            return;
        }
        /// Accumulate in a local: a store through num_zeros may alias `out`, which would cost a
        /// load and a store per value in the bit-packed loop below.
        [[maybe_unused]] size_t zeros_acc = 0;
        [[maybe_unused]] size_t filter_pos = 0;

        const T value_mask = T((UInt64{1} << bit_width) - 1);

        /// (Some stats from hits.parquet, in case it helps with optimization:
        ///  bit-packed runs: 64879089, total 2548822304 values (~39 values/run),
        ///  RLE runs: 81177527, total 7373423915 values (~91 values/run).)
        while (num_values)
        {
            if (run_length == 0)
                startRun();

            size_t n = std::min(run_length, num_values);
            run_length -= n;
            num_values -= n;

            if (run_is_rle)
            {
                if constexpr (!skip)
                {
                    size_t count = n;
                    if constexpr (filtered)
                        count = countFilterBits(filter_bits_data, filter_pos, n);
                    const T v = val; // without this std::fill reloads it from memory on each iteration
                    std::fill(out, out + count, v);
                    out += count;
                }
                if constexpr (count_zeros)
                {
                    if (val == 0)
                        zeros_acc += n;
                }
            }
            else
            {
                if constexpr (filtered)
                {
                    for (size_t i = 0; i < n; i += 64)
                    {
                        const size_t len = std::min<size_t>(64, n - i);
                        UInt64 mask = getFilterBits(filter_bits_data, filter_pos + i, len);
                        for (; mask; mask &= mask - 1)
                        {
                            size_t pos = bit_idx + (i + std::countr_zero(mask)) * bit_width;
                            const UInt64 x = (unalignedLoadLittleEndian<UInt64>(data + (pos >> 3)) >> (pos & 7)) & value_mask;
                            if (x >= limit)
                                throw Exception(ErrorCodes::INCORRECT_DATA, "Dict index or rep/def level out of bounds (bp)");
                            *out = static_cast<T>(x);
                            ++out;
                        }
                    }
                    bit_idx += bit_width * n;
                }
                else if constexpr (!skip)
                {
                    unpack(data, bit_idx, n, out);
                    bit_idx += bit_width * n;
                    T max_seen = 0;
                    for (size_t i = 0; i < n; ++i)
                        max_seen = std::max(max_seen, out[i]);
                    if (max_seen >= limit)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Dict index or rep/def level out of bounds (bp)");
                    if constexpr (count_zeros)
                        for (size_t i = 0; i < n; ++i)
                            zeros_acc += out[i] == 0;
                    out += n;
                }
                else
                {
                    bit_idx += bit_width * n;
                }

                if (!run_length)
                    data += run_bytes;
            }

            if constexpr (filtered)
                filter_pos += n;
        }
        if constexpr (count_zeros)
            *num_zeros += zeros_acc;
    }
};

struct PlainFixedSizeDecoder : public PageDecoder
{
    std::shared_ptr<FixedSizeConverter> converter;

    PlainFixedSizeDecoder(std::span<const char> data_, std::shared_ptr<FixedSizeConverter> converter_) : PageDecoder(data_), converter(std::move(converter_)) {}

    void skip(size_t num_values) override
    {
        size_t bytes = num_values * converter->input_size;
        requireRemainingBytes(bytes);
        data += bytes;
    }

    void decode(size_t num_values, IColumn & col, const UInt8 * filter, size_t filter_offset) override
    {
        const char * from = data;
        skip(num_values);
        size_t pass_count = num_values;
        if (filter)
        {
            filter += filter_offset;
            pass_count = countBytesInFilter(filter, 0, num_values);
            if (pass_count == 0)
                return;
        }
        const size_t value_size = converter->input_size;
        if (pass_count == num_values)
        {
            converter->convertColumn(std::span(from, num_values * value_size), num_values, col);
            return;
        }

        const bool direct = converter->isTrivial();
        char * to = nullptr;
        if (direct)
        {
            auto to_span = col.insertRawUninitialized(pass_count);
            chassert(to_span.size() == pass_count * value_size);
            to = to_span.data();
        }
        else
        {
            temp_buffer.resize(pass_count * value_size);
            to = temp_buffer.data();
        }
        char * to_end = nullptr;
        switch (value_size)
        {
            case 1: to_end = copyPassingValues<1>(from, filter, num_values, value_size, to); break;
            case 2: to_end = copyPassingValues<2>(from, filter, num_values, value_size, to); break;
            case 4: to_end = copyPassingValues<4>(from, filter, num_values, value_size, to); break;
            case 8: to_end = copyPassingValues<8>(from, filter, num_values, value_size, to); break;
            case 16: to_end = copyPassingValues<16>(from, filter, num_values, value_size, to); break;
            default: to_end = copyPassingValues<0>(from, filter, num_values, value_size, to); break;
        }
        chassert(to_end == to + pass_count * value_size);
        if (!direct)
            converter->convertColumn(std::span(to, pass_count * value_size), pass_count, col);
    }

private:
    PaddedPODArray<char> temp_buffer;

    /// Appends the passing values to `to` and returns the new end; `static_value_size` 0 means `value_size`.
    template <size_t static_value_size>
    static char * copyPassingValues(const char * from, const UInt8 * filter, size_t num_values, size_t value_size, char * to)
    {
        const size_t size = static_value_size ? static_value_size : value_size;
        size_t i = 0;
        for (; i + 64 <= num_values; i += 64)
        {
            UInt64 mask = bytes64MaskToBits64Mask(filter + i);
            if (mask == ~UInt64(0))
            {
                memcpy(to, from + i * size, 64 * size);
                to += 64 * size;
                continue;
            }
            for (; mask; mask &= mask - 1)
            {
                memcpy(to, from + (i + std::countr_zero(mask)) * size, size);
                to += size;
            }
        }
        for (; i < num_values; ++i)
        {
            if (filter[i])
            {
                memcpy(to, from + i * size, size);
                to += size;
            }
        }
        return to;
    }
};

struct PlainBooleanDecoder : public PageDecoder
{
    std::shared_ptr<FixedSizeConverter> converter;

    size_t bit_idx = 0;
    PaddedPODArray<char> temp_buffer;

    PlainBooleanDecoder(std::span<const char> data_, std::shared_ptr<FixedSizeConverter> converter_) : PageDecoder(data_), converter(std::move(converter_)) {}

    void skip(size_t num_values) override
    {
        bit_idx += num_values;
    }

    void decode(size_t num_values, IColumn & col, const UInt8 * filter, size_t filter_offset) override
    {
        if (!filter)
        {
            decodeNoFilter(num_values, col);
            return;
        }
        size_t end_bit_idx = bit_idx + num_values;
        if ((end_bit_idx + 7) / 8 > size_t(end - data))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of page data");
        char * to = nullptr;
        bool direct = converter->isTrivial();
        if (direct)
        {
            size_t pass_count = countBytesInFilter(filter, filter_offset, filter_offset + num_values);
            auto to_span = col.insertRawUninitialized(pass_count);
            to = to_span.data();
        }
        else
        {
            temp_buffer.resize(num_values);
            to = temp_buffer.data();
        }
        size_t out_i = 0;
        for (size_t i = 0; i < num_values; ++i)
        {
            size_t bit_i = bit_idx + i;
            bool bit = (data[bit_i / 8] >> (bit_i & 7)) & 1;
            if (filter[filter_offset + i])
            {
                to[out_i] = bit;
                ++out_i;
            }
        }
        bit_idx = end_bit_idx;
        if (!direct)
            converter->convertColumn(std::span(temp_buffer.data(), out_i), out_i, col);
    }

    void decodeNoFilter(size_t num_values, IColumn & col)
    {
        size_t end_bit_idx = bit_idx + num_values;
        if ((end_bit_idx + 7) / 8 > size_t(end - data))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of page data");
        char * to = nullptr;
        bool direct = converter->isTrivial();
        if (direct)
        {
            auto to_span = col.insertRawUninitialized(num_values);
            chassert(to_span.size() == num_values);
            to = to_span.data();
        }
        else
        {
            temp_buffer.resize(num_values);
            to = temp_buffer.data();
        }

        size_t i = 0;
        while (i < num_values)
        {
            size_t bit_i = bit_idx + i;
            if ((bit_i & 7) == 0 && bit_i + 8 <= num_values)
            {
                /// Unpack 8 bits at once. (I haven't checked whether this is faster.)
                UInt64 x = UInt64(UInt8(data[bit_i / 8]));
                /// x = 00000000 00000000 00000000 00000000 00000000 00000000 00000000 hgfedcba
                x = (x | (x << 28)) & 0x0000000f0000000ful;
                /// x = 00000000 00000000 00000000 0000hgfe 00000000 00000000 00000000 0000dcba
                x = (x | (x << 14)) & 0x0003000300030003ul;
                /// x = 00000000 000000hg 00000000 000000fe 00000000 000000dc 00000000 000000ba
                x = (x | (x <<  7)) & 0x0101010101010101ul;
                /// x = 0000000h 0000000g 0000000f 0000000e 0000000d 0000000c 0000000b 0000000a
                unalignedStoreLittleEndian<UInt64>(to + i, x);
                i += 8;
            }
            else
            {
                to[i] = (data[bit_i / 8] >> (bit_i & 7)) & 1;
                i += 1;
            }
        }
        bit_idx = end_bit_idx;

        if (!direct)
            converter->convertColumn(std::span(to, num_values), num_values, col);
    }
};

struct PlainStringDecoder : public PageDecoder
{
    std::shared_ptr<StringConverter> converter;
    IColumn::Offsets offsets;
    /// See PageDecoderInfo::makeDecoder. Used only when the converter is trivial.
    const StringValueFilter * value_filter = nullptr;

    PlainStringDecoder(std::span<const char> data_, std::shared_ptr<StringConverter> converter_, const StringValueFilter * value_filter_)
        : PageDecoder(data_), converter(std::move(converter_)), value_filter(value_filter_) {}

    void skip(size_t num_values) override
    {
        for (size_t i = 0; i < num_values; ++i)
        {
            requireRemainingBytes(4);
            const UInt32 x = unalignedLoadLittleEndian<UInt32>(data);
            size_t len = 4 + size_t(x);
            requireRemainingBytes(len);
            data += len;
        }
    }

    void decode(size_t num_values, IColumn & col, const UInt8 * filter, size_t filter_offset) override
    {
        if (converter->isTrivial())
        {
            /// Fast path for directly appending to ColumnString.
            auto & col_str = assert_cast<ColumnString &>(col);
            if (!value_filter || !value_filter->isEnabled())
            {
                auto & chars = col_str.getChars();
                auto & col_offsets = col_str.getOffsets();
                const size_t old_bytes = chars.size();
                const size_t old_rows = col_offsets.size();
                size_t pos = old_bytes;
                size_t row = old_rows;
                chars.resize(chars.capacity());
                col_offsets.resize(old_rows + (filter ? countBytesInFilter(filter, filter_offset, filter_offset + num_values) : num_values));
                char * out = reinterpret_cast<char *>(chars.data());
                for (size_t i = 0; i < num_values; ++i)
                {
                    if (unlikely(end - data < 4))
                    {
                        chars.resize(old_bytes);
                        col_offsets.resize(old_rows);
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of page data");
                    }
                    const UInt32 x = unalignedLoadLittleEndian<UInt32>(data);
                    size_t len = 4 + size_t(x);
                    if (unlikely(len > size_t(end - data)))
                    {
                        chars.resize(old_bytes);
                        col_offsets.resize(old_rows);
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Encoded string is out of bounds");
                    }
                    if (!filter || filter[filter_offset + i])
                    {
                        if (unlikely(pos + x > chars.size()))
                        {
                            chars.resize(std::max(pos + x, chars.size() * 2));
                            out = reinterpret_cast<char *>(chars.data());
                        }
                        if (likely(size_t(end - data) >= len + 15))
                            memcpySmallAllowReadWriteOverflow15(out + pos, data + 4, x);
                        else
                            memcpy(out + pos, data + 4, x);
                        pos += x;
                        col_offsets[row] = pos;
                        ++row;
                    }
                    data += len;
                }
                chars.resize(pos);
                col_offsets.resize(row);
                return;
            }

            size_t to_reserve = filter ? countBytesInFilter(filter, filter_offset, filter_offset + num_values) : num_values;
            col_str.reserve(col_str.size() + to_reserve);

            const StringValueFilter * active_value_filter = value_filter && value_filter->isEnabled() ? value_filter : nullptr;
            size_t values_checked = 0;
            size_t values_replaced = 0;
            size_t bytes_skipped = 0;

            for (size_t i = 0; i < num_values; ++i)
            {
                requireRemainingBytes(4);
                const UInt32 x = unalignedLoadLittleEndian<UInt32>(data);
                size_t len = 4 + size_t(x);
                requireRemainingBytes(len);
                if (!filter || filter[filter_offset + i])
                {
                    if (active_value_filter)
                    {
                        /// Values that do not match the string filter from PREWHERE are decoded
                        /// as empty strings (an empty string never matches the filter).
                        ++values_checked;
                        if (x != 0 && active_value_filter->match(data + 4, size_t(x)))
                        {
                            col_str.insertData(data + 4, size_t(x));
                        }
                        else
                        {
                            col_str.insertDefault();
                            ++values_replaced;
                            bytes_skipped += size_t(x);
                        }
                        if (values_checked == StringValueFilter::MAX_VALUES_BETWEEN_STATS_UPDATES)
                        {
                            active_value_filter->updateStats(values_checked, values_replaced, bytes_skipped);
                            values_checked = 0;
                            values_replaced = 0;
                            bytes_skipped = 0;
                            if (!active_value_filter->isEnabled())
                                active_value_filter = nullptr;
                        }
                    }
                    else
                    {
                        col_str.insertData(data + 4, size_t(x));
                    }
                }
                data += len;
            }

            if (active_value_filter)
                active_value_filter->updateStats(values_checked, values_replaced, bytes_skipped);
        }
        else
        {
            offsets.clear();
            if (filter)
            {
                PaddedPODArray<char> chars_buf;
                size_t num_pass = countBytesInFilter(filter, filter_offset, filter_offset + num_values);
                if (num_pass == 0)
                {
                    skip(num_values);
                    return;
                }
                chars_buf.reserve(num_pass * 32); // rough estimate
                offsets.reserve(num_pass);
                size_t offset = 0;
                for (size_t i = 0; i < num_values; ++i)
                {
                    requireRemainingBytes(4);
                    const UInt32 x = unalignedLoadLittleEndian<UInt32>(data);
                    size_t len = 4 + size_t(x);
                    requireRemainingBytes(len);
                    if (filter[filter_offset + i])
                    {
                        chars_buf.insert(chars_buf.end(), data + 4, data + len);
                        offset += len - 4;
                        offsets.push_back(offset);
                    }
                    data += len;
                }
                converter->convertColumn(std::span(chars_buf.data(), chars_buf.size()), offsets.data(), /*separator_bytes*/ 0, num_pass, col);
                return;
            }
            offsets.reserve(num_values);
            const char * values_start = data;
            size_t offset = 0;
            for (size_t i = 0; i < num_values; ++i)
            {
                requireRemainingBytes(4);
                const UInt32 x = unalignedLoadLittleEndian<UInt32>(data);
                size_t len = 4 + size_t(x);
                requireRemainingBytes(len);
                offset += len;
                offsets.push_back(offset);
                data += len;
            }

            /// We have extra 4 bytes *before* each string, but StringConverter expects
            /// separator_bytes *after* each string (for a historical reason).
            /// So the chars start after the first length and end with the last string, without a separator after it.
            std::span<const char> chars;
            if (num_values)
                chars = std::span(values_start + 4, offset - 4);
            converter->convertColumn(chars, offsets.data(), /*separator_bytes*/ 4, num_values, col);
        }
    }
};

/// Which values of a `String` page are beyond the threshold of a `TopKStringBound`. After a `WINDOW` of values with none
/// beyond it (e.g. values in the order of the sort), the checks pause until the next refresh.
struct TopKStringBoundChecker
{
    static constexpr size_t REFRESH_INTERVAL = 4096;
    static constexpr size_t WINDOW = 256;

    const TopKStringBound * bound;
    TopKStringBound::Snapshot snapshot;
    bool use_bound = false;
    size_t values_since_refresh = 0;
    size_t window_checked = 0;
    size_t window_replaced = 0;
    size_t replaced = 0;
    size_t bytes_skipped = 0;

    explicit TopKStringBoundChecker(const TopKStringBound * bound_) : bound(bound_) {}

    void start()
    {
        use_bound = bound->refresh(snapshot);
        values_since_refresh = 0;
        window_checked = 0;
        window_replaced = 0;
    }

    /// For every value that is appended.
    ALWAYS_INLINE bool replace(const char * data, size_t len)
    {
        if (++values_since_refresh == REFRESH_INTERVAL) [[unlikely]]
            start();
        if (!use_bound || len == 0)
            return false;
        bool res = bound->isBeyond(snapshot, data, len);
        window_replaced += res;
        if (++window_checked == WINDOW)
        {
            use_bound = window_replaced != 0;
            window_checked = 0;
            window_replaced = 0;
        }
        if (res)
        {
            ++replaced;
            bytes_skipped += len;
        }
        return res;
    }

    void flush()
    {
        if (!replaced)
            return;
        ProfileEvents::increment(ProfileEvents::ParquetTopKStringValuesReplaced, replaced);
        ProfileEvents::increment(ProfileEvents::ParquetTopKStringBytesSkipped, bytes_skipped);
        replaced = 0;
        bytes_skipped = 0;
    }
};

struct PlainStringDecoderWithTopKBound : public PlainStringDecoder
{
    TopKStringBoundChecker top_k_checker;

    PlainStringDecoderWithTopKBound(
        std::span<const char> data_, std::shared_ptr<StringConverter> converter_, const TopKStringBound * top_k_bound_)
        : PlainStringDecoder(data_, std::move(converter_), nullptr), top_k_checker(top_k_bound_) {}

    void decode(size_t num_values, IColumn & col, const UInt8 * filter, size_t filter_offset) override
    {
        if (!converter->isTrivial())
        {
            PlainStringDecoder::decode(num_values, col, filter, filter_offset);
            return;
        }

        auto & col_str = assert_cast<ColumnString &>(col);
        size_t to_reserve = filter ? countBytesInFilter(filter, filter_offset, filter_offset + num_values) : num_values;
        col_str.reserve(col_str.size() + to_reserve);

        top_k_checker.start();
        for (size_t i = 0; i < num_values; ++i)
        {
            requireRemainingBytes(4);
            UInt32 x = 0;
            memcpy(&x, data, 4);
            size_t len = 4 + size_t(x);
            requireRemainingBytes(len);
            if (!filter || filter[filter_offset + i])
            {
                if (top_k_checker.replace(data + 4, size_t(x)))
                    col_str.insertDefault();
                else
                    col_str.insertData(data + 4, size_t(x));
            }
            data += len;
        }
        top_k_checker.flush();
    }
};

template <typename T>
constexpr auto identity = [](T x) { return x; };

/// For values that go to a `FixedSizeConverter`, whose input is little-endian.
template <typename T>
constexpr auto to_little_endian = [](T x) { return toLittleEndian(x); };

struct DeltaBinaryPackedDecoder : public PageDecoder
{
    std::shared_ptr<FixedSizeConverter> converter;

    UInt64 values_per_block = 0;
    UInt64 miniblocks_per_block = 0;
    UInt64 total_values_remaining = 0;
    /// Do all arithmetic as unsigned to silently wrap on overflow (as DELTA_BINARY_PACKED wants).
    /// (Note: signed and unsigned integer addition are exactly the same operation, the only
    ///  difference is whether overflow is UB or not.)
    UInt64 current_value = 0;

    UInt64 min_delta = 0;
    const UInt8 * miniblock_bit_widths = nullptr;
    size_t miniblock_idx = 0; // within block
    /// Initially set to 1 as a special case to report the first value.
    size_t miniblock_values_remaining = 1;
    /// Bit-packed deltas of the current miniblock, its end, and the position of the next delta in bits.
    const UInt8 * miniblock_data = nullptr;
    const UInt8 * miniblock_end = nullptr;
    size_t miniblock_bit_offset = 0;

    PODArray<UInt64> temp_values;
    /// Destination of the values skipped by a filter in `decode`. It must not alias `temp_values`,
    /// which holds the values that pass the filter until they are converted.
    UInt64 skipped_value = 0;

    /// `max_values` is the number of values in the page; the number of encoded values can't be greater.
    DeltaBinaryPackedDecoder(std::span<const char> data_, std::shared_ptr<FixedSizeConverter> converter_, size_t max_values)
        : PageDecoder(data_), converter(std::move(converter_))
    {
        /// From https://parquet.apache.org/docs/file-format/data-pages/encodings/ :
        ///
        /// Delta encoding consists of a header followed by blocks of delta encoded values binary
        /// packed. Each block is made of miniblocks, each of them binary packed with its own bit width.
        ///
        /// The header is defined as follows:
        /// <block size in values> <number of miniblocks in a block> <total value count> <first value>
        ///  * the block size is a multiple of 128; it is stored as a ULEB128 int
        ///  * the miniblock count per block is a divisor of the block size such that their
        ///    quotient, the number of values in a miniblock, is a multiple of 32; it is stored as a
        ///    ULEB128 int
        ///  * the total value count is stored as a ULEB128 int
        ///  * the first value is stored as a zigzag ULEB128 int

        data = readVarUInt(values_per_block, data, end - data);
        data = readVarUInt(miniblocks_per_block, data, end - data);
        data = readVarUInt(total_values_remaining, data, end - data);
        data = readVarUInt(current_value, data, end - data);
        current_value = UInt64(decodeZigZag(current_value));

        /// The block size and the number of miniblocks are 32-bit in other implementations, and larger values would
        /// overflow the size calculations below.
        if (values_per_block == 0 || values_per_block > std::numeric_limits<UInt32>::max() || values_per_block % 128 != 0
            || miniblocks_per_block == 0 || values_per_block % miniblocks_per_block != 0 || values_per_block / miniblocks_per_block % 32 != 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid DELTA_BINARY_PACKED header");

        /// The size of a miniblock in bits is computed as the number of values times the bit width
        /// (at most 64). Bounding the block size keeps it from overflowing on corrupted data.
        if (values_per_block > UInt64(std::numeric_limits<Int32>::max()))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid DELTA_BINARY_PACKED block size: {}", values_per_block);

        /// The byte array decoders allocate memory for all values in advance, and the check below is not enough:
        /// with zero bit widths, a few bytes can encode a huge number of values.
        if (total_values_remaining > max_values)
            throw Exception(ErrorCodes::INCORRECT_DATA, "DELTA_BINARY_PACKED header claims {} values, but the page has only {} values", total_values_remaining, max_values);

        /// Sanity-check total_values_remaining to avoid huge memory allocations from corrupted data.
        /// Each block requires at least miniblocks_per_block bytes (for the bit-width array) plus
        /// 1 byte for min_delta varint. Even with 0-bit encoding (all identical deltas), this is
        /// the minimum. The first value is encoded separately, so +1.
        size_t remaining_bytes = end - data;
        size_t min_bytes_per_block = miniblocks_per_block + 1;
        size_t max_blocks = remaining_bytes / min_bytes_per_block;
        size_t max_encoded_values = 0;
        if (common::mulOverflow(max_blocks, values_per_block, max_encoded_values) || common::addOverflow(max_encoded_values, size_t(1), max_encoded_values))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid DELTA_BINARY_PACKED header: too large block size {}", values_per_block);
        if (total_values_remaining > max_encoded_values)
            throw Exception(ErrorCodes::INCORRECT_DATA, "DELTA_BINARY_PACKED header claims {} values but data can contain at most {}", total_values_remaining, max_encoded_values);
    }

    void nextBlock()
    {
        /// From https://parquet.apache.org/docs/file-format/data-pages/encodings/ :
        ///
        /// Each block contains
        /// <min delta> <list of bitwidths of miniblocks> <miniblocks>
        ///  * the min delta is a zigzag ULEB128 int (we compute a minimum as we need positive
        ///    integers for bit packing)
        ///  * the bitwidth of each block is stored as a byte
        ///  * each miniblock is a list of bit packed ints according to the bit width stored at the
        ///    beginning of the block

        data = readVarUInt(min_delta, data, end - data);
        min_delta = UInt64(decodeZigZag(min_delta));
        requireRemainingBytes(miniblocks_per_block);
        miniblock_bit_widths = reinterpret_cast<const UInt8 *>(data);
        data += miniblocks_per_block;
        miniblock_idx = 0;
    }

    void nextMiniblock()
    {
        ++miniblock_idx;
        if (miniblock_idx >= miniblocks_per_block || miniblock_bit_widths == nullptr)
            nextBlock();
        chassert(miniblock_idx < miniblocks_per_block);

        /// Larger bit widths are not supported by the unpacking routine, which would leave the output uninitialized.
        /// Without a converter (lengths in `DeltaByteArrayDecoder`), the values are decoded as `UInt64`.
        const size_t max_bit_width = converter ? converter->input_size * 8 : 64;
        if (miniblock_bit_widths[miniblock_idx] > max_bit_width)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid DELTA_BINARY_PACKED miniblock bit width: {}", int(miniblock_bit_widths[miniblock_idx]));

        const size_t bit_width = miniblock_bit_widths[miniblock_idx];
        miniblock_values_remaining = values_per_block / miniblocks_per_block;
        size_t available = size_t(end - data);
        size_t bytes = 0;

        /// Tolerate missing padding at the end of the last block.
        /// The Parquet spec requires zero-padding the last block to the full block size,
        /// but some writers (e.g. parquet-go) only write bytes for the actual values.
        /// The missing bytes correspond to padding values beyond total_values_remaining
        /// that would never be read by decodeImpl, so we reduce the miniblock's readable
        /// value count to match the available data.
        /// The comparison is in values, so that a huge block size in a corrupted header
        /// cannot overflow the size of the miniblock in bytes.
        if (bit_width > 0 && miniblock_values_remaining > available * 8 / bit_width)
        {
            miniblock_values_remaining = available * 8 / bit_width;
            if (!miniblock_values_remaining)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of page data in DELTA_BINARY_PACKED miniblock");
            bytes = available;
        }
        else
        {
            bytes = (miniblock_values_remaining * bit_width + 7) / 8;
        }

        miniblock_data = reinterpret_cast<const UInt8 *>(data);
        miniblock_end = miniblock_data + bytes;
        miniblock_bit_offset = 0;
        data += bytes;
    }

    void skip(size_t num_values) override
    {
        /// Temporary buffer for decoding deltas (needed for updating current_value, can't skip).
        size_t num_u64s = converter->input_size == 4 ? (num_values + 1) / 2 : num_values;
        temp_values.resize(num_u64s);
        char * to = reinterpret_cast<char *>(temp_values.data());

        switch (converter->input_size)
        {
            case 4: decodeImpl<UInt32>(num_values, to, to_little_endian<UInt32>); break;
            case 8: decodeImpl<UInt64>(num_values, to, to_little_endian<UInt64>); break;
            default: chassert(false);
        }
    }

    void decode(size_t num_values, IColumn & col, const UInt8 * filter, size_t filter_offset) override
    {
        if (!filter)
        {
            decodeImplFull(num_values, col);
            return;
        }
        size_t value_size = converter->input_size;
        size_t pass_count = countBytesInFilter(filter, filter_offset, filter_offset + num_values);
        if (pass_count == 0)
        {
            skip(num_values);
            return;
        }
        bool direct = converter->isTrivial();
        char * to = nullptr;
        if (direct)
        {
            auto to_span = col.insertRawUninitialized(pass_count);
            to = to_span.data();
        }
        else
        {
            size_t num_u64s = value_size == 4 ? (pass_count + 1) / 2 : pass_count;
            temp_values.resize(std::max(num_u64s, size_t(1)));
            to = reinterpret_cast<char *>(temp_values.data());
        }
        char * skip_buf = reinterpret_cast<char *>(&skipped_value);
        size_t out_idx = 0;
        for (size_t i = 0; i < num_values; ++i)
        {
            char * out_ptr = filter[filter_offset + i] ? (to + out_idx * value_size) : skip_buf;
            if (value_size == 4)
                decodeImpl<UInt32>(1, out_ptr, to_little_endian<UInt32>);
            else
                decodeImpl<UInt64>(1, out_ptr, to_little_endian<UInt64>);
            if (filter[filter_offset + i])
                ++out_idx;
        }
        if (!direct && to)
            converter->convertColumn(std::span(to, pass_count * value_size), pass_count, col);
    }

    void decodeImplFull(size_t num_values, IColumn & col)
    {
        bool direct = converter->isTrivial();
        char * to = nullptr;
        if (direct)
        {
            auto to_span = col.insertRawUninitialized(num_values);
            chassert(to_span.size() == num_values * converter->input_size);
            to = to_span.data();
        }
        else
        {
            size_t num_u64s = converter->input_size == 4 ? (num_values + 1) / 2 : num_values;
            temp_values.resize(num_u64s);
            to = reinterpret_cast<char *>(temp_values.data());
        }

        switch (converter->input_size)
        {
            case 4: decodeImpl<UInt32>(num_values, to, to_little_endian<UInt32>); break;
            case 8: decodeImpl<UInt64>(num_values, to, to_little_endian<UInt64>); break;
            default: chassert(false);
        }

        if (!direct)
            converter->convertColumn(std::span(to, num_values * converter->input_size), num_values, col);
    }

    template <typename T, typename F>
    NO_SANITIZE_UNSIGNED_OVERFLOW
    void decodeImpl(size_t num_values, char * out_bytes, F func)
    {
        if (total_values_remaining < num_values)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Trying to read past total number of values in DELTA_BINARY_PACKED encoding");
        /// Nothing to write. Returning early is important: the output buffer may have zero size,
        /// and the first-value special case below would write through it.
        if (num_values == 0)
            return;
        total_values_remaining -= num_values;

        T * out_values = reinterpret_cast<T *>(out_bytes);

        /// The very first value needs special treatment because it has no corresponding delta.
        if (!miniblock_bit_widths && miniblock_values_remaining)
        {
            *out_values = func(T(current_value));
            ++out_values;
            num_values -= 1;
            miniblock_values_remaining -= 1;
        }

        while (num_values)
        {
            if (!miniblock_values_remaining)
                nextMiniblock();

            size_t n = std::min(num_values, miniblock_values_remaining);
            num_values -= n;
            miniblock_values_remaining -= n;

            size_t bits_per_delta = miniblock_bit_widths[miniblock_idx];
            if (bits_per_delta > sizeof(T) * 8)
                throw Exception(ErrorCodes::INCORRECT_DATA, "DELTA_BINARY_PACKED bit width {} is too big for {}-byte values", bits_per_delta, sizeof(T));
            /// `nextMiniblock` made sure that all `miniblock_values_remaining` values fit in the miniblock.
            unpackBits(miniblock_data, miniblock_end, miniblock_bit_offset, bits_per_delta, out_values, n);
            miniblock_bit_offset += n * bits_per_delta;

            /// Locals, because `out_values` may alias the members.
            UInt64 value = current_value;
            const UInt64 delta_base = min_delta;
            for (size_t i = 0; i < n; ++i)
            {
                value += delta_base + UInt64(*out_values);
                *out_values = func(T(value));
                ++out_values;
            }
            current_value = value;
        }
    }
};

struct DeltaLengthByteArrayDecoder : public PageDecoder
{
    std::shared_ptr<StringConverter> converter;
    /// See PageDecoderInfo::makeDecoder. Used only when the converter is trivial.
    const StringValueFilter * value_filter = nullptr;

    PaddedPODArray<UInt64> offsets;
    size_t idx = 0;

    DeltaLengthByteArrayDecoder(
        std::span<const char> data_, size_t max_values, std::shared_ptr<StringConverter> converter_, const StringValueFilter * value_filter_)
        : PageDecoder(data_), converter(std::move(converter_)), value_filter(value_filter_)
    {
        /// Decode all lengths in advance because otherwise there's no way to tell where chars start.
        DeltaBinaryPackedDecoder lengths_decoder(data_, nullptr, max_values);
        offsets.resize(lengths_decoder.total_values_remaining);
        UInt64 last_offset = 0;
        lengths_decoder.decodeImpl<UInt64>(
            lengths_decoder.total_values_remaining, reinterpret_cast<char *>(offsets.data()),
            [&](UInt64 len)
            {
                if (common::addOverflow(last_offset, len, last_offset))
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Overflow in lengths in DELTA_LENGTH_BYTE_ARRAY data");
                return last_offset;
            });
        chassert(lengths_decoder.end == end);
        data = lengths_decoder.data;
        requireRemainingBytes(last_offset);
    }

    void skip(size_t num_values) override
    {
        if (num_values > offsets.size() - idx)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too few values in page");
        idx += num_values;
    }

    void decode(size_t num_values, IColumn & col, const UInt8 * filter, size_t filter_offset) override
    {
        if (num_values > offsets.size() - idx)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too few values in page");
        /// The result of `isTrivial` is saved into a variable (instead of calling it twice) so that the
        /// static analyzer can see that `filter` is non-null in the non-trivial branch below.
        const bool trivial_converter = converter->isTrivial();
        const StringValueFilter * active_value_filter
            = value_filter && value_filter->isEnabled() && trivial_converter ? value_filter : nullptr;
        if (!filter && !active_value_filter)
        {
            converter->convertColumn(std::span(data, end - data), offsets.data() + idx, /*separator_bytes*/ 0, num_values, col);
            idx += num_values;
            return;
        }
        if (trivial_converter)
        {
            auto & col_str = assert_cast<ColumnString &>(col);
            const UInt64 * off = offsets.data() + idx;
            size_t prev = idx ? off[-1] : 0;
            size_t values_checked = 0;
            size_t values_replaced = 0;
            size_t bytes_skipped = 0;
            for (size_t i = 0; i < num_values; ++i)
            {
                size_t len = off[i] - prev;
                if (!filter || filter[filter_offset + i])
                {
                    if (active_value_filter)
                    {
                        /// Values that do not match the string filter from PREWHERE are decoded
                        /// as empty strings (an empty string never matches the filter).
                        ++values_checked;
                        if (len != 0 && active_value_filter->match(data + prev, len))
                        {
                            col_str.insertData(data + prev, len);
                        }
                        else
                        {
                            col_str.insertDefault();
                            ++values_replaced;
                            bytes_skipped += len;
                        }
                        if (values_checked == StringValueFilter::MAX_VALUES_BETWEEN_STATS_UPDATES)
                        {
                            active_value_filter->updateStats(values_checked, values_replaced, bytes_skipped);
                            values_checked = 0;
                            values_replaced = 0;
                            bytes_skipped = 0;
                            if (!active_value_filter->isEnabled())
                                active_value_filter = nullptr;
                        }
                    }
                    else
                    {
                        col_str.insertData(data + prev, len);
                    }
                }
                prev = off[i];
            }
            if (active_value_filter)
                active_value_filter->updateStats(values_checked, values_replaced, bytes_skipped);
        }
        else
        {
            PaddedPODArray<char> chars_buf;
            IColumn::Offsets out_offsets;
            size_t num_pass = countBytesInFilter(filter, filter_offset, filter_offset + num_values);
            if (num_pass == 0)
            {
                idx += num_values;
                return;
            }
            const UInt64 * off = offsets.data() + idx;
            size_t prev = idx ? off[-1] : 0;
            for (size_t i = 0; i < num_values; ++i)
            {
                size_t len = off[i] - prev;
                if (filter[filter_offset + i])
                {
                    size_t o = chars_buf.size();
                    chars_buf.insert(chars_buf.end(), data + prev, data + off[i]);
                    out_offsets.push_back(o + len);
                }
                prev = off[i];
            }
            converter->convertColumn(std::span(chars_buf.data(), chars_buf.size()), out_offsets.data(), /*separator_bytes*/ 0, num_pass, col);
        }
        idx += num_values;
    }
};

struct DeltaLengthByteArrayDecoderWithTopKBound : public DeltaLengthByteArrayDecoder
{
    TopKStringBoundChecker top_k_checker;

    DeltaLengthByteArrayDecoderWithTopKBound(
        std::span<const char> data_, size_t max_values, std::shared_ptr<StringConverter> converter_, const TopKStringBound * top_k_bound_)
        : DeltaLengthByteArrayDecoder(data_, max_values, std::move(converter_), nullptr), top_k_checker(top_k_bound_) {}

    void decode(size_t num_values, IColumn & col, const UInt8 * filter, size_t filter_offset) override
    {
        if (!converter->isTrivial())
        {
            DeltaLengthByteArrayDecoder::decode(num_values, col, filter, filter_offset);
            return;
        }
        if (num_values > offsets.size() - idx)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too few values in page");
        auto & col_str = assert_cast<ColumnString &>(col);
        const UInt64 * off = offsets.data() + idx;
        size_t prev = idx ? off[-1] : 0;
        top_k_checker.start();
        for (size_t i = 0; i < num_values; ++i)
        {
            size_t len = off[i] - prev;
            if (!filter || filter[filter_offset + i])
            {
                if (top_k_checker.replace(data + prev, len))
                    col_str.insertDefault();
                else
                    col_str.insertData(data + prev, len);
            }
            prev = off[i];
        }
        top_k_checker.flush();
        idx += num_values;
    }
};

struct DeltaByteArrayDecoder : public PageDecoder
{
    /// This encoding is applicable for both BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY.
    std::shared_ptr<StringConverter> string_converter;
    std::shared_ptr<FixedSizeConverter> fixed_size_converter;
    /// See PageDecoderInfo::makeDecoder. Used only for BYTE_ARRAY when the converter is trivial.
    const StringValueFilter * value_filter = nullptr;

    PaddedPODArray<UInt64> prefixes;
    PaddedPODArray<UInt64> suffixes;

    size_t idx = 0;
    String current_value;

    MutableColumnPtr temp_column;
    PaddedPODArray<char> temp_buffer;

    DeltaByteArrayDecoder(
        std::span<const char> data_,
        size_t max_values,
        std::shared_ptr<StringConverter> string_converter_,
        std::shared_ptr<FixedSizeConverter> fixed_size_converter_,
        const StringValueFilter * value_filter_)
        : PageDecoder(data_)
        , string_converter(std::move(string_converter_))
        , fixed_size_converter(fixed_size_converter_)
        , value_filter(value_filter_)
    {
        /// Not a loop over `{&prefixes, &suffixes}`: with `-fstrict-vtable-pointers`, clang deletes the second iteration
        /// of such a loop, see https://github.com/llvm/llvm-project/issues/247718
        decodeLengths(prefixes, max_values);
        decodeLengths(suffixes, max_values);

        if (prefixes.size() != suffixes.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Value count mismatch in DELTA_BYTE_ARRAY headers");
    }

    void decodeLengths(PaddedPODArray<UInt64> & lengths, size_t max_values)
    {
        DeltaBinaryPackedDecoder decoder(std::span(data, end - data), nullptr, max_values);
        lengths.resize(decoder.total_values_remaining);
        decoder.decodeImpl<UInt64>(decoder.total_values_remaining, reinterpret_cast<char *>(lengths.data()), identity<UInt64>);
        data = decoder.data;
    }

    void skip(size_t num_values) override
    {
        if (fixed_size_converter)
            decodeImpl<true, true>(num_values, nullptr, nullptr, nullptr, 0, nullptr);
        else
            decodeImpl<true, false>(num_values, nullptr, nullptr, nullptr, 0, nullptr);
    }

    void decode(size_t num_values, IColumn & col, const UInt8 * filter, size_t filter_offset) override
    {
        if (fixed_size_converter)
        {
            size_t pass_count = num_values;
            if (filter)
            {
                pass_count = countBytesInFilter(filter, filter_offset, filter_offset + num_values);
                if (pass_count == 0)
                {
                    decodeImpl<true, true>(num_values, nullptr, nullptr, nullptr, 0, nullptr);
                    return;
                }
            }
            bool direct = fixed_size_converter->isTrivial();
            size_t value_size = fixed_size_converter->input_size;
            std::span<char> to;
            if (direct)
            {
                to = col.insertRawUninitialized(pass_count);
                chassert(to.size() == pass_count * value_size);
            }
            else
            {
                temp_buffer.resize(pass_count * value_size);
                to = std::span(temp_buffer.data(), temp_buffer.size());
            }

            decodeImpl<false, true>(num_values, nullptr, to.data(), filter, filter_offset, nullptr);

            if (!direct)
                fixed_size_converter->convertColumn(to, pass_count, col);
        }
        else
        {
            /// The full values are reconstructed anyway (each one is a prefix of the previous one and a suffix),
            /// but the values that do not match the string filter from PREWHERE are not materialized.
            const StringValueFilter * active_value_filter
                = value_filter && value_filter->isEnabled() && string_converter->isTrivial() ? value_filter : nullptr;
            if (!filter)
            {
                bool direct = string_converter->isTrivial();
                ColumnString * col_str = nullptr;
                if (direct)
                    col_str = assert_cast<ColumnString *>(&col);
                else
                {
                    if (!temp_column)
                        temp_column = ColumnString::create();
                    col_str = assert_cast<ColumnString *>(temp_column.get());
                    col_str->getOffsets().clear();
                    col_str->getChars().clear();
                }
                size_t initial_size = col_str->size();
                col_str->reserve(initial_size + num_values);
                decodeImpl<false, false>(num_values, col_str, nullptr, nullptr, 0, active_value_filter);
                chassert(col_str->size() == initial_size + num_values);
                if (!direct)
                    string_converter->convertColumn(std::span(reinterpret_cast<char *>(col_str->getChars().data()), col_str->getChars().size()), col_str->getOffsets().data(), /*separator_bytes*/ 0, num_values, col);
                return;
            }
            size_t pass_count = countBytesInFilter(filter, filter_offset, filter_offset + num_values);
            if (pass_count == 0)
            {
                decodeImpl<true, false>(num_values, nullptr, nullptr, nullptr, 0, nullptr);
                return;
            }
            bool direct = string_converter->isTrivial();
            ColumnString * col_str = nullptr;
            if (direct)
                col_str = assert_cast<ColumnString *>(&col);
            else
            {
                /// The destination column is not a ColumnString in this case (e.g. it is a
                /// ColumnDecimal for a BYTE_ARRAY Decimal), so decode into a temporary string
                /// column and convert, the same way the unfiltered path above does it.
                if (!temp_column)
                    temp_column = ColumnString::create();
                col_str = assert_cast<ColumnString *>(temp_column.get());
                col_str->getOffsets().clear();
                col_str->getChars().clear();
            }
            col_str->reserve(col_str->size() + pass_count);
            decodeImpl<false, false>(num_values, col_str, nullptr, filter, filter_offset, active_value_filter);
            if (!direct)
                string_converter->convertColumn(std::span(reinterpret_cast<char *>(col_str->getChars().data()), col_str->getChars().size()), col_str->getOffsets().data(), /*separator_bytes*/ 0, pass_count, col);
        }
    }

    template <bool skip, bool is_fixed_size, bool with_top_k = false>
    void decodeImpl(
        size_t num_values,
        ColumnString * out_str,
        char * out_fixed_size,
        const UInt8 * filter,
        size_t filter_offset,
        const StringValueFilter * active_value_filter,
        TopKStringBoundChecker * top_k_checker = nullptr)
    {
        if (num_values > prefixes.size() - idx)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too few values in page");
        size_t fixed_size = is_fixed_size ? fixed_size_converter->input_size : 0;
        size_t values_checked = 0;
        size_t values_replaced = 0;
        size_t bytes_skipped = 0;

        for (size_t i = 0; i < num_values; ++i)
        {
            if (prefixes[idx] > current_value.size())
                throw Exception(ErrorCodes::INCORRECT_DATA, "DELTA_BYTE_ARRAY too long");
            current_value.resize(prefixes[idx]);
            requireRemainingBytes(suffixes[idx]);
            current_value.append(data, suffixes[idx]);
            data += suffixes[idx];
            ++idx;

            bool do_append = !skip && (!filter || filter[filter_offset + i]);

            if constexpr (is_fixed_size)
            {
                if (current_value.size() != fixed_size)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected fixed string size in DELTA_BYTE_ARRAY");

                if (do_append)
                {
                    memcpy(out_fixed_size, current_value.data(), fixed_size);
                    out_fixed_size += fixed_size;
                }
            }
            else if (do_append)
            {
                if constexpr (with_top_k)
                {
                    if (top_k_checker->replace(current_value.data(), current_value.size()))
                        out_str->insertDefault();
                    else
                        out_str->insertData(current_value.data(), current_value.size());
                }
                else if (active_value_filter)
                {
                    /// Values that do not match the string filter from PREWHERE are decoded
                    /// as empty strings (an empty string never matches the filter).
                    ++values_checked;
                    if (!current_value.empty() && active_value_filter->match(current_value.data(), current_value.size()))
                    {
                        out_str->insertData(current_value.data(), current_value.size());
                    }
                    else
                    {
                        out_str->insertDefault();
                        ++values_replaced;
                        bytes_skipped += current_value.size();
                    }
                    if (values_checked == StringValueFilter::MAX_VALUES_BETWEEN_STATS_UPDATES)
                    {
                        active_value_filter->updateStats(values_checked, values_replaced, bytes_skipped);
                        values_checked = 0;
                        values_replaced = 0;
                        bytes_skipped = 0;
                        if (!active_value_filter->isEnabled())
                            active_value_filter = nullptr;
                    }
                }
                else
                {
                    out_str->insertData(current_value.data(), current_value.size());
                }
            }
        }

        if (active_value_filter)
            active_value_filter->updateStats(values_checked, values_replaced, bytes_skipped);
    }
};

struct DeltaByteArrayDecoderWithTopKBound : public DeltaByteArrayDecoder
{
    TopKStringBoundChecker top_k_checker;

    DeltaByteArrayDecoderWithTopKBound(
        std::span<const char> data_, size_t max_values, std::shared_ptr<StringConverter> string_converter_, const TopKStringBound * top_k_bound_)
        : DeltaByteArrayDecoder(data_, max_values, std::move(string_converter_), nullptr, nullptr), top_k_checker(top_k_bound_) {}

    void decode(size_t num_values, IColumn & col, const UInt8 * filter, size_t filter_offset) override
    {
        if (!string_converter->isTrivial())
        {
            DeltaByteArrayDecoder::decode(num_values, col, filter, filter_offset);
            return;
        }
        size_t pass_count = num_values;
        if (filter)
        {
            pass_count = countBytesInFilter(filter, filter_offset, filter_offset + num_values);
            if (pass_count == 0)
            {
                decodeImpl<true, false>(num_values, nullptr, nullptr, nullptr, 0, nullptr);
                return;
            }
        }
        auto & col_str = assert_cast<ColumnString &>(col);
        col_str.reserve(col_str.size() + pass_count);
        top_k_checker.start();
        decodeImpl<false, false, true>(num_values, &col_str, nullptr, filter, filter_offset, nullptr, &top_k_checker);
        top_k_checker.flush();
    }
};

struct ByteStreamSplitDecoder : public PageDecoder
{
    std::shared_ptr<FixedSizeConverter> converter;
    size_t stream_size = 0;

    PaddedPODArray<char> temp_buffer;

    ByteStreamSplitDecoder(std::span<const char> data_, std::shared_ptr<FixedSizeConverter> converter_) : PageDecoder(data_), converter(std::move(converter_))
    {
        if (data_.size() % converter->input_size != 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "BYTE_STREAM_SPLIT data size not divisible by element size");
        stream_size = data_.size() / converter->input_size;
        /// Point [data, end) to the first stream.
        end = data + stream_size;
    }

    void skip(size_t num_values) override
    {
        requireRemainingBytes(num_values);
        data += num_values;
    }

    void decode(size_t num_values, IColumn & col, const UInt8 * filter, size_t filter_offset) override
    {
        size_t num_streams = converter->input_size;

        if (!filter)
        {
            decodeNoFilter(num_values, col, num_streams);
            return;
        }
        size_t pass_count = countBytesInFilter(filter, filter_offset, filter_offset + num_values);
        if (pass_count == 0)
        {
            skip(num_values);
            return;
        }
        bool direct = converter->isTrivial();
        temp_buffer.resize(num_values * num_streams);
        char * to = temp_buffer.data();
        requireRemainingBytes(num_values);
        byteStreamSplitDecode(
            reinterpret_cast<const UInt8 *>(data), num_streams, num_values, stream_size, reinterpret_cast<UInt8 *>(to));
        data += num_values;
        size_t out_idx = 0;
        for (size_t i = 0; i < num_values; ++i)
        {
            if (filter[filter_offset + i])
            {
                for (size_t stream = 0; stream < num_streams; ++stream)
                    to[out_idx * num_streams + stream] = to[i * num_streams + stream];
                ++out_idx;
            }
        }
        if (direct)
        {
            auto span = col.insertRawUninitialized(pass_count);
            memcpy(span.data(), to, pass_count * num_streams);
        }
        else
            converter->convertColumn(std::span(to, pass_count * num_streams), pass_count, col);
    }

    void decodeNoFilter(size_t num_values, IColumn & col, size_t num_streams)
    {
        bool direct = converter->isTrivial();
        char * to = nullptr;
        if (direct)
        {
            auto span = col.insertRawUninitialized(num_values);
            chassert(span.size() == num_values * num_streams);
            to = span.data();
        }
        else
        {
            temp_buffer.resize(num_values * num_streams);
            to = temp_buffer.data();
        }

        requireRemainingBytes(num_values);

        /// De-interleave the byte streams back into values.
        byteStreamSplitDecode(
            reinterpret_cast<const UInt8 *>(data), num_streams, num_values, stream_size, reinterpret_cast<UInt8 *>(to));
        data += num_values;

        if (!direct)
            converter->convertColumn(std::span(to, num_values * num_streams), num_values, col);
    }
};


bool PageDecoderInfo::canReadDirectlyIntoColumn(parq::Encoding::type encoding, size_t num_values, IColumn & col, std::span<char> & out) const
{
    if (encoding == parq::Encoding::PLAIN && fixed_size_converter && physical_type != parq::Type::BOOLEAN && fixed_size_converter->isTrivial())
    {
        chassert(col.sizeOfValueIfFixed() == fixed_size_converter->input_size);
        out = col.insertRawUninitialized(num_values);
        return true;
    }
    return false;
}

bool PageDecoderInfo::decodeField(std::span<const char> data, bool is_max, const IDataType & decoded_type, const IDataType & final_output_type, Field & out) const
{
    if (!allow_stats)
        return true;

    std::optional<Field> field;
    if (fixed_size_converter)
        field = fixed_size_converter->convertField(data, is_max);
    else if (string_converter)
        field = string_converter->convertField(data, is_max);
    else
        chassert(false);

    /// The converter couldn't produce a usable bound (e.g. NaN); leave `out` unchanged.
    if (!field.has_value())
        return true;

    if (field->isNull())
        return false;

    if (cast_stats_to_output_type)
    {
        /// `convert_inexact_floats` opts into rounding Float64 to nearest Float32, matching the
        /// castColumn that is applied to the values; it doesn't affect the other allowed
        /// conversions (Decimal/DateTime64 rescaling).
        *field = tryConvertFieldToType(*field, final_output_type, &decoded_type, /*format_settings=*/ {}, /*strict=*/ false, /*convert_inexact_floats=*/ true);

        /// Conversion failed, e.g. the value overflows the output type. Leaving the bound at
        /// infinity is always safe.
        if (field->isNull())
            return true;
    }

    out = std::move(*field);
    return true;
}

bool PageDecoderInfo::statsInverted(std::span<const char> min, std::span<const char> max) const
{
    return allow_stats && fixed_size_converter && fixed_size_converter->statsInverted(min, max);
}

std::unique_ptr<PageDecoder> PageDecoderInfo::makeDecoder(
    parq::Encoding::type encoding, std::span<const char> data, size_t num_values, const StringValueFilter * string_value_filter,
    const TopKStringBound * top_k_bound) const
{
    switch (encoding)
    {
        case parq::Encoding::PLAIN:
            switch (physical_type)
            {
                case parq::Type::INT32:
                case parq::Type::INT64:
                case parq::Type::INT96:
                case parq::Type::FLOAT:
                case parq::Type::DOUBLE:
                case parq::Type::FIXED_LEN_BYTE_ARRAY:
                    return std::make_unique<PlainFixedSizeDecoder>(data, fixed_size_converter);
                case parq::Type::BYTE_ARRAY:
                    if (top_k_bound)
                        return std::make_unique<PlainStringDecoderWithTopKBound>(data, string_converter, top_k_bound);
                    return std::make_unique<PlainStringDecoder>(data, string_converter, string_value_filter);
                case parq::Type::BOOLEAN:
                    return std::make_unique<PlainBooleanDecoder>(data, fixed_size_converter);
                //default: break;
            }
            break;
        case parq::Encoding::RLE:
            switch (physical_type)
            {
                case parq::Type::BOOLEAN:
                    return std::make_unique<BitPackedRLEDecoder<UInt8>>(data, 2, /*has_header_byte=*/ false, /*has_length_bytes=*/ true);
                default: break;
            }
            break;
        case parq::Encoding::BIT_PACKED: throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected BIT_PACKED encoding for values");
        case parq::Encoding::DELTA_BINARY_PACKED:
            switch (physical_type)
            {
                case parq::Type::INT32:
                case parq::Type::INT64:
                    return std::make_unique<DeltaBinaryPackedDecoder>(data, fixed_size_converter, num_values);
                default: break;
            }
            break;
        case parq::Encoding::DELTA_LENGTH_BYTE_ARRAY:
            switch (physical_type)
            {
                case parq::Type::BYTE_ARRAY:
                    if (top_k_bound)
                        return std::make_unique<DeltaLengthByteArrayDecoderWithTopKBound>(data, num_values, string_converter, top_k_bound);
                    return std::make_unique<DeltaLengthByteArrayDecoder>(data, num_values, string_converter, string_value_filter);
                default: break;
            }
            break;
        case parq::Encoding::DELTA_BYTE_ARRAY:
            switch (physical_type)
            {
                case parq::Type::BYTE_ARRAY:
                case parq::Type::FIXED_LEN_BYTE_ARRAY:
                    if (top_k_bound && physical_type == parq::Type::BYTE_ARRAY)
                        return std::make_unique<DeltaByteArrayDecoderWithTopKBound>(data, num_values, string_converter, top_k_bound);
                    return std::make_unique<DeltaByteArrayDecoder>(
                        data, num_values, string_converter, fixed_size_converter, physical_type == parq::Type::BYTE_ARRAY ? string_value_filter : nullptr);
                default: break;
            }
            break;
        case parq::Encoding::BYTE_STREAM_SPLIT:
            /// Documentation says this encoding is only for FLOAT and DOUBLE, but arrow supports
            /// any fixed-size types, so we do the same just in case.
            if (fixed_size_converter)
                return std::make_unique<ByteStreamSplitDecoder>(data, fixed_size_converter);
            break;
        case parq::Encoding::ALP:
            if (physical_type == parq::Type::FLOAT || physical_type == parq::Type::DOUBLE)
                return makeALPDecoder(physical_type, data, fixed_size_converter);
            break;
        default: throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected page encoding: {}", thriftToString(encoding));
    }

    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected encoding {} for type {}", thriftToString(encoding), thriftToString(physical_type));
}

void decodeRepOrDefLevels(parq::Encoding::type encoding, UInt8 max, size_t num_values, std::span<const char> data, PaddedPODArray<UInt8> & out, size_t * out_num_zeros)
{
    if (max == 0)
    {
        /// All levels are implicitly 0, and `out` is left empty.
        if (out_num_zeros)
            *out_num_zeros += num_values;
        return;
    }
    switch (encoding)
    {
        case parq::Encoding::RLE:
        {
            BitPackedRLEDecoder<UInt8> decoder(data, size_t(max) + 1, /*has_header_byte=*/ false);
            if (out_num_zeros)
                decoder.decodeArrayCountingZeros(num_values, out, *out_num_zeros);
            else
                decoder.decodeArray(num_values, out);
            break;
        }
        case parq::Encoding::BIT_PACKED:
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "BIT_PACKED levels not implemented");
        default: throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected repetition/definition levels encoding: {}", thriftToString(encoding));
    }
}

std::unique_ptr<PageDecoder> makeDictionaryIndicesDecoder(parq::Encoding::type encoding, size_t dictionary_size, std::span<const char> data)
{
    switch (encoding)
    {
        case parq::Encoding::RLE_DICTIONARY: return std::make_unique<BitPackedRLEDecoder<UInt32>>(data, dictionary_size, /*has_header_byte=*/ true);
        default: throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected dictionary indices encoding: {}", thriftToString(encoding));
    }
}


void Dictionary::reset()
{
    mode = Mode::Uninitialized;
    data = {};
    col.reset();
    /// Free the buffers without allocating: `shrink_to_fit` allocates, and this runs on cleanup paths.
    offsets = {};
    decompressed_buf = {};
    string_value_filter_mask = {};
    string_value_filter = nullptr;
    string_value_filter_rows_checked = 0;
    string_value_filter_rows_replaced = 0;
    string_value_filter_bytes_skipped = 0;
    top_k.reset();
    entry_mask = EntryMask::None;
}

bool Dictionary::isInitialized() const
{
    return mode != Mode::Uninitialized;
}

double Dictionary::getAverageValueSize() const
{
    switch (mode)
    {
        case Mode::FixedSize: return static_cast<double>(value_size);
        case Mode::StringPlain: return std::max(0., double(data.size()) / static_cast<double>(std::max(offsets.size(), 1uz)) - 4);
        case Mode::Column: return double(col->byteSize()) / static_cast<double>(std::max(col->size(), 1uz));
        case Mode::Uninitialized: break;
    }
    chassert(false);
    return 0;
}

size_t Dictionary::allocatedBytes() const
{
    return decompressed_buf.allocated_bytes() + offsets.allocated_bytes() + string_value_filter_mask.allocated_bytes()
        + (top_k ? top_k->mask.allocated_bytes() : 0)
        + (col ? col->allocatedBytes() : 0);
}

void Dictionary::decode(parq::Encoding::type encoding, const PageDecoderInfo & info, size_t num_values, std::span<const char> data_, const IDataType & raw_decoded_type)
{
    chassert(mode == Mode::Uninitialized);
    chassert(info.fixed_size_converter || info.string_converter);
    if (encoding == parq::Encoding::PLAIN_DICTIONARY)
        encoding = parq::Encoding::PLAIN;
    count = num_values;
    bool decode_generic = false;
    if (encoding != parq::Encoding::PLAIN)
    {
        /// Parquet supports only PLAIN encoding for dictionaries, but we support any encoding
        /// because it's easy (we need decode_generic code path anyway for ShortInt and Boolean).
        decode_generic = true;
    }
    else if (info.fixed_size_converter && info.fixed_size_converter->isTrivial())
    {
        /// No decoding needed, we'll be just copying bytes from dictionary page directly.
        mode = Mode::FixedSize;
        value_size = info.fixed_size_converter->input_size;
        data = data_;
    }
    else if (info.string_converter && info.string_converter->isTrivial())
    {
        mode = Mode::StringPlain;
        data = data_;

        offsets.resize(num_values);
        const char * ptr = data.data();
        const char * end = data.data() + data.size();
        for (size_t i = 0; i < num_values; ++i)
        {
            const UInt32 x = unalignedLoadLittleEndian<UInt32>(ptr); /// omitting range check because input is padded
            size_t len = 4 + size_t(x);
            if (len > size_t(end - ptr))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Encoded string is out of bounds");
            ptr += len;
            offsets[i] = static_cast<UInt32>(ptr - data.data());
        }
    }
    else
    {
        /// Values need to be converted, e.g. Decimal encoded as BYTE_ARRAY, or Int8 encoded as INT32.
        decode_generic = true;
    }

    if (decode_generic)
    {
        auto decoder = info.makeDecoder(encoding, data_, num_values);
        auto c = raw_decoded_type.createColumn();
        c->reserve(num_values);
        decoder->decode(num_values, *c, nullptr, 0);
        col = std::move(c);

        if (col->isFixedAndContiguous())
        {
            mode = Mode::FixedSize;
            value_size = col->sizeOfValueIfFixed();
            std::string_view s = col->getRawData();
            data = std::span(s.data(), s.size());
            chassert(data.size() == col->size() * value_size);
        }
        else
        {
            mode = Mode::Column;
        }
    }

    chassert(mode != Mode::Uninitialized);

    if (mode == Mode::FixedSize && data.size() != count * value_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Incorrect dictionary page size: {} != {} * {}", data.size(), count, value_size);
}

void Dictionary::initTopKMask(const TopKStringBound & bound)
{
    if (mode != Mode::StringPlain)
        return;
    chassert(entry_mask == EntryMask::None);
    top_k = std::make_unique<TopKMask>();
    top_k->bound = &bound;
    top_k->mask.resize_fill(count, 1);
    entry_mask = EntryMask::TopK;
}

void Dictionary::refreshTopKMask(const TopKStringBound & bound, size_t num_values)
{
    chassert(entry_mask == EntryMask::TopK);
    TopKMask & state = *top_k;
    chassert(mode == Mode::StringPlain && state.mask.size() == count);
    if (state.version != 0 && state.values_with_mask >= count && state.replaced_with_mask == 0)
    {
        entry_mask = EntryMask::None;
        return;
    }
    /// Meanwhile the older mask stays valid: the threshold only gets tighter.
    state.values_since_build += num_values;
    if (state.values_since_build < count)
        return;
    TopKStringBound::Snapshot snapshot;
    snapshot.version = state.version;
    if (!bound.refresh(snapshot) || snapshot.version == state.version)
        return;
    state.version = snapshot.version;
    state.values_since_build = 0;
    state.values_with_mask = 0;
    state.replaced_with_mask = 0;
    for (size_t i = 0; i < count; ++i)
    {
        size_t start = (i == 0 ? 0 : size_t(offsets[i - 1])) + 4;
        size_t end = offsets[i];
        state.mask[i] = end <= start || !bound.isBeyond(snapshot, data.data() + start, end - start);
    }
}

void Dictionary::buildStringValueFilterMask(const StringValueFilter & filter, size_t num_rows)
{
    /// Other modes are not used together with the filter: it is attached only when
    /// the string converter is trivial, see Reader::preparePrewhere.
    if (mode != Mode::StringPlain || count == 0)
        return;
    chassert(entry_mask == EntryMask::None);

    /// Every entry is expected to be referenced by this many rows, and the mask skips the data of
    /// a non-matching entry in all of them.
    const double rows_per_entry = std::max(1.0, double(num_rows) / double(count));

    string_value_filter = &filter;
    string_value_filter_mask.resize(count);
    size_t entries_checked = 0;
    size_t bytes_skipped = 0;
    for (size_t i = 0; i < count; ++i)
    {
        size_t start = offsets[ssize_t(i) - 1] + 4; // offsets[-1] is ok because of padding
        size_t len = offsets[i] - start;
        bool matches = len != 0 && filter.match(data.data() + start, len);
        string_value_filter_mask[i] = matches;

        ++entries_checked;
        if (!matches)
            bytes_skipped += len;

        if (entries_checked == StringValueFilter::MAX_VALUES_BETWEEN_STATS_UPDATES || i + 1 == count)
        {
            filter.updateStatsOfDictionaryEntries(entries_checked, size_t(double(bytes_skipped) * rows_per_entry));
            entries_checked = 0;
            bytes_skipped = 0;

            /// The mask would never be consulted, do not check the rest of the entries.
            if (!filter.isEnabled())
            {
                string_value_filter_mask.clear();
                string_value_filter_mask.shrink_to_fit();
                string_value_filter = nullptr;
                return;
            }
        }
    }
    entry_mask = EntryMask::StringValueFilter;
}

size_t Dictionary::decodedFootprintUpperBound(
    parq::CompressionCodec::type codec, parq::Encoding::type encoding, const PageDecoderInfo & info,
    size_t num_values, size_t page_payload_size, const IDataType & raw_decoded_type, bool builds_entry_mask)
{
    /// Mirror the mode selection in decode(). The decompressed page payload (`decompressed_buf`) is
    /// held for a compressed column chunk; on top of it the trivial fast paths add either nothing
    /// (FixedSize: `data` points into the buffer) or a UInt32 offset per value (StringPlain), while the
    /// generic path materializes a whole column (`col`). Keep this in sync with decode().
    if (encoding == parq::Encoding::PLAIN_DICTIONARY)
        encoding = parq::Encoding::PLAIN;

    /// Saturating arithmetic: on overflow report an unbounded footprint so the pruning path rejects the
    /// dictionary up front (full scan) instead of wrapping around to a small, unsafe bound.
    auto sat_add = [](size_t a, size_t b) -> size_t
    {
        size_t r = 0;
        return __builtin_add_overflow(a, b, &r) ? std::numeric_limits<size_t>::max() : r;
    };
    auto sat_mul = [](size_t a, size_t b) -> size_t
    {
        size_t r = 0;
        return __builtin_mul_overflow(a, b, &r) ? std::numeric_limits<size_t>::max() : r;
    };

    /// Sum of the *logical* payload sizes of the buffers decode() holds. This is turned into a true
    /// upper bound on allocatedBytes() below.
    ///
    /// The page payload counts only when the column chunk is compressed: only then does
    /// `Reader::decodeDictionaryPageImpl` decompress it into `decompressed_buf`, which decode() keeps
    /// alive. For an `UNCOMPRESSED` chunk `decompressed_buf` stays empty and `data` points straight into
    /// the prefetched page buffer (`dictionary_page_prefetch`), whose bytes are already charged to the
    /// pruning stage by `Prefetcher::startPrefetch`; counting them here again would double-count the
    /// page against the memory budget and reject dictionaries whose real incremental footprint fits it.
    /// The same reasoning applies to the compressed frame of a compressed chunk, which is why the caller
    /// passes the *decompressed* page size here and never the compressed one: the compressed bytes also
    /// live in the prefetch buffer, including in the (rare, but perfectly legal) case where the codec
    /// expands an incompressible page past its own payload.
    size_t logical = codec == parq::CompressionCodec::UNCOMPRESSED ? 0 : page_payload_size;

    if (encoding == parq::Encoding::PLAIN && info.fixed_size_converter && info.fixed_size_converter->isTrivial())
    {
        /// Mode::FixedSize: no per-entry allocation.
    }
    else if (encoding == parq::Encoding::PLAIN && info.string_converter && info.string_converter->isTrivial())
    {
        /// Mode::StringPlain: a UInt32 offset per value.
        logical = sat_add(logical, sat_mul(num_values, sizeof(UInt32)));
        /// The string filter from PREWHERE or the top-K bound adds a UInt8 mask per entry (`buildStringValueFilterMask`
        /// or `initTopKMask`, called only in this mode) while the pruning stage still holds the buffers above.
        if (builds_entry_mask)
            logical = sat_add(logical, num_values);
    }
    else
    {
        /// decode_generic: a fully materialized column of `num_values` decoded values (`col`) is built
        /// while `decompressed_buf` is still held.
        if (raw_decoded_type.haveMaximumSizeOfValue())
        {
            /// Fixed-size decoded types take `num_values * value_size` regardless of the page encoding.
            logical = sat_add(logical, sat_mul(num_values, raw_decoded_type.getMaximumSizeOfValueInMemory()));
        }
        else if (encoding == parq::Encoding::PLAIN)
        {
            /// Variable-size types (e.g. String) take a per-value offset plus a chars buffer. For the
            /// only in-spec (PLAIN) dictionary encoding each value is stored as a 4-byte length plus its
            /// raw bytes, so the decoded chars are no larger than the page payload, plus a per-value
            /// UInt64 offset.
            logical = sat_add(logical, sat_add(sat_mul(num_values, sizeof(UInt64)), page_payload_size));
        }
        else
        {
            /// Non-PLAIN encodings of a variable-size type (e.g. DELTA_BYTE_ARRAY, DELTA_LENGTH_BYTE_ARRAY)
            /// undo prefix/length compression while decoding, so the decoded chars can be many times the
            /// page payload and cannot be bounded from the page header alone. Dictionary pages are PLAIN
            /// in-spec; accepting other encodings here is a ClickHouse extension (see decode()). Report an
            /// unbounded footprint so the pruning path rejects such a dictionary up front (full scan)
            /// instead of overshooting the memory budget inside decode() and only catching it afterwards.
            return std::numeric_limits<size_t>::max();
        }
    }

    /// Turn the logical payload sum into a genuine upper bound on `allocatedBytes()`. Every buffer above
    /// is `PODArray`-backed (`decompressed_buf`, `offsets`, and the `PODArray`s inside `col`), and each
    /// over-allocates its logical size by up to ~2x: `PODArray::reserve`/`resize` round the capacity up to
    /// the next power of two (`reallocPowerOfTwoElements`), and `ColumnString`'s `chars` grow geometrically
    /// (allocated bytes doubled on each realloc) as `decode` appends. So `allocatedBytes()` is bounded by
    /// twice the logical footprint plus a small per-buffer padding allowance (`pad_left`/`pad_right`). If we
    /// only reserved the logical sum, a dictionary that just fits the budget could still allocate almost
    /// twice that during decode and let concurrent pruning batches collectively overshoot the watermark.
    static constexpr size_t padding_slack = 256;
    return sat_add(sat_mul(logical, 2), padding_slack);
}

template<size_t value_size>
static void indexImpl(const UInt32 * indexes, size_t size, std::span<const char> data, std::span<char> to)
{
    for (size_t i = 0; i < size; ++i)
        memcpy(to.data() + i * value_size, data.data() + indexes[i] * value_size, value_size);
}

void Dictionary::index(const ColumnUInt32 & indexes_col, IColumn & out, bool use_string_value_filter)
{
    PaddedSpan<const UInt32> indexes = indexes_col.getData();
    if (mode == Mode::Column)
    {
        ColumnPtr temp = col->index(indexes_col, /*limit*/ 0);
        out.insertRangeFrom(*temp, 0, indexes.size());
        return;
    }
    appendIndexes(indexes.data(), indexes.size(), out, use_string_value_filter);
}

void Dictionary::appendIndexes(const UInt32 * indexes, size_t n, IColumn & out, bool use_string_value_filter)
{
    switch (mode)
    {
        case Mode::FixedSize:
        {
            auto to = out.insertRawUninitialized(n);
            chassert(to.size() == value_size * n);
            /// Short variable-length memcpy is very slow compared to a simple mov, so we dispatch
            /// to specialized loops covering basic int types.
            switch (value_size)
            {
                case 1: indexImpl<1>(indexes, n, data, to); break;
                case 2: indexImpl<2>(indexes, n, data, to); break;
                case 3: indexImpl<3>(indexes, n, data, to); break;
                case 4: indexImpl<4>(indexes, n, data, to); break;
                case 8: indexImpl<8>(indexes, n, data, to); break;
                case 16: indexImpl<16>(indexes, n, data, to); break;
                default:
                    for (size_t i = 0; i < n; ++i)
                        memcpy(to.data() + i * value_size, data.data() + indexes[i] * value_size, value_size);
            }
            break;
        }
        case Mode::StringPlain:
        {
            auto & c = assert_cast<ColumnString &>(out);
            c.reserve(c.size() + n);
            if (use_string_value_filter && entry_mask != EntryMask::None) [[unlikely]]
            {
                if (entry_mask == EntryMask::StringValueFilter)
                {
                    if (string_value_filter->isEnabled())
                    {
                        /// Rows referencing dictionary entries that do not match the string filter from
                        /// PREWHERE are materialized as empty strings without copying the data.
                        size_t values_replaced = 0;
                        size_t bytes_skipped = 0;
                        for (size_t i = 0; i < n; ++i)
                        {
                            UInt32 idx = indexes[i];
                            size_t start = offsets[ssize_t(idx) - 1] + 4; // offsets[-1] is ok because of padding
                            size_t len = offsets[idx] - start;
                            if (string_value_filter_mask[idx])
                            {
                                c.insertData(data.data() + start, len);
                            }
                            else
                            {
                                c.insertDefault();
                                ++values_replaced;
                                bytes_skipped += len;
                            }
                        }
                        /// Report the observed selectivity to the shared filter, so that a non-selective
                        /// filter disables itself for all readers, same as in the non-dictionary paths.
                        accountStringValueFilterRows(n, values_replaced, bytes_skipped);
                        break;
                    }
                }
                else
                {
                    refreshTopKMask(*top_k->bound, n);
                    if (entry_mask == EntryMask::TopK && top_k->version != 0)
                    {
                        const auto & top_k_mask = top_k->mask;
                        size_t top_k_replaced = 0;
                        size_t top_k_bytes_skipped = 0;
                        for (size_t i = 0; i < n; ++i)
                        {
                            UInt32 idx = indexes[i];
                            size_t start = offsets[ssize_t(idx) - 1] + 4; // offsets[-1] is ok because of padding
                            size_t len = offsets[idx] - start;
                            if (top_k_mask[idx])
                            {
                                c.insertData(data.data() + start, len);
                            }
                            else
                            {
                                c.insertDefault();
                                ++top_k_replaced;
                                top_k_bytes_skipped += len;
                            }
                        }
                        top_k->values_with_mask += n;
                        top_k->replaced_with_mask += top_k_replaced;
                        if (top_k_replaced)
                        {
                            ProfileEvents::increment(ProfileEvents::ParquetTopKStringValuesReplaced, top_k_replaced);
                            ProfileEvents::increment(ProfileEvents::ParquetTopKStringBytesSkipped, top_k_bytes_skipped);
                        }
                        break;
                    }
                }
            }
            /// `n` is not bounded by a page. When a PLAIN page follows dictionary pages, `Reader::readRowsInPage`
            /// gathers all indexes of the row subgroup at once, so the total size can wrap, and `appendStrings`
            /// would then write past the allocated chars.
            const size_t old_bytes = c.getChars().size();
            size_t new_bytes = old_bytes;
            for (size_t i = 0; i < n; ++i)
            {
                UInt32 idx = indexes[i];
                size_t len = offsets[idx] - offsets[ssize_t(idx) - 1] - 4;
                if (common::addOverflow(new_bytes, len, new_bytes))
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Overflow in total size of dictionary-encoded strings");
            }
            appendStrings(c, n, new_bytes - old_bytes, data.data() + data.size(), [&](size_t i)
            {
                UInt32 idx = indexes[i];
                size_t start = offsets[ssize_t(idx) - 1] + 4; // offsets[-1] is ok because of padding
                return std::string_view(data.data() + start, offsets[idx] - start);
            });
            break;
        }
        case Mode::Column:
            /// Handled in `index` (needs the indexes as a column); the fused decode-and-index path
            /// declines Mode::Column before getting here (see PageDecoder::decodeAndIndex).
        case Mode::Uninitialized: chassert(false);
    }
}

template <size_t value_size>
static void fillImpl(const char * src, std::span<char> to, size_t n)
{
    for (size_t i = 0; i < n; ++i)
        memcpy(to.data() + i * value_size, src, value_size);
}

void Dictionary::appendRepeated(size_t idx, size_t n, IColumn & out)
{
    chassert(idx < count);
    switch (mode)
    {
        case Mode::FixedSize:
        {
            auto to = out.insertRawUninitialized(n);
            chassert(to.size() == value_size * n);
            const char * src = data.data() + idx * value_size;
            switch (value_size)
            {
                case 1: memset(to.data(), *src, n); break;
                case 2: fillImpl<2>(src, to, n); break;
                case 3: fillImpl<3>(src, to, n); break;
                case 4: fillImpl<4>(src, to, n); break;
                case 8: fillImpl<8>(src, to, n); break;
                case 16: fillImpl<16>(src, to, n); break;
                default:
                    for (size_t i = 0; i < n; ++i)
                        memcpy(to.data() + i * value_size, src, value_size);
            }
            break;
        }
        case Mode::StringPlain:
        {
            auto & c = assert_cast<ColumnString &>(out);
            size_t start = offsets[ssize_t(idx) - 1] + 4; // offsets[-1] is ok because of padding
            size_t len = offsets[idx] - start;
            if (entry_mask != EntryMask::None) [[unlikely]]
            {
                if (entry_mask == EntryMask::StringValueFilter)
                {
                    if (string_value_filter->isEnabled())
                    {
                        /// The whole run references one dictionary entry, so the filter decision is the same
                        /// for all its rows. Report the run to the shared filter, so that repeated runs -
                        /// the hot path of low-cardinality files - drive the adaptive disable as well.
                        if (!string_value_filter_mask[idx])
                        {
                            c.insertManyDefaults(n);
                            accountStringValueFilterRows(n, n, len * n);
                            break;
                        }
                        accountStringValueFilterRows(n, 0, 0);
                    }
                }
                else
                {
                    refreshTopKMask(*top_k->bound, n);
                    if (entry_mask == EntryMask::TopK && top_k->version != 0)
                    {
                        top_k->values_with_mask += n;
                        if (!top_k->mask[idx])
                        {
                            top_k->replaced_with_mask += n;
                            c.insertManyDefaults(n);
                            ProfileEvents::increment(ProfileEvents::ParquetTopKStringValuesReplaced, n);
                            ProfileEvents::increment(ProfileEvents::ParquetTopKStringBytesSkipped, len * n);
                            break;
                        }
                    }
                }
            }
            appendRepeatedString(c, std::string_view(data.data() + start, len), n);
            break;
        }
        case Mode::Column:
            out.insertManyFrom(*col, idx, n);
            break;
        case Mode::Uninitialized: chassert(false);
    }
}

void Dictionary::accountStringValueFilterRows(size_t checked, size_t replaced, size_t bytes_skipped)
{
    string_value_filter_rows_checked += checked;
    string_value_filter_rows_replaced += replaced;
    string_value_filter_bytes_skipped += bytes_skipped;
    if (string_value_filter_rows_checked >= StringValueFilter::MAX_VALUES_BETWEEN_STATS_UPDATES)
        flushStringValueFilterStats();
}

void Dictionary::flushStringValueFilterStats()
{
    if (!string_value_filter_rows_checked)
        return;
    string_value_filter->updateStatsWithoutPerValueChecks(
        string_value_filter_rows_checked, string_value_filter_rows_replaced, string_value_filter_bytes_skipped);
    string_value_filter_rows_checked = 0;
    string_value_filter_rows_replaced = 0;
    string_value_filter_bytes_skipped = 0;
}

void memcpyIntoColumn(const char * data, size_t num_values, size_t value_size, IColumn & col)
{
    auto to = col.insertRawUninitialized(num_values);
    chassert(to.size() == num_values * value_size);
    memcpy(to.data(), data, to.size());
}

void NumberConverter::convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const
{
    if (NumberConverter::isTrivial())
    {
        memcpyIntoColumn(data.data(), num_values, input_size, col);
        return;
    }

    auto to = col.insertRawUninitialized(num_values);
    chassert(to.size() == num_values * input_size);
    for (size_t i = 0; i < num_values; ++i)
        reverseMemcpy(to.data() + i * input_size, data.data() + i * input_size, input_size);
}

template <typename From, typename To, bool to_bool = false>
static void convertIntColumnImpl(const char * from_bytes, char * to_bytes, size_t num_values)
{
    To * to = reinterpret_cast<To *>(to_bytes);
    for (size_t i = 0; i < num_values; ++i)
    {
        /// (Can't reinterpret_cast<const From *>(from_bytes) because pointer may be unaligned).
        const From x = unalignedLoadLittleEndian<From>(from_bytes + i * sizeof(From));
        if constexpr (to_bool)
            to[i] = static_cast<To>(x != 0);
        else
            to[i] = static_cast<To>(x);
    }
}

std::pair<Int32, Int32> IntConverter::dateTargetDayRange() const
{
    if (date_target_is_date)
        return {0, DATE_LUT_MAX_DAY_NUM};
    if (date_target_is_datetime)
        return {0, static_cast<Int32>(MAX_DATETIME_DAY_NUM)};
    if (date_target_datetime64_day_range.has_value())
        return *date_target_datetime64_day_range;
    return {DATE_LUT_MIN_EXTEND_DAY_NUM, DATE_LUT_MAX_EXTEND_DAY_NUM};
}

String IntConverter::dateTargetTypeName() const
{
    if (date_target_is_date)
        return "Date";
    if (date_target_is_datetime)
        return "DateTime";
    if (date_target_datetime64_day_range.has_value())
        return "DateTime64";
    return "Date32";
}

void IntConverter::convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const
{
    if (output_size.has_value())
    {
        chassert(input_size == 4);
        auto to = col.insertRawUninitialized(num_values);
        chassert(to.size() == num_values * output_size.value());
        /// Signedness doesn't matter here, we just need to copy the first 1 or 2 bytes of each
        /// group of 4 bytes.
        if (*output_size == 1 && output_bool)
            convertIntColumnImpl<UInt32, UInt8, /*to_bool=*/ true>(data.data(), to.data(), num_values);
        else if (*output_size == 1)
            convertIntColumnImpl<UInt32, UInt8>(data.data(), to.data(), num_values);
        else if (*output_size == 2)
            convertIntColumnImpl<UInt32, UInt16>(data.data(), to.data(), num_values);
        else if (*output_size == 8)
        {
            chassert(input_signed == field_signed);
            if (input_signed)
                convertIntColumnImpl<Int32, Int64>(data.data(), to.data(), num_values);
            else
                convertIntColumnImpl<UInt32, UInt64>(data.data(), to.data(), num_values);
        }
        else
            chassert(false);
    }
    else
    {
        NumberConverter::convertColumn(data, num_values, col);
    }

    if (date_overflow_behavior != FormatSettings::DateTimeOverflowBehavior::Ignore)
    {
        const auto [min_day, max_day] = dateTargetDayRange();
        auto & values = assert_cast<ColumnInt32 &>(col).getData();
        for (size_t i = values.size() - num_values; i < values.size(); ++i)
        {
            Int32 & days_num = values[i];
            if (days_num > max_day || days_num < min_day)
            {
                if (date_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
                    days_num = (days_num < min_day) ? min_day : max_day;
                else
                    throw Exception{ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                        "Input value {} is out of allowed {} range, which is [{}, {}]",
                        days_num, dateTargetTypeName(), min_day, max_day};
            }
        }
    }
}

UInt64 IntConverter::loadValue(std::span<const char> data) const
{
    if (data.size() != input_size)
        throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Unexpected value size in int statistics: {} != {}", data.size(), input_size);

    UInt64 val = 0;
    switch (input_size)
    {
        case 1: val = unalignedLoad<UInt8>(data.data()); break;
        case 2: val = unalignedLoadLittleEndian<UInt16>(data.data()); break;
        case 4: val = unalignedLoadLittleEndian<UInt32>(data.data()); break;
        case 8: val = unalignedLoadLittleEndian<UInt64>(data.data()); break;
        default: chassert(false);
    }

    /// Sign-extend.
    if (input_signed && input_size < 8 && (val >> (input_size * 8 - 1)) != 0)
        val |= common::negateIgnoreOverflow(UInt64{1} << (input_size * 8));

    return val;
}

bool IntConverter::statsInverted(std::span<const char> min, std::span<const char> max) const
{
    UInt64 min_val = loadValue(min);
    UInt64 max_val = loadValue(max);
    return input_signed ? Int64(min_val) > Int64(max_val) : min_val > max_val;
}

std::optional<Field> IntConverter::convertField(std::span<const char> data, bool /*is_max*/) const
{
    UInt64 val = loadValue(data);

    /// A day outside the requested date type's window is saturated or rejected by the read: the former bounds
    /// nothing, the latter makes the chunk unreadable. Before the sign check, as a negative day is outside `Date` too.
    if (date_overflow_behavior != FormatSettings::DateTimeOverflowBehavior::Ignore)
    {
        const auto [min_day, max_day] = dateTargetDayRange();
        const bool out_of_window = field_signed
            ? Int64(val) > Int64(max_day) || Int64(val) < Int64(min_day)
            : val > UInt64(max_day);
        if (out_of_window)
        {
            if (date_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
                return Field();
            return std::nullopt;
        }
    }

    /// Check for overflow in signed <-> unsigned conversion.
    if (input_signed && !field_signed && Int64(val) < 0)
        return std::nullopt;
    if (!input_signed && field_signed && val > UInt64(INT64_MAX))
        return std::nullopt;
    if (output_bool && val > 1)
        val = 1;

    if (field_ipv4)
    {
        if (val > UInt64(UINT32_MAX))
            return std::nullopt;
        return Field(IPv4(UInt32(val)));
    }
    else if (field_timestamp_from_millis)
    {
        /// Convert milliseconds to seconds, with the same rounding as when casting from
        /// DateTime64(3) to DateTime.
        /// (Shouldn't we round max towards positive infinity and min towards negative infinity?
        ///  No, that's not required because the values in the column will also be converted to
        ///  seconds by castColumn, with the same rounding. So the rounded min/max stats
        ///  accurately represent min/max among the rounded values.)
        val /= 1000;
        if (val > UInt64(UINT32_MAX))
            return std::nullopt;
        return Field(val);
    }
    else if (field_datetime)
    {
        if (val > UInt64(UINT32_MAX))
            return std::nullopt;
        return Field(val);
    }
    else if (field_decimal_scale.has_value())
    {
        switch (output_size.value_or(input_size))
        {
            case 4: return Field(DecimalField<Decimal32>(Int32(val), *field_decimal_scale));
            case 8: return Field(DecimalField<Decimal64>(val, *field_decimal_scale));
            default: chassert(false); return std::nullopt;
        }
    }
    else if (field_signed)
        return Field(Int64(val));
    else
        return Field(val);
}

template<typename T>
std::optional<Field> FloatConverter<T>::convertField(std::span<const char> data, bool /*is_max*/) const
{
    if (data.size() != input_size)
        throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Unexpected value size in float statistics: {} != {}", data.size(), input_size);

    const T x = unalignedLoadLittleEndian<T>(data.data());

    /// parquet.thrift says:
    /// (*) Because the sorting order is not specified properly for floating
    ///     point values (relations vs. total ordering) the following
    ///     compatibility rules should be applied when reading statistics:
    ///     - If the min is a NaN, it should be ignored.
    ///     - If the max is a NaN, it should be ignored.
    ///     - If the min is +0, the row group may contain -0 values as well.
    ///     - If the max is -0, the row group may contain +0 values as well.
    ///     - When looking for NaN values, min and max should be ignored.
    ///
    /// We reject NaNs, but don't do anything about +-0 because normal Field comparisons should
    /// already treat them as equal.
    if (std::isnan(x))
        return std::nullopt;
    return Field(x);
}

template struct FloatConverter<float>;
template struct FloatConverter<double>;

void Float16Converter::convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const
{
    chassert(data.size() == num_values * 2);
    auto & out_data = assert_cast<ColumnFloat32 &>(col).getData();
    out_data.reserve(out_data.size() + num_values);
    for (size_t i = 0; i < num_values; ++i)
    {
        out_data.push_back(convertFloat16ToFloat32(unalignedLoadLittleEndian<uint16_t>(data.data() + i * 2)));
    }
}

static inline UUID decodeParquetUUID(const char * data)
{
    UUID res;
    std::memcpy(&res, data, 16);
    auto * bytes = reinterpret_cast<uint8_t *>(&res);

    // Parquet demands Big-Endian (network byte order) for UUIDs
    if constexpr (std::endian::native == std::endian::little)
    {
        std::reverse(bytes, bytes + 8);
        std::reverse(bytes + 8, bytes + 16);
    }
    else
    {
        std::swap_ranges(bytes, bytes + 8, bytes + 8);
    }

    return res;
}

void UUIDConverter::convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const
{
    auto & col_data = assert_cast<ColumnVector<UUID> &>(col).getData();
    size_t old_size = col_data.size();
    col_data.resize(old_size + num_values);

    for (size_t i = 0; i < num_values; ++i)
    {
        col_data[old_size + i] = decodeParquetUUID(data.data() + i * 16);
    }
}

std::optional<Field> FixedStringConverter::convertField(std::span<const char> data, bool /*is_max*/) const
{
    if (data.size() != input_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected size of fixed string in statistics: {} != {}", data.size(), input_size);

    return Field(String(data.data(), data.size()));
}

void TrivialStringConverter::convertColumn(std::span<const char> chars, const UInt64 * offsets, size_t separator_bytes, size_t num_values, IColumn & col) const
{
    auto & col_str = assert_cast<ColumnString &>(col);
    col_str.reserve(col_str.size() + num_values);
    chassert(chars.size() + separator_bytes >= offsets[static_cast<ssize_t>(num_values) - 1]);
    if (separator_bytes == 0)
    {
        /// Can memcpy all strings in bulk.
        col_str.getChars().insert(chars.data() + offsets[-1], chars.data() + offsets[static_cast<ssize_t>(num_values) - 1]);

        auto & out_offsets = col_str.getOffsets();
        /// Rebase the offsets without wrap-around: `offsets[-1]` may exceed `out_offsets.back()`
        /// when a page is split across output columns.
        UInt64 out_base = out_offsets.back();
        UInt64 in_base = offsets[-1];
        size_t prev_count = out_offsets.size();
        out_offsets.resize(prev_count + num_values);
        for (size_t i = 0; i < num_values; ++i)
            out_offsets[prev_count + i] = out_base + (offsets[i] - in_base);
    }
    else
    {
        col_str.getChars().reserve(col_str.getChars().size() + (offsets[static_cast<ssize_t>(num_values) - 1] - offsets[-1]) - separator_bytes * num_values);
        for (size_t i = 0; i < num_values; ++i)
            col_str.insertData(chars.data() + offsets[ssize_t(i) - 1], offsets[i] - offsets[ssize_t(i) - 1] - separator_bytes);
    }
}

std::optional<Field> TrivialStringConverter::convertField(std::span<const char> data, bool /*is_max*/) const
{
    return Field(String(data.data(), data.size()));
}

/// Reverse bytes. Like std::byteswap, but works for Int128 and Int256 too.
template <typename T>
T byteswap(T x)
{
    if constexpr (sizeof(T) <= 8)
        x = std::byteswap(x);
    else
    {
        x.items[0] = std::byteswap(x.items[0]);
        x.items[1] = std::byteswap(x.items[1]);
        if constexpr (sizeof(T) == 16)
        {
            std::swap(x.items[0], x.items[1]);
        }
        else if constexpr (sizeof(T) == 32)
        {
            x.items[2] = std::byteswap(x.items[2]);
            x.items[3] = std::byteswap(x.items[3]);
            std::swap(x.items[0], x.items[3]);
            std::swap(x.items[1], x.items[2]);
        }
        else
        {
            static_assert(sizeof(T) == 64);
            x.items[2] = std::byteswap(x.items[2]);
            x.items[3] = std::byteswap(x.items[3]);
            x.items[4] = std::byteswap(x.items[4]);
            x.items[5] = std::byteswap(x.items[5]);
            x.items[6] = std::byteswap(x.items[6]);
            x.items[7] = std::byteswap(x.items[7]);
            std::swap(x.items[0], x.items[7]);
            std::swap(x.items[1], x.items[6]);
            std::swap(x.items[2], x.items[5]);
            std::swap(x.items[3], x.items[4]);
        }
    }
    return x;
}

template <typename T>
BigEndianHelper<T>::BigEndianHelper(size_t input_size)
{
    chassert(sizeof(T) >= input_size);
    value_offset = sizeof(T) - input_size;
    value_mask = (~T(0)) << (8 * value_offset);

    if (value_offset != 0)
    {
        sign_mask = T(1) << (8 * input_size - 1);
        sign_extension_mask = (~T(0)) << (8 * input_size);
    }
}

template <typename T>
void BigEndianHelper<T>::fixupValue(T & x) const
{
    if constexpr (std::endian::native == std::endian::little)
    {
        x &= value_mask; // mask off the garbage bytes that we've read out of bounds

        /// Convert to little-endian.
        x = byteswap(x);
    }

    /// Sign-extend.
    if (x & sign_mask)
        x |= sign_extension_mask;
}

/// Arithmetic shift right by `bytes` bytes, `bytes < sizeof(T)`. Faster than the shift of `wide::integer`.
template <typename T>
T shiftRightBytes(T x, size_t bytes)
{
    if constexpr (sizeof(T) <= 8)
    {
        return x >> (8 * bytes);
    }
    else if constexpr (sizeof(T) == 16)
    {
        __int128 y = 0;
        memcpy(&y, &x, sizeof(T));
        y >>= 8 * bytes;
        memcpy(&x, &y, sizeof(T));
        return x;
    }
    else
    {
        /// On 64-bit limbs, from the least significant one. The extra limb holds the sign.
        constexpr size_t num_limbs = sizeof(T) / 8;
        auto limb = [](size_t i) { return std::endian::native == std::endian::little ? i : num_limbs - 1 - i; };

        UInt64 from[num_limbs + 1];
        for (size_t i = 0; i < num_limbs; ++i)
            from[i] = x.items[limb(i)];
        from[num_limbs] = static_cast<UInt64>(static_cast<Int64>(from[num_limbs - 1]) >> 63);

        size_t limb_shift = bytes / 8;
        size_t bit_shift = bytes % 8 * 8;
        for (size_t i = 0; i < num_limbs; ++i)
        {
            size_t low = std::min(i + limb_shift, num_limbs);
            size_t high = std::min(low + 1, num_limbs);
            unsigned __int128 pair = (static_cast<unsigned __int128>(from[high]) << 64) | from[low];
            x.items[limb(i)] = static_cast<UInt64>(pair >> bit_shift);
        }
        return x;
    }
}

template <typename T>
T BigEndianHelper<T>::convertPaddedValue(const char * data) const
{
    /// We take advantage of input padding and do fixed-size memcpy of size sizeof(T) instead
    /// of variable-size memcpy of size input_size. Variable-size memcpy is slow.
    /// The extra bytes are read after the value, from the right padding: the left padding is only for the element -1.
    T x{};
    memcpy(&x, data, sizeof(T));
    if constexpr (std::endian::native == std::endian::little)
        x = byteswap(x);
    /// The value is in the high bytes now: shift out the extra bytes, which also sign-extends it.
    return shiftRightBytes(x, value_offset);
}

template <typename T>
T BigEndianHelper<T>::convertUnpaddedValue(std::span<const char> data) const
{
    chassert(data.size() <= sizeof(T));
    T x = 0;
    memcpy(reinterpret_cast<char *>(&x) + value_offset, data.data(), data.size());
    fixupValue(x);
    return x;
}

template struct BigEndianHelper<Int32>;
template struct BigEndianHelper<Int64>;
template struct BigEndianHelper<Int128>;
template struct BigEndianHelper<Int256>;
template struct BigEndianHelper<Int512>;

template <typename T>
void BigEndianDecimalFixedSizeConverter<T>::convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const
{
    const char * from_bytes = data.data();
    auto to_bytes = col.insertRawUninitialized(num_values);
    chassert(to_bytes.size() == num_values * sizeof(T));
    T * to = reinterpret_cast<T *>(to_bytes.data());
    if constexpr (sizeof(T) <= 8)
    {
        if (input_size == sizeof(T))
        {
            for (size_t i = 0; i < num_values; ++i)
                to[i] = unalignedLoadBigEndian<T>(from_bytes + i * sizeof(T));
            return;
        }
    }
    /// `convertPaddedValue` reads `sizeof(T)` bytes, which is past the value. The input is not always followed
    /// by padding: a page may be served from a cell of the page cache and end where the cell ends.
    /// So the last values, whose read would cross the end of the input, are converted without it.
    size_t num_padded = 0;
    if (input_size && data.size() >= sizeof(T))
        num_padded = std::min(num_values, (data.size() - sizeof(T)) / input_size + 1);

    for (size_t i = 0; i < num_padded; ++i)
    {
        to[i] = helper.convertPaddedValue(from_bytes);
        from_bytes += input_size;
    }
    for (size_t i = num_padded; i < num_values; ++i)
    {
        to[i] = helper.convertUnpaddedValue(std::span(from_bytes, input_size));
        from_bytes += input_size;
    }
}

template <typename T>
std::optional<Field> BigEndianDecimalFixedSizeConverter<T>::convertField(std::span<const char> data, bool /*is_max*/) const
{
    if (data.size() != input_size)
        throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Unexpected value size in Decimal statistics: {} != {}", data.size(), input_size);

    T x = helper.convertUnpaddedValue(data);
    return Field(DecimalField<Decimal<T>>(Decimal<T>(x), scale));
}

template struct BigEndianDecimalFixedSizeConverter<Int32>;
template struct BigEndianDecimalFixedSizeConverter<Int64>;
template struct BigEndianDecimalFixedSizeConverter<Int128>;
template struct BigEndianDecimalFixedSizeConverter<Int256>;
template struct BigEndianDecimalFixedSizeConverter<Int512>;

template <typename T>
static T convertBigEndianDecimalWideInteger(std::span<const char> data)
{
    if (data.empty())
        throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Unexpected empty wide-integer Decimal value");

    using Unsigned = make_unsigned_t<T>;
    constexpr bool is_signed = std::numeric_limits<T>::is_signed;
    const bool negative = static_cast<uint8_t>(data.front()) >= 0x80;

    if constexpr (!is_signed)
    {
        if (negative)
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Negative Parquet Decimal cannot be read as an unsigned wide integer");
    }

    const size_t leading_bytes = data.size() > sizeof(T) ? data.size() - sizeof(T) : 0;
    const uint8_t extension = negative ? 0xff : 0;
    for (size_t i = 0; i < leading_bytes; ++i)
    {
        if (static_cast<uint8_t>(data[i]) != extension)
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Parquet Decimal does not have valid sign extension for the requested wide integer type");
    }

    if constexpr (is_signed)
    {
        if (leading_bytes && (static_cast<uint8_t>(data[leading_bytes]) >= 0x80) != negative)
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Parquet Decimal is out of range for the requested signed wide integer type");
    }

    /// Initialize every limb with the sign extension, then replace the bytes present in the input.
    /// This avoids shifting the whole wide integer once per input byte.
    const std::span significant_data = data.subspan(leading_bytes);
    constexpr size_t num_limbs = sizeof(T) / sizeof(UInt64);
    static_assert(sizeof(T) % sizeof(UInt64) == 0);
    const UInt64 extension_limb = negative ? std::numeric_limits<UInt64>::max() : 0;
    Unsigned value;
    for (size_t limb_idx = 0; limb_idx < num_limbs; ++limb_idx)
    {
        UInt64 limb = extension_limb;
        for (size_t byte_idx = 0; byte_idx < sizeof(UInt64); ++byte_idx)
        {
            const size_t input_byte_offset = limb_idx * sizeof(UInt64) + byte_idx;
            if (input_byte_offset >= significant_data.size())
                break;

            const UInt64 shift = byte_idx * 8;
            const UInt64 mask = UInt64(0xff) << shift;
            const UInt64 byte = static_cast<uint8_t>(significant_data[significant_data.size() - input_byte_offset - 1]);
            limb = (limb & ~mask) | (byte << shift);
        }

        const size_t native_limb_idx = std::endian::native == std::endian::little
            ? limb_idx
            : num_limbs - limb_idx - 1;
        value.items[native_limb_idx] = limb;
    }

    return static_cast<T>(value);
}

template <typename T>
void BigEndianDecimalWideIntegerConverter<T>::convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const
{
    if (num_values > data.size() / input_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not enough bytes for wide-integer Decimal values");

    auto to_bytes = col.insertRawUninitialized(num_values);
    chassert(to_bytes.size() == num_values * sizeof(T));
    T * to = reinterpret_cast<T *>(to_bytes.data());
    for (size_t i = 0; i < num_values; ++i)
        to[i] = convertBigEndianDecimalWideInteger<T>(data.subspan(i * input_size, input_size));
}

template <typename T>
std::optional<Field> BigEndianDecimalWideIntegerConverter<T>::convertField(std::span<const char> data, bool /*is_max*/) const
{
    if (data.size() != input_size)
        throw Exception(
            ErrorCodes::CANNOT_PARSE_NUMBER,
            "Unexpected value size in wide-integer Decimal statistics: {} != {}",
            data.size(),
            input_size);

    return Field(convertBigEndianDecimalWideInteger<T>(data));
}

template struct BigEndianDecimalWideIntegerConverter<Int128>;
template struct BigEndianDecimalWideIntegerConverter<UInt128>;
template struct BigEndianDecimalWideIntegerConverter<Int256>;
template struct BigEndianDecimalWideIntegerConverter<UInt256>;
template struct BigEndianDecimalWideIntegerConverter<Int512>;
template struct BigEndianDecimalWideIntegerConverter<UInt512>;

template <typename T>
void BigEndianDecimalWideIntegerStringConverter<T>::convertColumn(
    std::span<const char> chars,
    const UInt64 * offsets,
    size_t separator_bytes,
    size_t num_values,
    IColumn & col) const
{
    auto to_bytes = col.insertRawUninitialized(num_values);
    chassert(to_bytes.size() == num_values * sizeof(T));
    T * to = reinterpret_cast<T *>(to_bytes.data());

    for (size_t i = 0; i < num_values; ++i)
    {
        const size_t begin = offsets[ssize_t(i) - 1];
        const size_t size = offsets[i] - begin - separator_bytes;
        to[i] = convertBigEndianDecimalWideInteger<T>(chars.subspan(begin, size));
    }
}

template <typename T>
std::optional<Field> BigEndianDecimalWideIntegerStringConverter<T>::convertField(std::span<const char> data, bool /*is_max*/) const
{
    return Field(convertBigEndianDecimalWideInteger<T>(data));
}

template struct BigEndianDecimalWideIntegerStringConverter<Int128>;
template struct BigEndianDecimalWideIntegerStringConverter<UInt128>;
template struct BigEndianDecimalWideIntegerStringConverter<Int256>;
template struct BigEndianDecimalWideIntegerStringConverter<UInt256>;
template struct BigEndianDecimalWideIntegerStringConverter<Int512>;
template struct BigEndianDecimalWideIntegerStringConverter<UInt512>;

template <typename T>
void BigEndianDecimalStringConverter<T>::convertColumn(std::span<const char> chars, const UInt64 * offsets, size_t separator_bytes, size_t num_values, IColumn & col) const
{
    auto to_bytes = col.insertRawUninitialized(num_values);
    chassert(to_bytes.size() == num_values * sizeof(T));
    T * to = reinterpret_cast<T *>(to_bytes.data());

    const char * chars_end = chars.data() + chars.size();
    for (size_t i = 0; i < num_values; ++i)
    {
        const char * data = chars.data() + offsets[ssize_t(i) - 1];
        size_t size = offsets[i] - offsets[ssize_t(i) - 1] - separator_bytes;
        if (size == 0)
            throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Unexpected empty Decimal value");
        if (size > sizeof(T))
            throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Unexpectedly wide Decimal value: {} > {} bytes", size, sizeof(T));

        /// An empty value is zero. `convertPaddedValue` would return the bytes after it instead.
        if (size == 0)
        {
            to[i] = 0;
            continue;
        }

        /// `convertPaddedValue` reads `sizeof(T)` bytes, and `chars` is not always followed by padding,
        /// see `BigEndianDecimalFixedSizeConverter::convertColumn`.
        BigEndianHelper<T> helper(size);
        if (data <= chars_end && static_cast<size_t>(chars_end - data) >= sizeof(T))
            to[i] = helper.convertPaddedValue(data);
        else
            to[i] = helper.convertUnpaddedValue(std::span(data, size));
    }
}

template <typename T>
std::optional<Field> BigEndianDecimalStringConverter<T>::convertField(std::span<const char> data, bool /*is_max*/) const
{
    if (data.empty())
        throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Unexpected empty value in Decimal statistics");
    if (data.size() > sizeof(T))
        throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Unexpectedly wide value in Decimal statistics: {} > {} bytes", data.size(), sizeof(T));

    T x = BigEndianHelper<T>(data.size()).convertUnpaddedValue(data);
    return Field(DecimalField<Decimal<T>>(Decimal<T>(x), scale));
}

template struct BigEndianDecimalStringConverter<Int32>;
template struct BigEndianDecimalStringConverter<Int64>;
template struct BigEndianDecimalStringConverter<Int128>;
template struct BigEndianDecimalStringConverter<Int256>;
template struct BigEndianDecimalStringConverter<Int512>;

Int96Converter::Int96Converter()
{
    input_size = 12;
}

void Int96Converter::convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const
{
    const bool saturate = overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate;
    const Int64 scale_multiplier = DecimalUtils::scaleMultiplier<Int64>(scale);
    const Int64 divisor = DecimalUtils::scaleMultiplier<Int64>(9 - scale);
    const Int64 min_ticks = minTicksForDateTime64(scale_multiplier);
    const Int64 max_ticks = maxTicksForDateTime64(scale_multiplier);

    std::span<char> to_span = col.insertRawUninitialized(num_values);
    Int64 * to = reinterpret_cast<Int64 *>(to_span.data());
    for (size_t i = 0; i < num_values; ++i)
    {
        const Int64 nanos = unalignedLoadLittleEndian<Int64>(data.data() + i * 12);
        const Int64 julian_day = Int64(unalignedLoadLittleEndian<Int32>(data.data() + i * 12 + 8));

        const Int64 day_nanos = 86400'000'000'000;
        /// (Allow negative values just in case. Maybe someone uses them to correct for the fact
        ///  that julian days start at noon while unix days start at midnight.)
        if (nanos < -day_nanos || nanos > day_nanos)
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "INT96 timestamp out of range: time of day component {} is outside [0, {}]", nanos, day_nanos);

        /// Parquet says it uses julian day number, but it seems to be off by half a day.
        /// For normal julian day number:
        ///   unix time = (JD − 2440587.5) × 86400
        /// Notice the ".5"; unix days start at midnight, but julian days start at noon.
        /// But for parquet "julian" day number:
        ///   unix time = (JD − 2440588) × 86400
        /// I.e. parquet "julian" days seem to start at midnight instead of noon.
        ///
        /// This interpretation is consistent with the arrow reader code (DecodeInt96Timestamp in
        /// arrow/cpp/src/parquet/types.h) and with a test file written by spark
        /// (tests/queries/0_stateless/02998_native_parquet_reader.sh).

        /// julian_day comes from Int32, so neither the subtraction nor the product can overflow Int128.
        Int128 total = Int128(julian_day - 2440588l) * day_nanos + nanos;
        if (divisor != 1)
        {
            Int128 q = total / divisor;
            if (round_down && q * divisor > total)
                --q;
            total = q;
        }
        if (total < min_ticks || total > max_ticks)
        {
            if (!saturate)
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "INT96 timestamp out of range: julian day {}, time of day {} ns", julian_day, nanos);
            to[i] = total < min_ticks ? min_ticks : max_ticks;
        }
        else
            to[i] = static_cast<Int64>(total);
    }
}

void GeoConverter::convertColumn(std::span<const char> chars, const UInt64 * offsets, size_t separator_bytes, size_t num_values, IColumn & col) const
{
    /// E.g. the dictionary page of a column chunk with only NULLs. `offsets[num_values - 1]` is not valid then.
    if (num_values == 0)
        return;
    col.reserve(col.size() + num_values);
    chassert(chars.size() + separator_bytes >= offsets[static_cast<ssize_t>(num_values) - 1]);
    for (ssize_t i = 0; i < ssize_t(num_values); ++i)
    {
        char * ptr = const_cast<char*>(chars.data() + offsets[i - 1]);
        size_t length = offsets[i] - offsets[i - 1] - separator_bytes;
        ReadBuffer in_buffer(ptr, length, 0);

        GeometricObject result_object;
        switch (geo_metadata.encoding)
        {
            case GeoEncoding::WKB:
                result_object = parseWKBFormat(in_buffer);
                break;
            case GeoEncoding::WKT:
                result_object = parseWKTFormat(in_buffer, precise_float_parsing);
                break;
            case GeoEncoding::Native:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "A geometry column with a native encoding is not read from bytes");
        }
        appendObjectToGeoColumn(result_object, geo_metadata.type, col);
    }
}

}
