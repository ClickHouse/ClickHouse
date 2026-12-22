#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <IO/Operators_pcg_random.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <base/sort.h>
#include <base/types.h>
#include <boost/multiprecision/cpp_int.hpp>
#include <pcg_random.hpp>
#include <Poco/Exception.h>
#include <Common/HashTable/Hash.h>
#include <Common/NaNUtils.h>
#include <Common/PODArray.h>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int TOO_LARGE_ARRAY_SIZE;
}
}

/// Implementing the Reservoir Sampling algorithm. Incrementally selects from the added objects a random subset of the sample_count size.
/// Can approximately get quantiles.
/// Call `quantile` takes O(sample_count log sample_count), if after the previous call `quantile` there was at least one call `insert`. Otherwise O(1).
/// That is, it makes sense to first add, then get quantiles without adding.

const size_t DEFAULT_SAMPLE_COUNT = 8192;

/// What if there is not a single value - throw an exception, or return 0 or NaN in the case of double?
namespace ReservoirSamplerOnEmpty
{
enum Enum
{
    THROW,
    RETURN_NAN_OR_ZERO,
};
}

template <typename ResultType, bool is_float>
struct NanLikeValueConstructor
{
    static ResultType getValue() { return std::numeric_limits<ResultType>::quiet_NaN(); }
};

template <typename ResultType>
struct NanLikeValueConstructor<ResultType, false>
{
    static ResultType getValue() { return ResultType(); }
};

template <typename T, ReservoirSamplerOnEmpty::Enum OnEmpty = ReservoirSamplerOnEmpty::THROW, typename Comparer = std::less<T>>
class ReservoirSampler
{
public:
    explicit ReservoirSampler(size_t sample_count_ = DEFAULT_SAMPLE_COUNT)
        : sample_count(sample_count_)
    {
        rng.seed(123456);
    }

    void clear()
    {
        samples.clear();
        sorted = false;
        total_values = 0;
        next_selected = 0;
        rng.seed(123456);
    }

    void insert(const T & v)
    {
        if (isNaN(v))
            return;

        sorted = false;
        /// Keep `total_values` saturated once it hits the max. A saturated state (e.g. from
        /// multiplying an aggregate state by a huge constant) can be merged into another via
        /// the insert() branch of merge(); a plain ++ would wrap SIZE_MAX to 0 and reach
        /// genRandom(0), which is UB / a debug assert failure.
        if (total_values != std::numeric_limits<size_t>::max())
            ++total_values;
        if (samples.size() < sample_count)
        {
            samples.push_back(v);
        }
        else
        {
            UInt64 rnd = genRandom(total_values);
            if (rnd < sample_count)
                samples[rnd] = v;
        }
    }

    /// The same as `insert` for each value, but draws the position of the next kept value instead of a random number per value.
    void insertMany(const T * __restrict values, size_t count)
    {
        if constexpr (is_floating_point<T>)
        {
            bool has_nan = false;
            for (size_t i = 0; i < count; ++i)
                has_nan |= isNaN(values[i]);
            if (has_nan)
            {
                for (size_t i = 0; i < count; ++i)
                    insert(values[i]);
                return;
            }
        }
        insertManyImpl(count, [values](size_t i) -> const T & { return values[i]; });
    }

    void insertManySame(const T & v, size_t count)
    {
        if (isNaN(v))
            return;
        insertManyImpl(count, [&v](size_t) -> const T & { return v; });
    }

    template <bool keep_nonzero>
    void insertManyFiltered(const T * __restrict values, size_t count, const UInt8 * __restrict mask)
    {
        size_t i = 0;
        if (total_values < skipAheadFrom())
        {
            for (; i < count; ++i)
            {
                if ((mask[i] != 0) == keep_nonzero)
                {
                    insert(values[i]);
                    if (total_values >= skipAheadFrom())
                    {
                        ++i;
                        break;
                    }
                }
            }
        }

        static constexpr size_t CHUNK = 64;
        while (i < count)
        {
            if (unlikely(total_values >= MAX_NEXT_SELECTED - CHUNK))
            {
                for (; i < count; ++i)
                    if ((mask[i] != 0) == keep_nonzero)
                        insert(values[i]);
                return;
            }
            if (next_selected <= total_values)
                next_selected = drawNextSelected(total_values);

            const size_t end = std::min(count, i + CHUNK);
            size_t in_chunk = 0;
            for (size_t j = i; j < end; ++j)
                in_chunk += ((mask[j] != 0) == keep_nonzero) & !isNaN(values[j]);
            if (in_chunk < next_selected - total_values)
            {
                total_values += in_chunk;
                i = end;
                continue;
            }

            for (; i < end; ++i)
            {
                total_values += ((mask[i] != 0) == keep_nonzero) & !isNaN(values[i]);
                if (total_values == next_selected)
                {
                    insertSelected(values[i]);
                    ++i;
                    break;
                }
            }
        }
    }

    [[nodiscard]] size_t size() const { return total_values; }

    [[nodiscard]] bool empty() const { return samples.empty(); }

    T quantileNearest(double level)
    {
        if (samples.empty())
            return onEmpty<T>();

        sortIfNeeded();

        double index = level * static_cast<double>(samples.size() - 1);
        size_t int_index = static_cast<size_t>(index + 0.5); /// NOLINT
        int_index = std::max(0uz, std::min(samples.size() - 1, int_index));
        return samples[int_index];
    }

    /** If T is not a numeric type, using this method causes a compilation error,
      *  but use of error class does not. SFINAE.
      */
    double quantileInterpolated(double level)
    {
        if (samples.empty())
        {
            if (DB::is_decimal<T>)
                return 0;
            return onEmpty<double>();
        }
        sortIfNeeded();

        double index = std::max(0., std::min(static_cast<double>(samples.size() - 1), level * static_cast<double>(samples.size() - 1)));

        /// To get the value of a fractional index, we linearly interpolate between neighboring values.
        size_t left_index = static_cast<size_t>(index);
        size_t right_index = left_index + 1;
        if (right_index == samples.size())
        {
            if constexpr (DB::is_decimal<T>)
                return static_cast<double>(samples[left_index].value);
            else
                return static_cast<double>(samples[left_index]);
        }

        double left_coef = static_cast<double>(right_index) - index;
        double right_coef = index - static_cast<double>(left_index);

        if constexpr (DB::is_decimal<T>)
            return static_cast<double>(samples[left_index].value) * left_coef
                + static_cast<double>(samples[right_index].value) * right_coef;
        else
            return static_cast<double>(samples[left_index]) * left_coef + static_cast<double>(samples[right_index]) * right_coef;
    }

    template <typename U = T>
    U quantileInterpolatedDecimal(double level)
    requires DB::is_decimal<U>
    {
        if (samples.empty())
            return {};

        sortIfNeeded();

        const double index
            = std::max(0., std::min(static_cast<double>(samples.size() - 1), level * static_cast<double>(samples.size() - 1)));

        const size_t left_index = static_cast<size_t>(index);
        const size_t right_index = left_index + 1;
        if (right_index == samples.size())
            return samples[left_index];

        /// Keep decimal samples out of Float64. Besides rounding Int64 values near 2^63,
        /// Float64 loses distinct Decimal128 and Decimal256 values near their limits.
        /// `index` is still a Float64, so convert its fractional part to its exact binary rational
        /// representation and perform interpolation on unbounded integers.
        const double right_coef = index - static_cast<double>(left_index);
        if (right_coef == 0)
            return samples[left_index];

        UInt64 right_coef_bits{};
        std::memcpy(&right_coef_bits, &right_coef, sizeof(right_coef_bits));

        const UInt64 exponent = (right_coef_bits >> 52) & 0x7FF;
        const UInt64 mantissa = right_coef_bits & ((UInt64(1) << 52) - 1);

        using boost::multiprecision::cpp_int;
        cpp_int numerator;
        UInt64 denominator_shift{};
        if (exponent == 0)
        {
            numerator = mantissa;
            denominator_shift = 1074;
        }
        else
        {
            numerator = (UInt64(1) << 52) | mantissa;
            denominator_shift = 1075 - exponent;
        }

        const cpp_int denominator = cpp_int(1) << denominator_shift;
        const cpp_int left = toExactInteger(samples[left_index].value);
        const cpp_int right = toExactInteger(samples[right_index].value);
        const cpp_int result = (left * (denominator - numerator) + right * numerator) / denominator;

        return U(fromExactInteger<typename U::NativeType>(result));
    }

private:
    template <typename NativeType>
    static boost::multiprecision::cpp_int toExactInteger(NativeType value)
    {
        using boost::multiprecision::cpp_int;

        if constexpr (sizeof(NativeType) <= sizeof(Int64))
        {
            return cpp_int(value);
        }
        else
        {
            /// Access `items` through the logical limb order because its physical order depends on host byte order.
            cpp_int result;
            for (unsigned i = static_cast<unsigned>(std::size(value.items)); i > 0;)
            {
                --i;
                result = (result << 64) | value.items[NativeType::_impl::little(i)];
            }

            if (value < NativeType{})
                result -= cpp_int(1) << (sizeof(NativeType) * 8);

            return result;
        }
    }

    template <typename NativeType>
    static NativeType fromExactInteger(boost::multiprecision::cpp_int value)
    {
        if constexpr (sizeof(NativeType) <= sizeof(Int64))
        {
            return value.convert_to<NativeType>();
        }
        else
        {
            if (value < 0)
                value += boost::multiprecision::cpp_int(1) << (sizeof(NativeType) * 8);

            NativeType result{};
            for (unsigned i = 0; i < std::size(result.items); ++i)
            {
                result.items[NativeType::_impl::little(i)] = (value & std::numeric_limits<UInt64>::max()).convert_to<UInt64>();
                value >>= 64;
            }
            return result;
        }
    }

public:
    void merge(const ReservoirSampler<T, OnEmpty> & b)
    {
        if (sample_count != b.sample_count)
            throw Poco::Exception("Cannot merge ReservoirSampler's with different sample_count");

        // There will be an aliasing issue if we merge the same object with itself. I.e. we will insert from `b.samples` into `a.samples`,
        // but both refer to the same array. It might happen in case of multiplying an aggregate function state by a numeric constant.
        // ATST, it seems that self-merging cannot improve accuracy, so there is no point to do it anyway.
        if (this == &b)
            return;

        sorted = false;
        next_selected = 0;

        if (b.total_values <= sample_count)
        {
            for (size_t i = 0; i < b.samples.size(); ++i)
                insert(b.samples[i]);
        }
        else if (total_values <= sample_count)
        {
            Array from = std::move(samples);
            samples.assign(b.samples.begin(), b.samples.end());
            total_values = b.total_values;
            rng = b.rng;
            for (size_t i = 0; i < from.size(); ++i)
                insert(from[i]);
        }
        else
        {
            /// Every slot takes `b`'s sample with probability `b.total_values / (total_values + b.total_values)`.
            const double total = static_cast<double>(total_values) + static_cast<double>(b.total_values);
            const double scaled = static_cast<double>(b.total_values) * static_cast<double>(sample_count);
            const double share = static_cast<double>(b.total_values) / total;
            const size_t a_values = total_values;

            /// `total_values` can overflow when an aggregate state is multiplied by a huge constant
            /// (`executeAggregateMultiply` self-merges the reservoir), so saturate it.
            if (__builtin_add_overflow(total_values, b.total_values, &total_values))
                total_values = std::numeric_limits<size_t>::max();

            /// Less than one slot: one slot with probability `scaled / total`.
            if (scaled < total && static_cast<double>(rng()) * total >= scaled * 0x1p32)
                return;

            /// All generators start from the same seed: pick the slots from a stream seeded by two draws of each generator
            /// and by both value counts, or the picks can repeat the ones of an earlier merge of these states.
            pcg32_fast b_rng = b.rng;
            const UInt64 b_high = b_rng();
            const UInt64 draws = intHash64(genRandom64() ^ intHash64((b_high << 32) | b_rng()));
            rng.seed(intHash64(intHash64(draws ^ a_values) ^ b.total_values));

            if (scaled < total)
            {
                const size_t i = genSlot();
                samples[i] = b.samples[i];
                return;
            }

            UInt64 counter = genRandom64();
            T * dst = samples.data();
            const T * src = b.samples.data();
            if (share < 0.5)
            {
                /// `b`'s sample goes to one slot of every tile of a random tiling, or, when few slots take it, to slots drawn
                /// with replacement, which is cheaper then.
                if (share * 6 > 1)
                    takeOnePerTile<1>(total / static_cast<double>(b.total_values), sample_count, counter, src);
                else
                    forRandomSlots(genDraws(share, sample_count), sample_count, counter, [dst, src](size_t i) { dst[i] = src[i]; });
                return;
            }

            if (share < 0.75)
            {
                /// Every pair of slots takes `b`'s sample at one of them, chosen at random, then pairs picked like the slots
                /// above take it at both, so that each slot takes it with probability `share`.
                const size_t pairs = sample_count / 2;
                for (size_t base = 0; base < pairs; base += 64)
                {
                    UInt64 lane = nextHash(counter);
                    const size_t n = std::min<size_t>(64, pairs - base);
                    T * pair_dst = dst + 2 * base;
                    const T * pair_src = src + 2 * base;
                    for (size_t t = 0; t < n; ++t, lane >>= 1)
                        pair_dst[2 * t + (lane & 1)] = pair_src[2 * t + (lane & 1)];
                }
                const double both = 2 * share - 1;
                if (both * 6 > 1)
                    takeOnePerTile<2>(1 / both, pairs, counter, src);
                else
                    forRandomSlots(genDraws(both, pairs), pairs, counter,
                        [dst, src](size_t p) { std::memcpy(dst + 2 * p, src + 2 * p, 2 * sizeof(T)); });
                if (sample_count % 2 && static_cast<double>(rng()) < share * 0x1p32)
                    dst[sample_count - 1] = src[sample_count - 1];
                return;
            }

            /// Otherwise one pass over all slots: each takes `b`'s sample with probability `share`, rounded at random to
            /// 8 binary digits for every 64 slots, so that the expectation stays exact.
            const double scaled_share = share * 256;
            const UInt64 low = static_cast<UInt64>(scaled_share);
            const UInt64 up = static_cast<UInt64>((scaled_share - static_cast<double>(low)) * 0x1p32);
            const int first = up ? 0 : std::countr_zero(low | 256);
            takeSlots(src, [&](size_t)
            {
                const UInt64 digits = low + (up && (nextHash(counter) >> 32) < up);
                return bitsWithProbability(digits, first, counter);
            });
        }
    }

    void read(DB::ReadBuffer & buf)
    {
        DB::readBinaryLittleEndian(sample_count, buf);
        DB::readBinaryLittleEndian(total_values, buf);

        size_t size = std::min(total_values, sample_count);
        static constexpr size_t MAX_RESERVOIR_SIZE = 1_GiB;
        if (unlikely(size > MAX_RESERVOIR_SIZE))
            throw DB::Exception(DB::ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large array size (maximum: {})", MAX_RESERVOIR_SIZE);

        samples.resize(size);

        std::string rng_string;
        DB::readStringBinary(rng_string, buf);
        DB::ReadBufferFromString rng_buf(rng_string);
        rng_buf >> rng;

        for (size_t i = 0; i < samples.size(); ++i)
            DB::readBinaryLittleEndian(samples[i], buf);

        sorted = false;
        next_selected = 0;
    }

    void write(DB::WriteBuffer & buf) const
    {
        DB::writeBinaryLittleEndian(sample_count, buf);
        DB::writeBinaryLittleEndian(total_values, buf);

        DB::WriteBufferFromOwnString rng_buf;
        rng_buf << rng;
        DB::writeStringBinary(rng_buf.str(), buf);

        for (size_t i = 0; i < std::min(sample_count, total_values); ++i)
            DB::writeBinaryLittleEndian(samples[i], buf);
    }

private:
    /// We allocate a little memory on the stack - to avoid allocations when there are many objects with a small number of elements.
    using Array = DB::PODArrayWithStackMemory<T, 64>;

    static constexpr size_t SKIP_AHEAD_FROM = 16;

    size_t sample_count;
    size_t total_values = 0;
    Array samples;
    pcg32_fast rng;
    bool sorted = false;
    /// The position of the next value that `insertMany` keeps, or 0 to draw it. A position that `insert` has not passed yet
    /// stays valid, because Algorithm R keeps the values at different positions independently. Fits the padding after `sorted`.
    size_t next_selected : 56 = 0;
    static constexpr size_t MAX_NEXT_SELECTED = (size_t(1) << 56) - 1;

    UInt64 genRandom(UInt64 limit)
    {
        chassert(limit > 0);

        /// With a large number of values, we will generate random numbers several times slower.
        if (limit <= static_cast<UInt64>(pcg32_fast::max()))
            return rng() % limit; /// NOLINT(clang-analyzer-core.DivideZero)
        return (static_cast<UInt64>(rng()) * (static_cast<UInt64>(pcg32_fast::max()) + 1ULL) + static_cast<UInt64>(rng())) % limit;
    }

    [[nodiscard]] size_t skipAheadFrom() const
    {
        return sample_count > std::numeric_limits<size_t>::max() / SKIP_AHEAD_FROM ? std::numeric_limits<size_t>::max()
                                                                                : sample_count * SKIP_AHEAD_FROM;
    }

    /// `get(i)` returns the value at index `i` of `count` values without NaN.
    template <typename Get>
    void insertManyImpl(size_t count, Get && get)
    {
        size_t i = 0;
        if (total_values < skipAheadFrom())
            for (const size_t per_value = std::min(count, skipAheadFrom() - total_values); i < per_value; ++i)
                insert(get(i));

        while (i < count)
        {
            if (unlikely(total_values >= MAX_NEXT_SELECTED - (count - i)))
            {
                for (; i < count; ++i)
                    insert(get(i));
                return;
            }
            if (next_selected <= total_values)
                next_selected = drawNextSelected(total_values);

            if (next_selected - total_values > count - i)
            {
                total_values += count - i;
                return;
            }

            i += next_selected - total_values;
            total_values = next_selected;
            insertSelected(get(i - 1));
        }
    }

    double genUniform()
    {
        const UInt64 high = rng();
        const UInt64 low = rng();
        return static_cast<double>((high << 21) | (low >> 11)) * 0x1p-53;
    }

    void insertSelected(const T & v)
    {
        sorted = false;
        samples[genRandom(sample_count)] = v;
        next_selected = drawNextSelected(total_values);
    }

    /// Returns the position of the next value kept by Algorithm R after `seen` >= `sample_count` values, or MAX_NEXT_SELECTED.
    /// Algorithm R keeps position i independently with probability sample_count / i, so geometric candidates with the probability
    /// for `seen + 1`, accepted with probability (seen + 1) / i, give exactly that law (Vitter, "Random sampling with a reservoir").
    size_t drawNextSelected(size_t seen)
    {
        static constexpr size_t max = MAX_NEXT_SELECTED;
        const double count = static_cast<double>(sample_count);
        while (true)
        {
            const double first = static_cast<double>(seen) + 1;
            /// The number of skipped candidates: P(gap >= g) = (1 - count / first)^g.
            const double gap = std::floor(std::log(1 - genUniform()) / std::log1p(-count / first));
            if (!(gap >= 0 && gap < 0x1p63))
                return max;
            const size_t step = static_cast<size_t>(gap) + 1;
            if (step > max - seen)
                return max;
            seen += step;
            if (genUniform() * static_cast<double>(seen) < first)
                return seen;
        }
    }

    UInt64 genRandom64()
    {
        const UInt64 high = rng();
        return (high << 32) | rng();
    }

    /// A slot index from one 32-bit draw, by multiplication instead of a division.
    size_t genSlot() { return static_cast<size_t>((static_cast<UInt64>(rng()) * sample_count) >> 32); }

    static UInt64 NO_SANITIZE_UNSIGNED_OVERFLOW nextHash(UInt64 & counter) { return intHash64(counter += 0x9E3779B97F4A7C15ULL); }

    /// 64 bits, each set with probability `digits / 256`: one hash per binary digit from `first` (the digits below it are 0),
    /// OR for a 1, AND for a 0.
    static UInt64 bitsWithProbability(UInt64 digits, int first, UInt64 & counter)
    {
        UInt64 bits = 0;
        for (int digit = first; digit < 8; ++digit)
        {
            const UInt64 h = nextHash(counter);
            bits = ((digits >> digit) & 1) ? (bits | h) : (bits & h);
        }
        return digits >= 256 ? ~0ULL : bits;
    }

    /// The number of draws with replacement out of `count` that leave each one untouched with probability `1 - p`:
    /// `log(1 - p) / log(1 - 1 / count)` rounded down, plus one with the probability that keeps the expectation exact.
    size_t genDraws(double p, size_t count)
    {
        const double log_untouched = std::log1p(-1.0 / static_cast<double>(count));
        const double exact = std::log1p(-p) / log_untouched;
        const size_t draws = static_cast<size_t>(exact);
        const double up = -static_cast<double>(count) * std::expm1((exact - static_cast<double>(draws)) * log_untouched);
        return draws + (static_cast<double>(rng()) < up * 0x1p32);
    }

    /// Calls `visit` for `draws` indexes below `count` drawn with replacement.
    template <typename Visit>
    static void forRandomSlots(size_t draws, size_t count, UInt64 counter, Visit visit)
    {
        if (std::has_single_bit(count) && count <= 65536)
            visitRandomSlots<16>(draws, counter, [shift = 16 - std::countr_zero(count)](UInt64 r) { return r >> shift; }, visit);
        else
            visitRandomSlots<32>(draws, counter, [count](UInt64 r) { return (r * count) >> 32; }, visit);
    }

    /// `64 / bits` slots per hash.
    template <int bits, typename Slot, typename Visit>
    static void visitRandomSlots(size_t draws, UInt64 counter, Slot slot, Visit visit)
    {
        constexpr UInt64 mask = (1ULL << bits) - 1;
        size_t j = 0;
        for (; j + 64 / bits <= draws; j += 64 / bits)
        {
            const UInt64 h = nextHash(counter);
            for (int shift = 0; shift < 64; shift += bits)
                visit(slot((h >> shift) & mask));
        }
        for (UInt64 h = nextHash(counter); j < draws; ++j, h >>= bits)
            visit(slot(h & mask));
    }

    /// Takes `src` at one unit `i` of `width` slots, uniform over its tile, of every tile of a random tiling of the first `units`
    /// units into tiles of `f > 1` units on average. The tiling looks the same from every unit, so each one takes it with
    /// probability `1 / f`.
    template <size_t width>
    void takeOnePerTile(double f, size_t units, UInt64 & counter, const T * src)
    {
        T * dst = samples.data();
        const auto take = [dst, src](size_t i)
        {
            if constexpr (width == 1)
                dst[i] = src[i];
            else
                std::memcpy(dst + width * i, src + width * i, width * sizeof(T));
        };
        /// Tiles start at `(phase + j * step) >> 16` for every integer `j`, with `phase` uniform in `[0, step)`.
        const UInt64 step = static_cast<UInt64>(f * 0x1p16);
        UInt64 acc = static_cast<UInt64>(static_cast<double>(nextHash(counter) >> 11) * 0x1p-53 * static_cast<double>(step));
        size_t start = acc >> 16;
        /// The tile that ends at `start` begins before unit 0.
        const Int64 before = (static_cast<Int64>(acc) - static_cast<Int64>(step)) >> 16;
        const UInt64 before_length = static_cast<UInt64>(static_cast<Int64>(start) - before);
        if (const Int64 i = before + static_cast<Int64>(((nextHash(counter) & 0xFF) * before_length) >> 8);
            i >= 0 && static_cast<size_t>(i) < units)
            take(static_cast<size_t>(i));

        const auto pick = [](size_t from, size_t to, UInt64 byte) { return from + ((byte * (to - from)) >> 8); };
        while (((acc + 8 * step) >> 16) <= units)
        {
            const UInt64 r = nextHash(counter);
            for (size_t shift = 0; shift < 64; shift += 8)
            {
                acc += step;
                const size_t end = acc >> 16;
                take(pick(start, end, (r >> shift) & 0xFF));
                start = end;
            }
        }
        for (UInt64 r = nextHash(counter); start < units; r >>= 8)
        {
            acc += step;
            const size_t end = acc >> 16;
            if (const size_t i = pick(start, end, r & 0xFF); i < units)
                take(i);
            start = end;
        }
    }

    /// Takes `src[i]` at every slot whose bit is set, with the bits of slots `64 * block ...` from `bits_of_block(block)`.
    template <typename BitsOfBlock>
    void takeSlots(const T * src, BitsOfBlock bits_of_block)
    {
        T * dst = samples.data();
        for (size_t base = 0; base < sample_count; base += 64)
        {
            const UInt64 bits = bits_of_block(base / 64);
            const size_t n = std::min<size_t>(64, sample_count - base);
            for (size_t t = 0; t < n; ++t)
            {
                const T from_src = src[base + t];
                const T kept = dst[base + t];
                dst[base + t] = ((bits >> t) & 1) ? from_src : kept;
            }
        }
    }

    void sortIfNeeded()
    {
        if (sorted)
            return;
        sorted = true;
        ::sort(samples.begin(), samples.end(), Comparer());
    }

    template <typename ResultType>
    [[nodiscard]] ResultType onEmpty() const
    {
        if (OnEmpty == ReservoirSamplerOnEmpty::THROW)
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Quantile of empty ReservoirSampler");
        return NanLikeValueConstructor<ResultType, is_floating_point<ResultType>>::getValue();
    }
};
