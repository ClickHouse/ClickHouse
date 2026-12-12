#include <Interpreters/HashJoin/JoinKeySketch.h>

#include <algorithm>
#include <cmath>
#include <limits>

namespace DB
{

namespace
{

/// The series of Ertl's estimator, see `JoinKeySketch::Union::estimateDistinct`.
double sigma(double x)
{
    if (x == 1)
        return std::numeric_limits<double>::infinity();
    double y = 1;
    double z = x;
    double z_prev = 0;
    do
    {
        x *= x;
        z_prev = z;
        z += x * y;
        y += y;
    } while (z != z_prev);
    return z;
}

double tau(double x)
{
    if (x == 0 || x == 1)
        return 0;
    double y = 1;
    double z = 1 - x;
    double z_prev = 0;
    do
    {
        x = std::sqrt(x);
        z_prev = z;
        y *= 0.5;
        z -= (1 - x) * (1 - x) * y;
    } while (z != z_prev);
    return z / 3;
}

}

double JoinKeySketch::Union::merge(std::span<JoinKeySketch * const> sketches)
{
    bool any_changed = false;
    for (auto * sketch : sketches)
    {
        if (!sketch->changed.exchange(false, std::memory_order_acquire))
            continue;
        any_changed = true;
        /// Not zeroed: the two loops below write every byte.
        alignas(64) UInt8 copy[num_registers];
        for (size_t i = 0; i < num_fingerprint_registers; ++i)
            copy[i] = static_cast<UInt8>(std::atomic_ref<UInt16>(sketch->words[i]).load(std::memory_order_relaxed) >> 5);
        for (size_t i = num_fingerprint_registers / sizeof(UInt64); i < num_rank_words; ++i)
        {
            const UInt64 word = std::atomic_ref<UInt64>(sketch->published_rank_words[i]).load(std::memory_order_relaxed);
            std::memcpy(&copy[i * sizeof(UInt64)], &word, sizeof(UInt64));
        }
        for (size_t i = 0; i < num_registers; ++i)
            ranks[i] = std::max(ranks[i], copy[i]);
    }
    if (any_changed)
        distinct_keys = estimateDistinct();
    return distinct_keys;
}

double JoinKeySketch::Union::estimateDistinct() const
{
    /// Eight histograms summed after: with one, each increment waits for the store of the one before whenever the ranks
    /// repeat, as the empty registers of a small sketch all do.
    std::array<std::array<UInt32, max_rank + 1>, 8> partial{};
    for (size_t i = 0; i < num_registers; ++i)
        ++partial[i % partial.size()][ranks[i]];
    std::array<size_t, max_rank + 1> counts{};
    for (const auto & histogram : partial)
        for (size_t k = 0; k <= max_rank; ++k)
            counts[k] += histogram[k];

    constexpr double m = num_registers;
    constexpr size_t q = max_rank - 1;
    double z = m * tau(1 - static_cast<double>(counts[q + 1]) / m);
    for (size_t k = q; k >= 1; --k)
        z = 0.5 * (z + static_cast<double>(counts[k]));
    z += m * sigma(static_cast<double>(counts[0]) / m);
    constexpr double alpha_inf = 0.721347520444481703680;
    return alpha_inf * m * m / z;
}

double JoinKeySketch::repeatedKeyShare(std::span<JoinKeySketch * const> sketches)
{
    std::array<UInt16, num_fingerprint_registers> merged{};
    for (auto * sketch : sketches)
    {
        for (size_t i = 0; i < num_fingerprint_registers; ++i)
        {
            const UInt16 word = std::atomic_ref<UInt16>(sketch->words[i]).load(std::memory_order_relaxed);
            /// A larger pair keeps its flag, an equal pair is not seen once, an empty word changes nothing.
            if ((word >> 1) > (merged[i] >> 1))
                merged[i] = word;
            else if ((word >> 1) == (merged[i] >> 1))
                merged[i] &= ~UInt16(1);
        }
    }

    size_t non_empty = 0;
    size_t seen_once = 0;
    for (UInt16 word : merged)
    {
        non_empty += word != 0;
        seen_once += word & 1;
    }
    return non_empty ? 1 - static_cast<double>(seen_once) / static_cast<double>(non_empty) : 0;
}

}
